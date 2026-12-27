/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.initContainer.hydration

import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.TextNode
import io.airbyte.api.client.ApiException
import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReference
import io.airbyte.initContainer.system.FileClient
import io.airbyte.micronaut.runtime.AirbyteContextConfig
import io.airbyte.workers.hydration.AccountCredentialException
import io.airbyte.workers.hydration.AccountCredentialHydrator
import io.airbyte.workers.hydration.AccountRefusedException
import io.airbyte.workers.pod.FileConstants
import io.airbyte.workload.api.client.WorkloadApiClient
import io.airbyte.workload.api.domain.WorkloadCredentialAttempt
import io.airbyte.workload.api.domain.WorkloadCredentialMode
import io.airbyte.workload.api.domain.WorkloadCredentialRequest
import io.airbyte.workload.api.domain.WorkloadCredentialValueFormat
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenRequest
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenResponse
import io.github.oshai.kotlinlogging.KotlinLogging
import jakarta.inject.Singleton
import java.security.MessageDigest
import java.security.SecureRandom
import java.time.Duration
import java.time.OffsetDateTime
import java.time.temporal.ChronoUnit
import java.util.Base64
import java.util.HexFormat
import java.util.UUID

private val logger = KotlinLogging.logger {}

/** The value the connector sees in place of a login it renews through the authority. */
const val MANAGED_CREDENTIAL_PLACEHOLDER = "cherragon-managed-credential"

private const val UNPROCESSABLE = 422

/**
 * Proves to the credential authority that a request comes from this job. Only its digest leaves the job
 * before then.
 *
 * The authority gets [value] and hashes the bytes that it encodes, so the digest is of those bytes and not
 * of the text.
 */
internal class LaunchSecret(
  bytes: ByteArray,
) {
  init {
    require(bytes.size == BYTES) { "A launch secret has $BYTES bytes." }
  }

  val value: String = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)
  val digest: String = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))

  override fun toString(): String = "LaunchSecret"

  companion object {
    private const val BYTES = 32

    fun create(): LaunchSecret = LaunchSecret(ByteArray(BYTES).also { SecureRandom().nextBytes(it) })
  }
}

/**
 * Collects the connected accounts this workload's source uses.
 *
 * A secret needed once is returned to be written into the connector's config. For a login that
 * must be renewed, the connector instead gets a file that lets it ask the authority for tokens.
 */
@Singleton
class WorkloadCredentialHydrator(
  private val workloadApiClient: WorkloadApiClient,
  private val authorityClient: CredentialAuthorityDataClient,
  private val fileClient: FileClient,
  private val contextConfig: AirbyteContextConfig,
) : AccountCredentialHydrator {
  private data class Credential(
    val bindingId: UUID,
    val profileId: String,
  )

  // A retry in this init incarnation uses the same secrets. A restarted init has no durable
  // secret; delegated admission refuses its new digest and requires a fresh workload.
  private var launchSecrets: Map<Credential, LaunchSecret>? = null

  @Synchronized
  override fun valuesFor(references: Map<JsonPointer, AccountCredentialReference>): Map<JsonPointer, JsonNode> {
    if (references.isEmpty()) return emptyMap()
    val required = references.values.map { Credential(it.bindingId, it.profileId) }.toSet()
    val secrets = launchSecrets ?: required.associateWith { LaunchSecret.create() }.also { launchSecrets = it }
    if (secrets.keys != required) {
      throw AccountCredentialException("The managed credential groups changed during initialization.")
    }
    val opened =
      open(secrets.map { (credential, secret) -> WorkloadCredentialRequest(credential.bindingId, credential.profileId, secret.digest) })
    logger.info { "Opened access to ${opened.attempts.size} connected account(s)." }

    val attemptsByCredential = opened.attempts.associateBy { Credential(it.bindingId, it.profileId) }
    if (attemptsByCredential.size != opened.attempts.size || attemptsByCredential.keys != secrets.keys) {
      throw AccountCredentialException("The credential authority did not return exactly the requested accounts.")
    }
    if (opened.attempts.map { it.attemptId }.toSet().size != opened.attempts.size ||
      opened.attempts.any { it.attemptId == UUID(0, 0) || !it.expiresAt.isAfter(OffsetDateTime.now()) }
    ) {
      throw AccountCredentialException("The credential admission receipt is invalid or expired.")
    }
    // Check every material mapping before requesting any secret. The format is part of the
    // platform receipt, not a caller-controlled setting or a guess based on the returned value.
    val pointersByCredential = references.entries.groupBy { Credential(it.value.bindingId, it.value.profileId) }
    opened.attempts.forEach { attempt ->
      val pointers = pointersByCredential.getValue(Credential(attempt.bindingId, attempt.profileId)).map { it.key.toString() }
      if (attempt.mode == WorkloadCredentialMode.MATERIAL && pointers.any { it !in attempt.materialFieldTypes }) {
        throw AccountCredentialException("Credential field is not authorized for material delivery.")
      }
      if (attempt.materialValueFormat == WorkloadCredentialValueFormat.JSON_OBJECT &&
        (attempt.mode != WorkloadCredentialMode.MATERIAL || pointers.none { attempt.materialFieldTypes[it] == "OBJECT" })
      ) {
        throw AccountCredentialException("The credential admission receipt has an invalid material format.")
      }
    }
    val renewable = opened.attempts.filter { it.mode == WorkloadCredentialMode.RENEWABLE_TOKEN }
    if (renewable.size > 1) {
      throw AccountCredentialException("A source can use only one connected account with renewable tokens.")
    }
    val partsByCredential =
      opened.attempts.associate { attempt ->
        val credential = Credential(attempt.bindingId, attempt.profileId)
        val secret = secrets[credential] ?: throw AccountCredentialException("Access was opened to an account that was not requested.")
        credential to partsOf(opened, attempt, secret.value)
      }

    val values =
      references.mapValues { (pointer, reference) ->
        val parts =
          partsByCredential[Credential(reference.bindingId, reference.profileId)]
            ?: throw AccountCredentialException("No access was opened to connected account ${reference.bindingId}.")
        val part =
          parts(reference.part)
            ?: throw AccountCredentialException("Connected account ${reference.bindingId} does not provide ${reference.part}.")
        val attempt = attemptsByCredential.getValue(Credential(reference.bindingId, reference.profileId))
        if (attempt.mode == WorkloadCredentialMode.MATERIAL) {
          val type =
            attempt.materialFieldTypes[pointer.toString()]
              ?: throw AccountCredentialException("Credential field is not authorized for material delivery.")
          materialValue(part, type)
        } else {
          part
        }
      }
    renewable.singleOrNull()?.let { attempt ->
      writeAttemptFile(opened, attempt, secrets.getValue(Credential(attempt.bindingId, attempt.profileId)).value)
    }
    return values
  }

  private fun materialValue(
    value: JsonNode,
    type: String,
  ): JsonNode =
    when (type) {
      "STRING" -> value.takeIf { it.isTextual && it.asText().isNotBlank() }
      "JSON_STRING" ->
        when {
          value.isObject || value.isArray -> TextNode.valueOf(Jsons.serialize(value))
          value.isTextual ->
            value.takeIf {
              // Never include a malformed secret in the raised error.
              runCatching { Jsons.deserialize(it.asText()) }.getOrNull()?.let { parsed -> parsed.isObject || parsed.isArray } == true
            }
          else -> null
        }
      "OBJECT" -> value.takeIf { it.isObject }
      "ARRAY" -> value.takeIf { it.isArray }
      "INTEGER" -> value.takeIf { it.isIntegralNumber }
      "NUMBER" -> value.takeIf { it.isNumber }
      "BOOLEAN" -> value.takeIf { it.isBoolean }
      else -> null
    } ?: throw AccountCredentialException("Credential material does not match the approved field type.")

  private fun open(credentials: List<WorkloadCredentialRequest>): WorkloadCredentialsOpenResponse =
    try {
      workloadApiClient.workloadCredentialsOpen(WorkloadCredentialsOpenRequest(contextConfig.workloadId, credentials, fileClient.managedManifestSha256()))
    } catch (e: ApiException) {
      if (e.statusCode == UNPROCESSABLE) throw AccountRefusedException(e.message, e)
      throw e
    }

  private fun partsOf(
    opened: WorkloadCredentialsOpenResponse,
    attempt: WorkloadCredentialAttempt,
    secret: String,
  ): (String) -> JsonNode? =
    when (attempt.mode) {
      WorkloadCredentialMode.MATERIAL -> {
        val parts = authorityClient.resolve(opened, attempt, secret)
        if (attempt.expectedMaterial.any { (part, expected) -> parts[part] != expected }) {
          throw AccountCredentialException("Resolved credentials do not match the authorized public source identity.")
        }
        parts::get
      }
      WorkloadCredentialMode.FIXED_TOKEN -> {
        val startedAt = OffsetDateTime.now()
        val token = authorityClient.token(opened, attempt, secret)
        val expiresIn = token.expiresIn
        val tokenExpiresAt = startedAt.plus(expiresIn)
        if (!tokenExpiresAt.isAfter(OffsetDateTime.now()) || tokenExpiresAt.isBefore(attempt.jobEndsBy)) {
          throw AccountCredentialException(
            "The access token for connected account ${attempt.bindingId} expires in ${expiresIn.pretty()}, which is before this job could end.",
          )
        }
        { TextNode.valueOf(token.value) }
      }
      WorkloadCredentialMode.RENEWABLE_TOKEN -> {
        { TextNode.valueOf(MANAGED_CREDENTIAL_PLACEHOLDER) }
      }
    }

  private fun writeAttemptFile(
    opened: WorkloadCredentialsOpenResponse,
    attempt: WorkloadCredentialAttempt,
    secret: String,
  ) {
    val directory = FileConstants.MANAGED_CREDENTIALS_DIR
    val caFile =
      opened.caCertificate?.let {
        fileClient.writeInputFile(FileConstants.MANAGED_CREDENTIALS_CA_FILE, it, directory)
        "$directory/${FileConstants.MANAGED_CREDENTIALS_CA_FILE}"
      }
    val oauth =
      buildMap<String, Any> {
        put("token_url", opened.authorityUrl + CredentialAuthorityDataClient.TOKEN_PATH)
        put("tenant_id", attempt.tenantId.toString())
        put("workspace_id", attempt.accountWorkspaceId.toString())
        put("client_id", attempt.attemptId.toString())
        put("client_secret", secret)
        put(
          "expires_at",
          attempt.expiresAt
            .toInstant()
            .truncatedTo(ChronoUnit.SECONDS)
            .toString(),
        )
        caFile?.let { put("ca_file", it) }
        if (opened.allowHttp) put("allow_http", true)
      }
    fileClient.writeInputFile(
      FileConstants.MANAGED_CREDENTIALS_FILE,
      Jsons.serialize(mapOf("version" to 2, "scope" to checkNotNull(attempt.scope) { "Missing managed operation scope." }, "oauth" to oauth)),
      directory,
    )
  }

  private fun Duration.pretty(): String = if (toMinutes() > 0) "${toMinutes()} minutes" else "$seconds seconds"
}
