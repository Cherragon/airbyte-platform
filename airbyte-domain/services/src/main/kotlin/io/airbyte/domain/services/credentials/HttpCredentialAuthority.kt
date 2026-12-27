/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.commons.security.TrustedCertificates
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialAttemptIdentity
import io.airbyte.domain.models.credentials.CredentialAttemptOpening
import io.airbyte.domain.models.credentials.CredentialAttemptReceipt
import io.airbyte.domain.models.credentials.CredentialAttemptStatus
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.domain.models.credentials.CredentialRefusal
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.airbyte.micronaut.runtime.CREDENTIAL_AUTHORITY_PREFIX
import io.micronaut.context.annotation.Context
import io.micronaut.context.annotation.Requires
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter
import java.util.UUID

private val CONNECT_TIMEOUT = Duration.ofSeconds(5)
private val REQUEST_TIMEOUT = Duration.ofSeconds(15)

/** Talks to the test fixture in `tools/credential-fixture`. No real authority speaks this protocol. */
@Context
@Requires(property = "$CREDENTIAL_AUTHORITY_PREFIX.adapter", value = HttpCredentialAuthority.ADAPTER)
class HttpCredentialAuthority(
  private val config: AirbyteCredentialAuthorityConfig,
) : CredentialAuthority {
  init {
    require(config.controlUrl.startsWith("https://") || (config.allowHttp && config.controlUrl.startsWith("http://"))) {
      "$CREDENTIAL_AUTHORITY_PREFIX.control-url must be an HTTPS address"
    }
    require(config.controlToken.isNotBlank()) { "$CREDENTIAL_AUTHORITY_PREFIX.control-token is required" }
  }

  private val client: HttpClient by lazy {
    HttpClient
      .newBuilder()
      .connectTimeout(CONNECT_TIMEOUT)
      .followRedirects(HttpClient.Redirect.NEVER)
      .apply { if (config.controlCaFile.isNotBlank()) sslContext(TrustedCertificates.sslContext(Files.readString(Path.of(config.controlCaFile)))) }
      .build()
  }

  override fun describe(
    account: AccountWorkspace,
    bindingId: UUID,
  ): CredentialBindingDescription? {
    val body = post("bindings/describe", scope(account) + ("binding_id" to bindingId), absent = NOT_FOUND) ?: return null
    return CredentialBindingDescription(
      bindingId = bindingId,
      name = body.path("name").asText(""),
      provider = body.path("provider").asText(""),
      kind = body.path("kind").asText(""),
      active = body.path("status").asText() == "active",
      issuesTokens = body.path("issues_tokens").booleanValue(),
      scopes = body.path("scopes").map { it.asText() }.toSet(),
      details =
        body
          .path("details")
          .fields()
          .asSequence()
          .associate { (name, value) -> name to value },
      parts = body.path("parts").map { it.asText() }.toSet(),
      authorityVersion = body.path("authority_version").textValue() ?: throw unexpected(),
    )
  }

  override fun open(opening: CredentialAttemptOpening): CredentialAttemptReceipt =
    receipt(
      post(
        "attempts/open",
        identity(opening.identity) +
          mapOf(
            "binding_id" to opening.bindingId,
            "authentication_digest" to opening.authenticationDigest,
            "expected_authority_version" to opening.authorityVersion,
            "expires_at" to DateTimeFormatter.ISO_INSTANT.format(opening.expiresAt),
          ),
      ),
    )

  override fun end(
    identity: CredentialAttemptIdentity,
    canceled: Boolean,
  ): CredentialAttemptReceipt = receipt(post("attempts/settle", identity(identity) + ("status" to if (canceled) "canceled" else "settled")))

  private fun scope(account: AccountWorkspace): Map<String, Any> = mapOf("tenant_id" to account.tenantId, "workspace_id" to account.workspaceId)

  private fun identity(identity: CredentialAttemptIdentity): Map<String, Any> =
    scope(identity.account) +
      mapOf(
        "resource_id" to identity.resourceId,
        "installation_id" to identity.installation.id,
        "deployment_epoch" to identity.installation.deploymentEpoch,
        "attempt_id" to identity.attemptId,
        "operation" to identity.operation.wireValue,
        "operation_id" to identity.operationId,
      )

  private fun receipt(body: JsonNode?): CredentialAttemptReceipt =
    runCatching {
      CredentialAttemptReceipt(
        attemptId = UUID.fromString(body!!.path("attempt_id").textValue()),
        status = CredentialAttemptStatus.entries.single { it.value == body.path("status").textValue() },
        generation = body.path("generation").longValue(),
        expiresAt = body.path("expires_at").textValue()?.let(OffsetDateTime::parse),
      )
    }.getOrElse { throw unexpected() }

  /** Returns null for the status [absent] only. */
  private fun post(
    operation: String,
    body: Map<String, Any>,
    absent: Int? = null,
  ): JsonNode? {
    val request =
      HttpRequest
        .newBuilder(URI.create("${config.controlUrl.trimEnd('/')}/$operation"))
        .timeout(REQUEST_TIMEOUT)
        .header("Authorization", "Bearer ${config.controlToken}")
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(Jsons.serialize(body.mapValues { it.value.toString() })))
        .build()
    val response =
      try {
        client.send(request, HttpResponse.BodyHandlers.ofString())
      } catch (e: IOException) {
        throw CredentialAuthorityUnavailableException("The credential authority could not be reached.", e)
      }
    // No message repeats a response, because the authority may echo what was sent.
    return when (response.statusCode()) {
      in 200..299 -> runCatching { Jsons.deserialize(response.body()) }.getOrElse { throw unexpected() }
      absent -> null
      TOO_MANY_REQUESTS, in 500..599 ->
        throw CredentialAuthorityUnavailableException("The credential authority is not ready (HTTP ${response.statusCode()}).")
      // Says nothing about the account, so whoever runs this Airbyte has to act, not the user.
      UNAUTHORIZED ->
        throw CredentialAuthorityUnavailableException("The credential authority does not accept this Airbyte instance's control token.")
      FORBIDDEN, NOT_FOUND -> throw CredentialAuthorityRefusedException(CredentialRefusal.DENIED)
      CONFLICT -> throw CredentialAuthorityRefusedException(CredentialRefusal.CHANGED)
      else -> throw CredentialAuthorityRefusedException(CredentialRefusal.INVALID)
    }
  }

  private fun unexpected() = CredentialAuthorityUnavailableException("The credential authority gave an unexpected answer.")

  companion object {
    const val ADAPTER = "fixture"
    private const val UNAUTHORIZED = 401
    private const val FORBIDDEN = 403
    private const val NOT_FOUND = 404
    private const val CONFLICT = 409
    private const val TOO_MANY_REQUESTS = 429
  }
}
