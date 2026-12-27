/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import io.airbyte.commons.io.readWithin
import io.airbyte.commons.json.Jsons
import io.airbyte.commons.security.TrustedCertificates
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialRefusal
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import jakarta.inject.Singleton
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.OffsetDateTime
import java.util.HexFormat
import java.util.UUID

private val logger = KotlinLogging.logger {}

/** The connection owner admits the whole workload. There are deliberately no describe, open-one or settle methods. */
@Singleton
class DelegatedCredentialAdmission(
  private val config: AirbyteCredentialAuthorityConfig,
) {
  internal data class Receipt(
    val expiresAt: OffsetDateTime,
    val attempts: Map<String, UUID>,
  )

  /** For the whole exchange, the body of the answer included. */
  internal var timeout: Duration = Duration.ofSeconds(30)

  private val client: HttpClient by lazy {
    HttpClient
      .newBuilder()
      .connectTimeout(Duration.ofSeconds(5))
      .followRedirects(HttpClient.Redirect.NEVER)
      .apply {
        if (config.controlCaFile.isNotBlank()) {
          sslContext(TrustedCertificates.sslContext(Files.readString(Path.of(config.controlCaFile))))
        }
      }.build()
  }

  internal fun admit(
    job: CredentialJob,
    context: CredentialAdmissionContext,
    digests: Map<String, String>,
    runtimeEvidence: JsonNode,
  ): Receipt {
    check(config.enabled)
    val endpoint = URI.create(config.controlUrl)
    require(
      endpoint.host != null && endpoint.userInfo == null && endpoint.fragment == null && endpoint.query == null &&
        (endpoint.scheme == "https" || (config.allowHttp && endpoint.scheme == "http")),
    )
    val body =
      Jsons.serialize(
        mapOf(
          "workload_ref" to job.workloadId,
          "operation" to job.operation.wireValue,
          "connection_id" to context.connectionId,
          "definition_id" to context.definitionId,
          "groups" to digests.mapValues { (_, digest) -> HexFormat.of().parseHex(digest).map { it.toInt() and 0xff } },
          "runtime_evidence" to runtimeEvidence,
        ),
      )
    val request =
      HttpRequest
        .newBuilder(endpoint)
        .timeout(timeout)
        .header("Authorization", "Bearer ${config.controlToken}")
        .header("Content-Type", "application/json")
        .header("Accept", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build()
    val deadline = OffsetDateTime.now().plus(timeout)
    val response =
      try {
        client.send(request, HttpResponse.BodyHandlers.ofInputStream())
      } catch (_: IOException) {
        throw unavailable()
      } catch (_: InterruptedException) {
        Thread.currentThread().interrupt()
        throw unavailable()
      }
    return response.body().use { stream ->
      when (response.statusCode()) {
        in 200..299 -> {
          val bytes =
            try {
              stream.readWithin(Duration.between(OffsetDateTime.now(), deadline), MAX_RESPONSE)
            } catch (_: IOException) {
              throw unavailable()
            }
          val document = runCatching { mapper.readTree(bytes) }.getOrNull() ?: throw unavailable()
          parse(document, job, context, digests.keys)
        }
        // Only here can the owner have admitted the workload without us knowing, so only the same request may follow.
        in 500..599 -> throw unavailable()
        // The token of this installation is wrong, or is just being replaced. The owner of the account cannot help.
        401 -> {
          logger.error { "The connection owner answered HTTP 401. Check this installation's control token for the credential authority." }
          throw CredentialAuthorityUnavailableException("The connection owner does not accept this Airbyte installation.")
        }
        else -> {
          logger.warn { "The connection owner refused workload ${job.workloadId} with HTTP ${response.statusCode()}." }
          throw CredentialAuthorityRefusedException(
            when (response.statusCode()) {
              403, 404 -> CredentialRefusal.DENIED
              409 -> CredentialRefusal.STARTED_TWICE
              else -> CredentialRefusal.INVALID
            },
          )
        }
      }
    }
  }

  internal fun parse(
    node: JsonNode,
    job: CredentialJob,
    context: CredentialAdmissionContext,
    groups: Set<String>,
  ): Receipt {
    // The identity is fixed by the workload, not by the receipt. No aliases or partial group grants.
    if (!node.isObject || node.fieldNames().asSequence().toSet() != setOf("operation_id", "expires_at", "groups") ||
      node.path("operation_id").textValue() != job.operationId.toString()
    ) {
      throw unavailable()
    }
    val expiry = runCatching { OffsetDateTime.parse(node.path("expires_at").textValue()) }.getOrElse { throw unavailable() }
    if (!expiry.isAfter(OffsetDateTime.now())) throw CredentialAuthorityRefusedException(CredentialRefusal.DENIED)
    val received = node.path("groups")
    if (!received.isObject || received.fieldNames().asSequence().toSet() != groups) throw unavailable()
    val attempts =
      received.fields().asSequence().associate { (group, receipt) ->
        if (!receipt.isObject || receipt.fieldNames().asSequence().toSet() != setOf("attempt_id", "tenant_id", "workspace_id") ||
          receipt.path("tenant_id").textValue() != context.account.tenantId.toString() ||
          receipt.path("workspace_id").textValue() != context.account.workspaceId.toString()
        ) {
          throw unavailable()
        }
        val value = receipt.path("attempt_id").textValue()
        val attempt = runCatching { UUID.fromString(value) }.getOrElse { throw unavailable() }
        if (attempt == UUID(0, 0) || attempt.toString() != value) throw unavailable()
        group to attempt
      }
    if (attempts.values.toSet().size != attempts.size) throw unavailable()
    return Receipt(expiry, attempts)
  }

  private fun unavailable() = CredentialAuthorityUnavailableException("The connection owner did not confirm credential admission.")

  companion object {
    private const val MAX_RESPONSE = 128 * 1024
    private val mapper = ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
  }
}
