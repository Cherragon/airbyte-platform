/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.commons.security.TrustedCertificates
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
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
import java.time.format.DateTimeFormatter
import java.util.UUID

private val CONNECT_TIMEOUT = Duration.ofSeconds(5)
private val REQUEST_TIMEOUT = Duration.ofSeconds(15)

/** Talks to the authority's control operations over HTTP. */
@Singleton
class HttpCredentialAuthority(
  private val config: AirbyteCredentialAuthorityConfig,
) : CredentialAuthority {
  private val client: HttpClient by lazy {
    HttpClient
      .newBuilder()
      .connectTimeout(CONNECT_TIMEOUT)
      .followRedirects(HttpClient.Redirect.NEVER)
      .apply { if (config.caFile.isNotBlank()) sslContext(TrustedCertificates.sslContext(Files.readString(Path.of(config.caFile)))) }
      .build()
  }

  override fun describe(
    account: AccountWorkspace,
    bindingId: UUID,
  ): CredentialBindingDescription? {
    val body =
      try {
        post("bindings/describe", identity(account) + ("binding_id" to bindingId))
      } catch (e: CredentialAuthorityRefusedException) {
        if (e.status == NOT_FOUND) return null
        throw e
      }
    return CredentialBindingDescription(
      bindingId = bindingId,
      name = body.path("name").asText(""),
      provider = body.path("provider").asText(""),
      kind = body.path("kind").asText(""),
      active = body.path("status").asText() == "active",
      scopes = body.path("scopes").map { it.asText() }.toSet(),
      details =
        body
          .path("details")
          .fields()
          .asSequence()
          .associate { (name, value) -> name to value },
      parts = body.path("parts").map { it.asText() }.toSet(),
    )
  }

  override fun open(
    account: AccountWorkspace,
    bindingId: UUID,
    attemptId: UUID,
    operation: CredentialOperation,
    operationId: UUID,
    authenticationDigest: String,
    expiresAt: OffsetDateTime,
  ) {
    post(
      "attempts/open",
      identity(account) +
        mapOf(
          "binding_id" to bindingId,
          "attempt_id" to attemptId,
          "operation" to operation.wireValue,
          "operation_id" to operationId,
          "authentication_digest" to authenticationDigest,
          "expires_at" to DateTimeFormatter.ISO_INSTANT.format(expiresAt),
        ),
    )
  }

  override fun end(
    account: AccountWorkspace,
    attemptId: UUID,
    canceled: Boolean,
  ): Boolean =
    try {
      post("attempts/settle", identity(account) + mapOf("attempt_id" to attemptId, "status" to if (canceled) "canceled" else "settled"))
      true
    } catch (e: CredentialAuthorityRefusedException) {
      if (e.status != NOT_FOUND) throw e
      false
    }

  private fun identity(account: AccountWorkspace): Map<String, Any> = mapOf("tenant_id" to account.tenantId, "workspace_id" to account.workspaceId)

  private fun post(
    operation: String,
    body: Map<String, Any>,
  ): JsonNode {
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
    return when (response.statusCode()) {
      in 200..299 -> Jsons.deserialize(response.body())
      TOO_MANY_REQUESTS, in 500..599 ->
        throw CredentialAuthorityUnavailableException("The credential authority is not ready (HTTP ${response.statusCode()}).")
      // Says nothing about the account, so whoever runs this Airbyte has to act, not the user.
      UNAUTHORIZED ->
        throw CredentialAuthorityUnavailableException("The credential authority does not accept this Airbyte instance's control token.")
      FORBIDDEN ->
        throw CredentialAuthorityRefusedException(
          response.statusCode(),
          "The account service does not allow this account to be used. Reconnect the account there, then try again.",
        )
      // The body is left out, because the authority may echo what was sent.
      else ->
        throw CredentialAuthorityRefusedException(
          response.statusCode(),
          "The credential authority refused the request (HTTP ${response.statusCode()}).",
        )
    }
  }

  companion object {
    private const val UNAUTHORIZED = 401
    private const val FORBIDDEN = 403
    private const val NOT_FOUND = 404
    private const val TOO_MANY_REQUESTS = 429
  }
}
