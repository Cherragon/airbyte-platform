/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.initContainer.hydration

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.io.readWithin
import io.airbyte.commons.json.Jsons
import io.airbyte.commons.security.TrustedCertificates
import io.airbyte.workers.hydration.AccountCredentialException
import io.airbyte.workers.hydration.AccountRefusedException
import io.airbyte.workload.api.domain.WorkloadCredentialAttempt
import io.airbyte.workload.api.domain.WorkloadCredentialValueFormat
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenResponse
import jakarta.inject.Singleton
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.OffsetDateTime
import java.time.format.DateTimeFormatter

private val CONNECT_TIMEOUT = Duration.ofSeconds(5)
private val REQUEST_TIMEOUT = Duration.ofSeconds(15)
private const val MAX_TRIES = 6
private const val MAX_RESPONSE = 1024 * 1024

/** The authority may ask for a longer wait than the client would choose by itself. */
private const val MAX_WAIT_SECONDS = 120L

/** Collects secrets from the credential authority for a job that has been given access. Connectors ask for tokens themselves. */
@Singleton
open class CredentialAuthorityDataClient {
  /** For one whole exchange, the body of the answer included. */
  protected open val requestTimeout: Duration = REQUEST_TIMEOUT

  /**
   * Returns the credential's parts by name. Parts without a value are left out.
   *
   * The reserved part `value` is always the entire response value; retain JSON types here.
   * Only the approved field mapping decides whether a structured value is serialized.
   */
  open fun resolve(
    authority: WorkloadCredentialsOpenResponse,
    attempt: WorkloadCredentialAttempt,
    secret: String,
  ): Map<String, JsonNode> {
    val jsonObject = attempt.materialValueFormat == WorkloadCredentialValueFormat.JSON_OBJECT
    val request = identity(attempt, secret).let { if (jsonObject) it + ("value_format" to "json_object") else it }
    val response = send(authority, attempt, Jsons.serialize(request))
    val value = response.path("value")
    if (jsonObject && (response.path("kind").textValue() != "api_key" || !value.isObject)) {
      throw AccountCredentialException("The credential authority returned an invalid JSON object credential.")
    }
    val parts = (if (value.isObject) value.fields().asSequence().associate { it.key to it.value } else emptyMap()).toMutableMap()
    parts["value"] = value
    return parts.filterValues { !it.isNull && !it.isMissingNode && (!it.isTextual || it.asText().isNotBlank()) }
  }

  protected open fun pause(duration: Duration) = Thread.sleep(duration)

  private fun identity(
    attempt: WorkloadCredentialAttempt,
    secret: String,
  ): Map<String, String> =
    mapOf(
      "client_id" to attempt.attemptId.toString(),
      "client_secret" to secret,
      "tenant_id" to attempt.tenantId.toString(),
      "workspace_id" to attempt.accountWorkspaceId.toString(),
    )

  private fun send(
    authority: WorkloadCredentialsOpenResponse,
    credentialAttempt: WorkloadCredentialAttempt,
    body: String,
  ): JsonNode {
    val uri = URI.create(authority.authorityUrl + RESOLVE_PATH)
    if (uri.scheme != "https" && !(uri.scheme == "http" && authority.allowHttp)) {
      throw AccountCredentialException("The credential authority must be reached over HTTPS.")
    }
    val client =
      HttpClient
        .newBuilder()
        .connectTimeout(CONNECT_TIMEOUT)
        .followRedirects(HttpClient.Redirect.NEVER)
        .apply { authority.caCertificate?.let { sslContext(TrustedCertificates.sslContext(it)) } }
        .build()

    var wait = 1L
    var lastFailure: Throwable? = null
    repeat(MAX_TRIES) { attempt ->
      var retryAfter: Long? = null
      val remaining = Duration.between(OffsetDateTime.now(), credentialAttempt.expiresAt)
      if (remaining.isNegative || remaining.isZero) throw AccountCredentialException("The credential attempt has expired.")
      val timeout = minOf(remaining, requestTimeout)
      val deadline = OffsetDateTime.now().plus(timeout)
      val request =
        HttpRequest
          .newBuilder(uri)
          .timeout(timeout)
          .header("Content-Type", "application/json")
          .header("Accept", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString(body))
          .build()
      try {
        val response = client.send(request, HttpResponse.BodyHandlers.ofInputStream())
        val answer = response.body().use { it.readWithin(Duration.between(OffsetDateTime.now(), deadline), MAX_RESPONSE) }.decodeToString()
        if (!OffsetDateTime.now().isBefore(credentialAttempt.expiresAt)) {
          throw AccountCredentialException("The credential attempt has expired.")
        }
        when (response.statusCode()) {
          in 200..299 -> {
            // Parser errors may include chunks of the response body, including secret material.
            return runCatching { Jsons.deserialize(answer) }.getOrNull()?.takeIf { it.isObject }
              ?: throw AccountCredentialException("The credential authority returned an invalid response.")
          }
          TOO_MANY_REQUESTS, in 500..599 -> {
            lastFailure = null
            retryAfter = retryAfter(response)
          }
          // The bodies are left out of the messages, because the authority may echo what was sent.
          BAD_REQUEST, UNAUTHORIZED, FORBIDDEN ->
            when (errorCode(answer)) {
              "access_denied" ->
                throw AccountRefusedException("The account service refused access. Reconnect the account there, then try again.")
              "invalid_client" -> throw AccountCredentialException("This job's access to the connected account has ended. Run it again.")
              "invalid_request" -> throw AccountCredentialException("The credential authority did not accept the request.")
              // Without one of the authority's own codes, this may come from a proxy in front of it.
              else -> lastFailure = null
            }
          else -> throw AccountCredentialException("The credential authority refused the request (HTTP ${response.statusCode()}).")
        }
      } catch (e: IOException) {
        lastFailure = e
      }
      if (attempt < MAX_TRIES - 1) {
        val backoff = Duration.ofSeconds((retryAfter ?: wait).coerceIn(0, MAX_WAIT_SECONDS))
        if (!OffsetDateTime.now().plus(backoff).isBefore(credentialAttempt.expiresAt)) {
          throw AccountCredentialException("The credential attempt will expire before the next retry.")
        }
        pause(backoff)
        wait *= 2
      }
    }
    throw AccountCredentialException("The credential authority is not available.", lastFailure)
  }

  private fun errorCode(answer: String): String? = runCatching { Jsons.deserialize(answer).path("error").textValue() }.getOrNull()

  /** In seconds. The header holds either a number of them or a date. */
  private fun retryAfter(response: HttpResponse<*>): Long? {
    val value = response.headers().firstValue("Retry-After").orElse(null) ?: return null
    return value.toLongOrNull()
      ?: runCatching {
        Duration.between(OffsetDateTime.now(), OffsetDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME)).toSeconds()
      }.getOrNull()
  }

  companion object {
    const val TOKEN_PATH = "/v1/credentials/token"
    private const val RESOLVE_PATH = "/v1/credentials/resolve"
    private const val BAD_REQUEST = 400
    private const val UNAUTHORIZED = 401
    private const val FORBIDDEN = 403
    private const val TOO_MANY_REQUESTS = 429
  }
}
