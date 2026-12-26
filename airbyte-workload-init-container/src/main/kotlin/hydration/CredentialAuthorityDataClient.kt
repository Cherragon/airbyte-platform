/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.initContainer.hydration

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.commons.security.TrustedCertificates
import io.airbyte.workload.api.domain.WorkloadCredentialAttempt
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenResponse
import jakarta.inject.Singleton
import java.io.IOException
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

private val CONNECT_TIMEOUT = Duration.ofSeconds(5)
private val REQUEST_TIMEOUT = Duration.ofSeconds(15)
private const val MAX_TRIES = 6
private const val MAX_WAIT_SECONDS = 30L

/** A connected account could not be used. Messages never contain a secret. */
open class AccountCredentialException(
  message: String,
  cause: Throwable? = null,
) : RuntimeException(message, cause)

/** The account was refused, so its owner has to act. The message is shown to them. */
class AccountRefusedException(
  message: String,
  cause: Throwable? = null,
) : AccountCredentialException(message, cause)

/** Collects secrets and tokens from the credential authority for a job that has been given access. */
@Singleton
open class CredentialAuthorityDataClient {
  data class AccessToken(
    val value: String,
    /** Null when the authority states no expiry. */
    val expiresIn: Duration?,
  )

  /**
   * Returns the credential's parts by name. Parts without a value are left out.
   *
   * The part `value` is the credential as a whole. Connectors take secrets as text, so anything else,
   * such as a service account key, is returned as JSON.
   */
  open fun resolve(
    authority: WorkloadCredentialsOpenResponse,
    attempt: WorkloadCredentialAttempt,
    secret: String,
  ): Map<String, String> {
    val value = send(authority, "/v1/credentials/resolve", "application/json", Jsons.serialize(identity(attempt, secret))).path("value")
    val parts = (if (value.isObject) value.fields().asSequence().associate { it.key to it.value } else emptyMap()).toMutableMap()
    parts.putIfAbsent("value", value)
    return parts
      .filterValues { !it.isNull && !it.isMissingNode }
      .mapValues { (_, part) -> part.textValue() ?: Jsons.serialize(part) }
      .filterValues { it.isNotBlank() }
  }

  open fun token(
    authority: WorkloadCredentialsOpenResponse,
    attempt: WorkloadCredentialAttempt,
    secret: String,
  ): AccessToken {
    val form =
      (mapOf("grant_type" to "client_credentials") + identity(attempt, secret))
        .map { (name, value) -> "$name=${URLEncoder.encode(value, Charsets.UTF_8)}" }
        .joinToString("&")
    val body = send(authority, TOKEN_PATH, "application/x-www-form-urlencoded", form)
    val token =
      body.path("access_token").textValue()?.takeIf { it.isNotEmpty() }
        ?: throw AccountCredentialException("The credential authority returned no access token.")
    return AccessToken(token, body.path("expires_in").takeIf { it.isNumber }?.let { Duration.ofSeconds(it.asLong()) })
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
    path: String,
    contentType: String,
    body: String,
  ): JsonNode {
    val uri = URI.create(authority.authorityUrl + path)
    if (uri.scheme != "https" && !(uri.scheme == "http" && authority.allowHttp)) {
      throw AccountCredentialException("The credential authority must be reached over HTTPS.")
    }
    val request =
      HttpRequest
        .newBuilder(uri)
        .timeout(REQUEST_TIMEOUT)
        .header("Content-Type", contentType)
        .header("Accept", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build()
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
      try {
        val response = client.send(request, HttpResponse.BodyHandlers.ofString())
        when (response.statusCode()) {
          in 200..299 -> return Jsons.deserialize(response.body())
          TOO_MANY_REQUESTS, in 500..599 -> {
            lastFailure = null
            retryAfter =
              response
                .headers()
                .firstValue("Retry-After")
                .orElse(null)
                ?.toLongOrNull()
          }
          // The bodies are left out, because the authority may echo what was sent.
          FORBIDDEN -> throw AccountRefusedException("The account service refused access. Reconnect the account there, then try again.")
          else -> throw AccountCredentialException("The credential authority refused the request (HTTP ${response.statusCode()}).")
        }
      } catch (e: IOException) {
        lastFailure = e
      }
      if (attempt < MAX_TRIES - 1) {
        pause(Duration.ofSeconds((retryAfter ?: wait).coerceIn(0, MAX_WAIT_SECONDS)))
        wait *= 2
      }
    }
    throw AccountCredentialException("The credential authority is not available.", lastFailure)
  }

  companion object {
    const val TOKEN_PATH = "/v1/credentials/token"
    private const val FORBIDDEN = 403
    private const val TOO_MANY_REQUESTS = 429
  }
}
