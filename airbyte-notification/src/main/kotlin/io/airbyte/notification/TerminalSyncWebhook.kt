/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.notification

import jakarta.inject.Named
import jakarta.inject.Singleton
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.MediaType
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okio.BufferedSink
import java.io.IOException
import java.io.InterruptedIOException
import java.net.ConnectException
import java.net.URI
import java.net.URISyntaxException
import java.net.UnknownHostException
import javax.net.ssl.SSLHandshakeException
import javax.net.ssl.SSLPeerUnverifiedException

/** Webhook transport for a persisted terminal sync receipt. */
@Singleton
class TerminalSyncWebhook(
  @param:Named("terminalSyncWebhookHttpClient") private val client: OkHttpClient,
) {
  enum class Result {
    ACKNOWLEDGED,
    REJECTED,
    UNREACHABLE,
    TIMEOUT_UNKNOWN,
    IO_UNKNOWN,
    INVALID_CONFIGURATION,
  }

  fun deliver(
    endpoint: String,
    authorization: String?,
    payload: String,
  ): Result {
    val url = parseEndpoint(endpoint) ?: return Result.INVALID_CONFIGURATION
    if (!isValidAuthorization(authorization)) return Result.INVALID_CONFIGURATION

    val body = payload.toRequestBody(JSON)
    val request =
      Request
        .Builder()
        .url(url)
        .post(
          object : RequestBody() {
            override fun contentType(): MediaType? = body.contentType()

            override fun contentLength(): Long = body.contentLength()

            // Prevent transport follow-ups such as HTTP 503 with Retry-After: 0.
            override fun isOneShot(): Boolean = true

            override fun writeTo(sink: BufferedSink) = body.writeTo(sink)
          },
        ).apply {
          authorization?.let { header("Authorization", it) }
        }.build()

    return try {
      client.newCall(request).execute().use { response ->
        if (response.isSuccessful) Result.ACKNOWLEDGED else Result.REJECTED
      }
    } catch (_: InterruptedIOException) {
      Result.TIMEOUT_UNKNOWN
    } catch (_: UnknownHostException) {
      Result.UNREACHABLE
    } catch (_: ConnectException) {
      Result.UNREACHABLE
    } catch (_: SSLHandshakeException) {
      Result.UNREACHABLE
    } catch (_: SSLPeerUnverifiedException) {
      Result.UNREACHABLE
    } catch (_: IOException) {
      Result.IO_UNKNOWN
    }
  }

  companion object {
    private val JSON = "application/json; charset=utf-8".toMediaType()

    fun validateEndpoint(value: String): String? = parseEndpoint(value)?.toString()

    fun isValidAuthorization(value: String?): Boolean = value == null || (value.isNotBlank() && value.all { it in ' '..'~' })

    private fun parseEndpoint(value: String): HttpUrl? {
      val uri =
        try {
          URI(value)
        } catch (_: URISyntaxException) {
          return null
        }
      if (!uri.scheme.equals("https", ignoreCase = true) || uri.rawAuthority.isNullOrEmpty() || uri.rawAuthority.contains('@')) {
        return null
      }
      return value.toHttpUrlOrNull()?.takeIf { it.fragment == null }
    }
  }
}
