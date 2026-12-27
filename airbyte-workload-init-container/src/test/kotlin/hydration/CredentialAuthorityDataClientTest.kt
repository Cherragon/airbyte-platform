/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.initContainer.hydration

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.TextNode
import com.sun.net.httpserver.HttpServer
import io.airbyte.commons.json.Jsons
import io.airbyte.workers.hydration.AccountCredentialException
import io.airbyte.workers.hydration.AccountRefusedException
import io.airbyte.workload.api.domain.WorkloadCredentialAttempt
import io.airbyte.workload.api.domain.WorkloadCredentialMode
import io.airbyte.workload.api.domain.WorkloadCredentialValueFormat
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenResponse
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.assertTimeoutPreemptively
import java.net.InetSocketAddress
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors

class CredentialAuthorityDataClientTest {
  private data class Reply(
    val status: Int,
    val body: String,
    val retryAfter: String? = null,
    val stopsHalfWay: Boolean = false,
  )

  private val done = CountDownLatch(1)
  private val threads = Executors.newCachedThreadPool()

  private val replies = ArrayDeque<Reply>()
  private val requests = mutableListOf<Pair<String, String>>()
  private val server =
    HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
      createContext("/") { exchange ->
        requests += exchange.requestURI.path to exchange.requestBody.readBytes().decodeToString()
        val reply = if (replies.size > 1) replies.removeFirst() else replies.first()
        reply.retryAfter?.let { exchange.responseHeaders.add("Retry-After", it) }
        if (reply.stopsHalfWay) {
          exchange.sendResponseHeaders(reply.status, reply.body.length + 1L)
          exchange.responseBody.write(reply.body.toByteArray())
          exchange.responseBody.flush()
          done.await()
          exchange.close()
          return@createContext
        }
        exchange.sendResponseHeaders(reply.status, reply.body.length.toLong())
        exchange.responseBody.use { it.write(reply.body.toByteArray()) }
      }
      executor = threads
      start()
    }
  private var timeout = Duration.ofSeconds(15)
  private val waits = mutableListOf<Long>()
  private val client =
    object : CredentialAuthorityDataClient() {
      override val requestTimeout: Duration get() = timeout

      override fun pause(duration: Duration) {
        waits += duration.seconds
      }
    }

  @AfterEach
  fun stop() {
    done.countDown()
    server.stop(0)
    threads.shutdownNow()
  }

  @Test
  fun `reads a login and a single value`() {
    replies += Reply(200, """{"kind": "username_password", "value": {"username": "reader", "password": "p"}}""")
    replies += Reply(200, """{"kind": "api_key", "value": "key"}""")

    val login = resolve()
    assertEquals(listOf("reader", "p"), listOf(login["username"]?.asText(), login["password"]?.asText()))
    assertEquals(mapOf("value" to TextNode.valueOf("key")), resolve())

    val (path, body) = requests.first()
    assertEquals("/v1/credentials/resolve", path)
    assertEquals(ATTEMPT.attemptId.toString(), Jsons.deserialize(body).path("client_id").asText())
    assertTrue(requests.none { Jsons.deserialize(it.second).has("value_format") })
  }

  @Test
  fun `requests the explicit object projection and preserves the entire native key`() {
    val key = Jsons.deserialize("""{"type":"service_account","private_key":"line1\nline2","project_id":"example","value":"nested"}""")
    replies += Reply(200, Jsons.serialize(mapOf("kind" to "api_key", "value" to key)))
    val attempt = ATTEMPT.copy(materialValueFormat = WorkloadCredentialValueFormat.JSON_OBJECT)
    val parts = client.resolve(authority(), attempt, "secret")

    assertEquals(key, parts["value"])
    assertEquals("line1\nline2", parts["private_key"]?.textValue())
    val (path, body) = requests.single()
    assertEquals("/v1/credentials/resolve", path)
    assertEquals(
      Jsons.jsonNode(
        mapOf(
          "client_id" to attempt.attemptId.toString(),
          "client_secret" to "secret",
          "tenant_id" to attempt.tenantId.toString(),
          "workspace_id" to attempt.accountWorkspaceId.toString(),
          "value_format" to "json_object",
        ),
      ),
      Jsons.deserialize(body),
    )
  }

  @Test
  fun `object projection rejects wrong kinds and shapes without falling back`() {
    val attempt = ATTEMPT.copy(materialValueFormat = WorkloadCredentialValueFormat.JSON_OBJECT)
    val invalid =
      listOf(
        """{"kind":"api_key","value":"synthetic-secret"}""",
        """{"kind":"api_key","value":"{}"}""",
        """{"kind":"api_key","value":[]}""",
        """{"kind":"api_key","value":null}""",
        """{"kind":"api_key"}""",
        """{"kind":"username_password","value":{"password":"synthetic-secret"}}""",
        """{"value":{}}""",
      )
    invalid.forEach { body ->
      replies.clear()
      replies += Reply(200, body)
      val error = assertThrows<AccountCredentialException> { client.resolve(authority(), attempt, "secret") }
      assertFalse(error.toString().contains("synthetic-secret"))
    }
    replies.clear()
    replies += Reply(403, """{"error":"access_denied"}""")
    assertThrows<AccountRefusedException> { client.resolve(authority(), attempt, "secret") }
    assertEquals(invalid.size + 1, requests.size)
    assertTrue(requests.all { Jsons.deserialize(it.second).path("value_format").textValue() == "json_object" })
    assertTrue(waits.isEmpty())
  }

  @Test
  fun `waits out a busy authority`() {
    replies += Reply(503, "")
    replies += Reply(429, "", retryAfter = "7")
    replies += Reply(200, """{"value": "key"}""")

    assertEquals(mapOf("value" to TextNode.valueOf("key")), resolve())
    assertEquals(listOf(1L, 7L), waits)
  }

  @Test
  fun `an authority that stops half way through its answer is asked again`() {
    timeout = Duration.ofSeconds(1)
    replies += Reply(200, """{"value": """, stopsHalfWay = true)
    replies += Reply(200, """{"value": "key"}""")

    assertTimeoutPreemptively(Duration.ofSeconds(20)) {
      assertEquals(mapOf("value" to TextNode.valueOf("key")), resolve())
    }
    assertEquals(listOf(1L), waits)
  }

  @Test
  fun `gives up after a while`() {
    replies += Reply(503, "")

    assertThrows<AccountCredentialException> { resolve() }
    assertEquals(6, requests.size)
  }

  @Test
  fun `a refusal is final and does not repeat what the authority said`() {
    for (code in listOf("invalid_client", "invalid_request")) {
      replies.clear()
      replies += Reply(401, """{"error":"$code","detail":"leaked"}""")
      val error = assertThrows<AccountCredentialException> { resolve() }
      assertFalse(error.message!!.contains("leaked"))
      // Only the owner of a refused account can help. An attempt that ended is not their problem.
      assertFalse(error is AccountRefusedException)
    }
    replies.clear()
    replies += Reply(403, """{"error":"access_denied","detail":"leaked"}""")
    assertFalse(assertThrows<AccountRefusedException> { resolve() }.message!!.contains("leaked"))
    assertEquals(3, requests.size)
  }

  @Test
  fun `a refusal that is not the authority's own is tried again`() {
    replies += Reply(403, "<html>proxy</html>")
    replies += Reply(401, """{"error":"other"}""")
    replies += Reply(200, """{"value": "key"}""")

    assertEquals(mapOf("value" to TextNode.valueOf("key")), resolve())
    assertEquals(listOf(1L, 2L), waits)
  }

  @Test
  fun `a redirect is refused`() {
    replies += Reply(307, "")

    assertThrows<AccountCredentialException> { resolve() }
    assertEquals(1, requests.size)
  }

  @Test
  fun `waits until the date that a busy authority names`() {
    val date = DateTimeFormatter.RFC_1123_DATE_TIME.format(OffsetDateTime.now(ZoneOffset.UTC).plusSeconds(60))
    replies += Reply(503, "", retryAfter = date)
    replies += Reply(200, """{"value": "key"}""")

    resolve()

    assertTrue(waits.single() in 50..60, "waited $waits")
  }

  @Test
  fun `values that are not text keep their meaning`() {
    replies += Reply(200, """{"value": {"client_email": "a@b", "port": 5432, "key": null, "note": ""}}""")
    val parts = resolve()

    assertEquals(5432, parts["port"]?.intValue())
    assertEquals(setOf("client_email", "port", "value"), parts.keys)
    // A service account key is one secret: the whole object, preserving its JSON type.
    assertEquals(
      Jsons.deserialize("""{"client_email": "a@b", "port": 5432, "key": null, "note": ""}"""),
      parts.getValue("value"),
    )

    replies.clear()
    replies += Reply(200, """{"value": null}""")
    assertEquals(emptyMap<String, JsonNode>(), resolve())
  }

  @Test
  fun `an expired attempt cannot collect material`() {
    val expired = ATTEMPT.copy(expiresAt = OffsetDateTime.now().minusSeconds(1))
    val error = assertThrows<AccountCredentialException> { client.resolve(authority(), expired, "secret") }
    assertFalse(error is AccountRefusedException)
    assertEquals(0, requests.size)
  }

  @Test
  fun `running out of time while the authority is busy does not blame the account`() {
    replies += Reply(503, "", retryAfter = "60")
    val short = ATTEMPT.copy(expiresAt = OffsetDateTime.now().plusSeconds(30))

    val error = assertThrows<AccountCredentialException> { client.resolve(authority(), short, "secret") }

    assertFalse(error is AccountRefusedException)
    assertEquals(1, requests.size)
    assertTrue(waits.isEmpty())
  }

  @Test
  fun `malformed success responses do not expose secret material`() {
    replies += Reply(200, "synthetic-secret-not-json")
    val error = assertThrows<AccountCredentialException> { resolve() }
    assertFalse(error.toString().contains("synthetic-secret-not-json"))
    assertEquals(null, error.cause)
  }

  @Test
  fun `an unencrypted address is refused`() {
    replies += Reply(200, "{}")
    assertThrows<AccountCredentialException> { client.resolve(authority(allowHttp = false), ATTEMPT, "secret") }
    assertEquals(0, requests.size)
  }

  private fun resolve() = client.resolve(authority(), ATTEMPT, "secret")

  private fun authority(allowHttp: Boolean = true) =
    WorkloadCredentialsOpenResponse("http://127.0.0.1:${server.address.port}", null, allowHttp, listOf(ATTEMPT))

  companion object {
    private val ATTEMPT =
      WorkloadCredentialAttempt(
        attemptId = UUID.randomUUID(),
        bindingId = UUID.randomUUID(),
        profileId = "example",
        mode = WorkloadCredentialMode.MATERIAL,
        tenantId = UUID.randomUUID(),
        accountWorkspaceId = UUID.randomUUID(),
        expiresAt = OffsetDateTime.now().plusMinutes(15),
      )
  }
}
