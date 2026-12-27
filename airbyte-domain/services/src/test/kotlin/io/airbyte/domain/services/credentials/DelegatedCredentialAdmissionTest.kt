/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.sun.net.httpserver.HttpServer
import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialRefusal
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.assertTimeoutPreemptively
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference

class DelegatedCredentialAdmissionTest {
  private data class Received(
    val method: String,
    val authorization: String?,
    val body: String,
  )

  private val connection = UUID(9, 9)
  private val operation = UUID(10, 10)
  private val attempt = UUID(11, 11)
  private val context = CredentialAdmissionContext(ACCOUNT, connection, POSTGRES, mapOf("login" to BINDING), emptyMap())
  private val settings = ENABLED
  private val job = CredentialJob("actual-workload", operation, WORKSPACE, CredentialOperation.READ, "{}")
  private val expiry = OffsetDateTime.now().plusMinutes(10)

  private fun response(
    operationId: UUID = operation,
    tenant: UUID = ACCOUNT.tenantId,
    groups: Map<String, Any> =
      mapOf("login" to mapOf("tenant_id" to tenant, "workspace_id" to ACCOUNT.workspaceId, "attempt_id" to attempt)),
  ) = Jsons.jsonNode(mapOf("operation_id" to operationId, "expires_at" to expiry.toString(), "groups" to groups))

  @Test
  fun `an exact batch is returned without opening or settling individual attempts`() {
    val received = AtomicReference<String>()
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/admit") { exchange ->
      received.set(exchange.requestBody.bufferedReader().readText())
      val bytes = Jsons.serialize(response()).toByteArray()
      exchange.sendResponseHeaders(200, bytes.size.toLong())
      exchange.responseBody.use { it.write(bytes) }
    }
    server.start()
    try {
      val client = DelegatedCredentialAdmission(settings.copy(controlUrl = "http://127.0.0.1:${server.address.port}/admit", allowHttp = true))
      val receipt = client.admit(job, context, mapOf("login" to "ff".repeat(32)), json("""{"version":1}"""))
      assertEquals(mapOf("login" to attempt), receipt.attempts)
      assertEquals(expiry, receipt.expiresAt)
      val body = json(received.get())
      assertEquals(connection.toString(), body.path("connection_id").asText())
      assertEquals("actual-workload", body.path("workload_ref").asText())
      assertEquals("read", body.path("operation").asText())
      assertEquals(List(32) { 255 }, body.path("groups").path("login").map { it.asInt() })
      assertFalse(body.has("client_secret"))
      assertFalse(body.has("binding_id"))
    } finally {
      server.stop(0)
    }
  }

  /** Answers every request with [status], and returns what the owner received. */
  private fun withOwner(
    status: Int,
    block: (DelegatedCredentialAdmission) -> Unit,
  ): List<Received> {
    val received = mutableListOf<Received>()
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/") { exchange ->
      received +=
        Received(exchange.requestMethod, exchange.requestHeaders.getFirst("Authorization"), exchange.requestBody.bufferedReader().readText())
      exchange.responseHeaders.add("Location", "/elsewhere")
      exchange.sendResponseHeaders(status, -1)
      exchange.close()
    }
    server.start()
    try {
      block(DelegatedCredentialAdmission(settings.copy(controlUrl = "http://127.0.0.1:${server.address.port}/admit", allowHttp = true)))
    } finally {
      server.stop(0)
    }
    return received
  }

  @Test
  fun `every answer that is not an outage is final and is asked for once`() {
    val refusals =
      mapOf(
        307 to CredentialRefusal.INVALID,
        400 to CredentialRefusal.INVALID,
        403 to CredentialRefusal.DENIED,
        404 to CredentialRefusal.DENIED,
        409 to CredentialRefusal.STARTED_TWICE,
        413 to CredentialRefusal.INVALID,
        422 to CredentialRefusal.INVALID,
        429 to CredentialRefusal.INVALID,
      )
    for ((status, refusal) in refusals) {
      val received =
        withOwner(status) { owner ->
          val error =
            assertThrows<CredentialAuthorityRefusedException>("HTTP $status") {
              owner.admit(job, context, mapOf("login" to "ff".repeat(32)), json("{}"))
            }
          assertEquals(refusal, error.refusal, "HTTP $status")
        }
      assertEquals(1, received.size, "HTTP $status")
    }
  }

  @Test
  fun `an outage is reported as one, and asking again sends the identical request`() {
    // The owner compares the evidence as a whole, so the fields of an original image must arrive as null, not be missing.
    val evidence =
      json(
        """{"version":1,"runtime_image":null,"runtime_release_id":null,"runtime_version":null,"manifest_sha256":null,"authenticators":null}""",
      )
    for (status in listOf(500, 502, 503, 504)) {
      val received =
        withOwner(status) { owner ->
          repeat(2) {
            assertThrows<CredentialAuthorityUnavailableException> {
              owner.admit(job, context, mapOf("login" to "0f".repeat(32)), evidence)
            }
          }
        }
      assertEquals(2, received.size)
      assertEquals(received[0], received[1])
      assertEquals("POST", received[0].method)
      assertEquals("Bearer token", received[0].authorization)
      assertEquals(evidence, json(received[0].body).path("runtime_evidence"))
    }
  }

  @Test
  fun `a token that the owner does not accept is not the fault of the account`() {
    val received =
      withOwner(401) { owner ->
        assertThrows<CredentialAuthorityUnavailableException> { owner.admit(job, context, mapOf("login" to "ff".repeat(32)), json("{}")) }
      }
    assertEquals(1, received.size)
  }

  @Test
  fun `an owner that stops half way through its answer is an outage`() {
    val done = CountDownLatch(1)
    val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/admit") { exchange ->
      exchange.sendResponseHeaders(200, 100)
      exchange.responseBody.write('{'.code)
      exchange.responseBody.flush()
      done.await()
      exchange.close()
    }
    server.start()
    try {
      val owner = DelegatedCredentialAdmission(settings.copy(controlUrl = "http://127.0.0.1:${server.address.port}/admit", allowHttp = true))
      owner.timeout = Duration.ofSeconds(1)
      assertTimeoutPreemptively(Duration.ofSeconds(20)) {
        assertThrows<CredentialAuthorityUnavailableException> { owner.admit(job, context, mapOf("login" to "ff".repeat(32)), json("{}")) }
      }
    } finally {
      done.countDown()
      server.stop(0)
    }
  }

  @Test
  fun `an owner that cannot be reached is an outage`() {
    val closed = ServerSocket(0).use { it.localPort }
    val owner = DelegatedCredentialAdmission(settings.copy(controlUrl = "http://127.0.0.1:$closed/admit", allowHttp = true))
    assertThrows<CredentialAuthorityUnavailableException> { owner.admit(job, context, mapOf("login" to "ff".repeat(32)), json("{}")) }
  }

  @Test
  fun `wrong scope operation and partial groups are refused`() {
    val admission = DelegatedCredentialAdmission(settings)
    listOf(
      response(operationId = UUID.randomUUID()),
      response(tenant = UUID.randomUUID()),
      response(groups = emptyMap()),
      response(groups = mapOf("extra" to json("{}"))),
    ).forEach { malformed ->
      assertThrows<CredentialAuthorityUnavailableException> { admission.parse(malformed, job, context, setOf("login")) }
    }
  }

  @Test
  fun `a source stores only references and delegated correlation without workspace lookup`() {
    val service = CredentialBindingService(settings, catalogue(settings))
    val incoming =
      Jsons.jsonNode(
        mapOf(
          "host" to "db.example",
          "port" to 5432,
          "username" to "reader",
          AccountCredentialReferences.ADMISSION_CONTEXT to context.toNode(),
        ),
      )
    val bindings = listOf(CredentialBindingRequest(BINDING, "postgres.login"))
    val stored = service.applyBindings(POSTGRES, false, null, incoming, bindings)
    assertEquals(
      BINDING,
      AccountCredentialReferences
        .find(stored)
        .values
        .first()
        .bindingId,
    )
    assertEquals(
      "reader",
      CredentialAdmissionContext
        .read(stored)
        .expectedMaterial
        .getValue("postgres.login")
        .getValue("username")
        .asText(),
    )
    assertFalse(AccountCredentialReferences.mask(stored).has(AccountCredentialReferences.ADMISSION_CONTEXT))
    assertTrue(stored.has(AccountCredentialReferences.ADMISSION_CONTEXT))
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(POSTGRES, false, stored, incoming, bindings)
    }
  }

  @Test
  fun `a correlation without explicit bindings is refused`() {
    val service = CredentialBindingService(ENABLED, catalogue())
    val incoming = Jsons.jsonNode(mapOf(AccountCredentialReferences.ADMISSION_CONTEXT to context.toNode()))
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(POSTGRES, false, null, incoming, emptyList())
    }
  }
}
