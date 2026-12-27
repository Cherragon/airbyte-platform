/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.sun.net.httpserver.HttpServer
import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialOperation
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.net.InetSocketAddress
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

class DelegatedCredentialAdmissionTest {
  private val connection = UUID(9, 9)
  private val operation = UUID(10, 10)
  private val attempt = UUID(11, 11)
  private val context = CredentialAdmissionContext(ACCOUNT, connection, POSTGRES, mapOf("login" to BINDING), emptyMap())
  private val settings = ENABLED.copy(adapter = "delegated", installationId = "", deploymentEpoch = "")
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
    val mappings = mockk<AccountWorkspaceMappingService>()
    val authority = mockk<CredentialAuthority>()
    val service = CredentialBindingService(settings, catalogue(settings), mappings, authority)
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
    val stored = service.applyBindings(io.airbyte.domain.models.WorkspaceId(WORKSPACE), POSTGRES, false, null, incoming, bindings)
    assertEquals(BINDING, AccountCredentialReferences.find(stored).values.first().bindingId)
    assertEquals("reader", CredentialAdmissionContext.read(stored).expectedMaterial.getValue("postgres.login").getValue("username").asText())
    assertFalse(AccountCredentialReferences.mask(stored).has(AccountCredentialReferences.ADMISSION_CONTEXT))
    assertTrue(stored.has(AccountCredentialReferences.ADMISSION_CONTEXT))
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(io.airbyte.domain.models.WorkspaceId(WORKSPACE), POSTGRES, false, stored, incoming, bindings)
    }
    verify {
      authority wasNot Called
      mappings wasNot Called
    }
  }

  @Test
  fun `the fixture and delegated modes cannot be mixed`() {
    val service = CredentialBindingService(ENABLED, catalogue(), mockk(), mockk())
    val incoming = Jsons.jsonNode(mapOf(AccountCredentialReferences.ADMISSION_CONTEXT to context.toNode()))
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(io.airbyte.domain.models.WorkspaceId(WORKSPACE), POSTGRES, false, null, incoming, emptyList())
    }
  }
}
