/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.sun.net.httpserver.HttpServer
import io.airbyte.commons.json.Jsons
import io.airbyte.domain.models.credentials.CredentialAttemptIdentity
import io.airbyte.domain.models.credentials.CredentialAttemptOpening
import io.airbyte.domain.models.credentials.CredentialAttemptReceipt
import io.airbyte.domain.models.credentials.CredentialAttemptStatus
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialRefusal
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.net.InetSocketAddress
import java.time.OffsetDateTime
import java.util.UUID

class HttpCredentialAuthorityTest {
  private var status = 200
  private var response = "{}"
  private val requests = mutableListOf<Triple<String, String?, String>>()
  private val server =
    HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
      createContext("/") { exchange ->
        val body = exchange.requestBody.readBytes().decodeToString()
        requests += Triple(exchange.requestURI.path, exchange.requestHeaders.getFirst("Authorization"), body)
        exchange.sendResponseHeaders(status, response.length.toLong())
        exchange.responseBody.use { it.write(response.toByteArray()) }
      }
      start()
    }
  private val url = "http://127.0.0.1:${server.address.port}"
  private val authority =
    HttpCredentialAuthority(
      AirbyteCredentialAuthorityConfig(
        adapter = HttpCredentialAuthority.ADAPTER,
        controlUrl = "$url/control/v1/",
        controlToken = "control",
        dataUrl = url,
        allowHttp = true,
      ),
    )

  @AfterEach
  fun stop() = server.stop(0)

  @Test
  fun `describes an account`() {
    response =
      """{"name": "Warehouse", "provider": "postgres", "kind": "username_password", "status": "active", "issues_tokens": false,
         "scopes": [], "details": {"host": "db", "port": 5432}, "parts": ["password", "username"],
         "authority_version": "version-1"}"""

    assertEquals(POSTGRES_ACCOUNT, authority.describe(ACCOUNT, BINDING))

    val (path, authorization, body) = requests.single()
    assertEquals("/control/v1/bindings/describe", path)
    assertEquals("Bearer control", authorization)
    assertEquals(
      json("""{"tenant_id": "${ACCOUNT.tenantId}", "workspace_id": "${ACCOUNT.workspaceId}", "binding_id": "$BINDING"}"""),
      Jsons.deserialize(body),
    )
  }

  @Test
  fun `opens an attempt with everything that identifies it`() {
    response = receipt("admitted", """"2030-01-02T03:04:05Z"""")

    assertEquals(CredentialAttemptReceipt(identity.attemptId, CredentialAttemptStatus.ADMITTED, 3, expiresAt), open())

    val (path, _, body) = requests.single()
    assertEquals("/control/v1/attempts/open", path)
    assertEquals(
      Jsons.jsonNode(
        identityFields +
          mapOf(
            "binding_id" to "$BINDING",
            "authentication_digest" to "a".repeat(64),
            "expected_authority_version" to "version-1",
            "expires_at" to "2030-01-02T03:04:05Z",
          ),
      ),
      Jsons.deserialize(body),
    )
  }

  @Test
  fun `ends an attempt by the same identity and reports how it ended`() {
    response = receipt("expired", "null")

    assertEquals(CredentialAttemptReceipt(identity.attemptId, CredentialAttemptStatus.EXPIRED, 3, null), authority.end(identity, canceled = true))

    val (path, _, body) = requests.single()
    assertEquals("/control/v1/attempts/settle", path)
    assertEquals(Jsons.jsonNode(identityFields + ("status" to "canceled")), Jsons.deserialize(body))
  }

  @Test
  fun `only an account can be unknown`() {
    status = 404

    assertNull(authority.describe(ACCOUNT, BINDING))
    assertThrows<CredentialAuthorityRefusedException> { authority.end(identity, canceled = false) }
  }

  @Test
  fun `an answer that is not a receipt leaves the outcome unknown`() {
    listOf("", "leaked", "{}", receipt("active", "null"), receipt("admitted", """"leaked"""")).forEach {
      response = it
      val unknown = assertThrows<CredentialAuthorityUnavailableException> { open() }
      assertFalse(unknown.message!!.contains("leaked"))
    }
  }

  @Test
  fun `a refusal is told apart from an outage and never repeats the response`() {
    response = "leaked"
    mapOf(403 to CredentialRefusal.DENIED, 409 to CredentialRefusal.CHANGED, 400 to CredentialRefusal.INVALID).forEach { (code, refusal) ->
      status = code
      val refused = assertThrows<CredentialAuthorityRefusedException> { open() }
      assertEquals(refusal, refused.refusal)
      assertFalse(refused.message!!.contains("leaked"))
    }

    // 401 is about this Airbyte's own token, so it must not look like a problem with the account.
    listOf(401, 429, 503).forEach {
      status = it
      assertThrows<CredentialAuthorityUnavailableException> { open() }
    }
    server.stop(0)
    assertThrows<CredentialAuthorityUnavailableException> { open() }
  }

  @Test
  fun `the control address must be private and authenticated`() {
    val config = AirbyteCredentialAuthorityConfig(controlUrl = "http://authority", controlToken = "control")
    assertThrows<IllegalArgumentException> { HttpCredentialAuthority(config) }
    assertThrows<IllegalArgumentException> { HttpCredentialAuthority(config.copy(controlUrl = "https://authority", controlToken = "")) }
  }

  private val identity =
    CredentialAttemptIdentity(UUID.randomUUID(), INSTALLATION, ACCOUNT, ACCOUNT.resourceId, CredentialOperation.READ, UUID.randomUUID())
  private val identityFields =
    mapOf(
      "tenant_id" to "${ACCOUNT.tenantId}",
      "workspace_id" to "${ACCOUNT.workspaceId}",
      "resource_id" to "${ACCOUNT.workspaceId}",
      "installation_id" to "${INSTALLATION.id}",
      "deployment_epoch" to "${INSTALLATION.deploymentEpoch}",
      "attempt_id" to "${identity.attemptId}",
      "operation" to "read",
      "operation_id" to "${identity.operationId}",
    )
  private val expiresAt = OffsetDateTime.parse("2030-01-02T03:04:05Z")

  private fun receipt(
    status: String,
    expiresAt: String,
  ) = """{"attempt_id": "${identity.attemptId}", "status": "$status", "generation": 3, "expires_at": $expiresAt}"""

  private fun open() = authority.open(CredentialAttemptOpening(identity, BINDING, "a".repeat(64), "version-1", expiresAt))
}
