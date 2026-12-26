/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.sun.net.httpserver.HttpServer
import io.airbyte.commons.json.Jsons
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialOperation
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
        enabled = true,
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
      """{"name": "Warehouse", "provider": "postgres", "kind": "username_password", "status": "active",
         "scopes": [], "details": {"host": "db", "port": 5432}, "parts": ["password", "username"]}"""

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
  fun `an unknown account or attempt is not an error`() {
    status = 404

    assertNull(authority.describe(ACCOUNT, BINDING))
    assertFalse(authority.end(ACCOUNT, UUID.randomUUID(), canceled = false))
  }

  @Test
  fun `a refusal is told apart from an outage and never repeats the response`() {
    response = "leaked"
    status = 403
    val refused = assertThrows<CredentialAuthorityRefusedException> { open() }
    assertFalse(refused.message!!.contains("leaked"))

    // 401 is about this Airbyte's own token, so it must not look like a problem with the account.
    listOf(401, 429, 503).forEach {
      status = it
      assertThrows<CredentialAuthorityUnavailableException> { open() }
    }
    server.stop(0)
    assertThrows<CredentialAuthorityUnavailableException> { open() }
  }

  private fun open() =
    authority.open(
      ACCOUNT,
      BINDING,
      UUID.randomUUID(),
      CredentialOperation.READ,
      UUID.randomUUID(),
      "a".repeat(64),
      OffsetDateTime.now().plusHours(1),
    )
}
