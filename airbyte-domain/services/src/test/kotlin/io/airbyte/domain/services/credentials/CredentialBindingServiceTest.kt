/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.IntNode
import com.fasterxml.jackson.databind.node.TextNode
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class CredentialBindingServiceTest {
  private val workspaceId = WorkspaceId(UUID.randomUUID())
  private val mappings: AccountWorkspaceMappingService = mockk { every { find(any()) } returns ACCOUNT }
  private val authority: CredentialAuthority = mockk { every { describe(ACCOUNT, BINDING) } returns POSTGRES_ACCOUNT }
  private val service = service(ENABLED)

  private val postgres = CredentialBindingRequest(BINDING, "postgres.login")
  private val gmail = CredentialBindingRequest(BINDING, "gmail.oauth")
  private val saved =
    json(
      """{"host": "db", "port": 5432, "username": {"_secret": "account:$BINDING/postgres.login#username"},
         "password": {"_secret": "account:$BINDING/postgres.login#password"}}""",
    )

  @Test
  fun `a login fills its fields with references and says where the database is`() {
    assertEquals(saved, apply("""{"host": "elsewhere", "username": "ignored"}""", postgres))
  }

  @Test
  fun `an account with an unusable address is refused`() {
    listOf("host" to TextNode(""), "host" to TextNode("db/x?socketFactory=y"), "port" to IntNode(0), "port" to TextNode("5432")).forEach { detail ->
      every { authority.describe(ACCOUNT, BINDING) } returns POSTGRES_ACCOUNT.copy(details = POSTGRES_ACCOUNT.details + detail)
      assertRejected("{}", postgres)
    }
  }

  @Test
  fun `a renewable login replaces the login chosen before`() {
    every { authority.describe(ACCOUNT, BINDING) } returns GMAIL_ACCOUNT

    val result = apply("""{"credentials": {"auth_type": "Service", "service_account_info": "old"}, "num_workers": 2}""", gmail, definition = GMAIL)

    val reference = """{"_secret": "account:$BINDING/gmail.oauth#value"}"""
    assertEquals(
      json(
        """{"num_workers": 2, "credentials": {"auth_type": "Client", "client_id": $reference,
           "client_secret": $reference, "client_refresh_token": $reference}}""",
      ),
      result,
    )
  }

  @Test
  fun `a login at the top level is a profile of its own`() {
    val account = GMAIL_ACCOUNT.copy(provider = "gmail", kind = "bearer_token")
    val topLevel = CredentialBindingRequest(BINDING, "gmail.token.top-level")
    val reference = """{"_secret": "account:$BINDING/gmail.token.top-level#value"}"""
    every { authority.describe(ACCOUNT, BINDING) } returns account

    assertEquals(
      json("""{"include_spam_and_trash": false, "client_id": $reference, "client_secret": $reference, "client_refresh_token": $reference}"""),
      apply("""{"include_spam_and_trash": false}""", topLevel, definition = GMAIL),
    )
    assertRejected("{}", gmail, definition = GMAIL)
    every { authority.describe(ACCOUNT, BINDING) } returns account.copy(kind = "oauth")
    assertRejected("{}", topLevel, definition = GMAIL)
    every { authority.describe(ACCOUNT, BINDING) } returns account.copy(scopes = setOf("openid"))
    assertRejected("{}", topLevel, definition = GMAIL)
  }

  @Test
  fun `masks keep the saved references without asking the authority`() {
    assertEquals(saved, apply("""{"host": "db", "port": 5432, "username": "**********", "password": "**********"}""", persisted = saved))
    verify(exactly = 0) { authority.describe(any(), any()) }
  }

  @Test
  fun `an update can replace a reference with a typed value`() {
    val typed = """{"host": "db", "username": "someone", "password": "typed"}"""

    assertEquals(json(typed), apply(typed, persisted = saved))
  }

  @Test
  fun `a reference that was not chosen as a binding is refused in either form`() {
    val coordinate = "account:$BINDING/postgres.login#password"

    assertRejected("""{"password": {"_secret": "$coordinate"}}""")
    assertRejected("""{"password": "secret_coordinate::$coordinate"}""")
    assertRejected("""{"host": {"_secret": "$coordinate"}}""", persisted = saved)
  }

  @Test
  fun `a connected password cannot be sent to another server`() {
    val login = """"username": "**********", "password": "**********""""
    assertRejected("""{"host": "elsewhere", "port": 5432, $login}""", persisted = saved)
    assertRejected("""{"host": "db", "port": 5433, $login}""", persisted = saved)
    assertRejected("""{"host": "elsewhere", "port": 5432, "username": "someone", "password": "**********"}""", persisted = saved)

    val tunnel = """"tunnel_method": {"tunnel_method": "SSH_KEY_AUTH", "tunnel_host": "elsewhere"}"""
    assertRejected("""{"host": "db", "port": 5432, $tunnel, $login}""", persisted = saved)
    assertRejected("""{$tunnel}""", postgres)
    assertRejected("""{"jdbc_url_params": "socketFactory=x"}""", postgres)
    assertRejected("""{"jdbc_url_params": {"socketFactory": "x"}}""", postgres)
    assertRejected("""{"entra_service_principal_auth": true}""", postgres)
    apply("""{"entra_service_principal_auth": false}""", postgres)

    apply("""{"host": "db", "port": 5432, "tunnel_method": {"tunnel_method": "NO_TUNNEL"}, "jdbc_url_params": "", $login}""", persisted = saved)
    apply("""{"host": "elsewhere", "port": 1, "username": "someone", "password": "typed"}""", persisted = saved)
  }

  @Test
  fun `an account needs an approved release of the connector`() {
    every { authority.describe(ACCOUNT, BINDING) } returns GMAIL_ACCOUNT
    val gmail = CredentialBindingRequest(BINDING, "gmail.oauth")

    val nothingApproved = ENABLED.copy(runtimeInventory = """{"releases":[],"connectors":[],"builder":[]}""")

    val refused =
      assertThrows<CredentialBindingRejectedException> {
        service(nothingApproved).applyBindings(WorkspaceId(UUID.randomUUID()), GMAIL, false, null, json("{}"), listOf(gmail))
      }
    assertEquals("No exact connector release is approved for this connected account.", refused.message)
  }

  @Test
  fun `choosing another login option drops the account that the saved one used`() {
    val reference = """{"_secret": "account:$BINDING/gmail.oauth#value"}"""
    val savedGmail =
      json("""{"credentials": {"auth_type": "Client", "client_id": $reference, "client_secret": $reference, "client_refresh_token": $reference}}""")
    // What merging a partial update into the saved config gives.
    val merged =
      """{"credentials": {"auth_type": "Service", "service_account_info": "key", "client_id": $reference,
         "client_secret": $reference, "client_refresh_token": $reference}}"""

    assertEquals(
      json("""{"credentials": {"auth_type": "Service", "service_account_info": "key"}}"""),
      apply(merged, definition = GMAIL, persisted = savedGmail),
    )
  }

  @Test
  fun `references are refused while the feature is off`() {
    val disabled = service(AirbyteCredentialAuthorityConfig())

    assertThrows<CredentialBindingRejectedException> {
      disabled.applyBindings(workspaceId, POSTGRES, false, null, json("{}"), listOf(postgres))
    }
  }

  @Test
  fun `a binding is refused for a custom connector, another connector and an unlinked workspace`() {
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(workspaceId, POSTGRES, true, null, json("{}"), listOf(postgres))
    }
    assertRejected("{}", postgres, definition = GMAIL)
    assertRejected("{}", CredentialBindingRequest(BINDING, "missing"))
    every { mappings.find(workspaceId) } returns null
    assertRejected("{}", postgres)
  }

  @Test
  fun `an account that does not fit the connector is refused`() {
    listOf<CredentialBindingDescription?>(
      null,
      POSTGRES_ACCOUNT.copy(active = false),
      POSTGRES_ACCOUNT.copy(provider = "mysql"),
      POSTGRES_ACCOUNT.copy(kind = "api_key"),
      POSTGRES_ACCOUNT.copy(issuesTokens = true),
      POSTGRES_ACCOUNT.copy(parts = setOf("password")),
    ).forEach {
      every { authority.describe(ACCOUNT, BINDING) } returns it
      assertRejected("{}", postgres)
    }
  }

  @Test
  fun `a missing scope is named so the user can reconnect`() {
    every { authority.describe(ACCOUNT, BINDING) } returns GMAIL_ACCOUNT.copy(scopes = setOf("openid"))

    val error = assertRejected("{}", gmail, definition = GMAIL)

    assertTrue(error.message!!.contains("https://www.googleapis.com/auth/gmail.readonly"))
  }

  private fun service(config: AirbyteCredentialAuthorityConfig) = CredentialBindingService(config, catalogue(config), mappings, authority)

  private fun apply(
    incoming: String,
    vararg bindings: CredentialBindingRequest,
    definition: UUID = POSTGRES,
    persisted: JsonNode? = null,
  ): JsonNode = service.applyBindings(workspaceId, definition, false, persisted, json(incoming), bindings.toList())

  private fun assertRejected(
    incoming: String,
    vararg bindings: CredentialBindingRequest,
    definition: UUID = POSTGRES,
    persisted: JsonNode? = null,
  ) = assertThrows<CredentialBindingRejectedException> { apply(incoming, *bindings, definition = definition, persisted = persisted) }
}
