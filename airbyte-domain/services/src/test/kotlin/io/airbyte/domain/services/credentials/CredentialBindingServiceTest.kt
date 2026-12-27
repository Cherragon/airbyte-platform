/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.mockk.every
import io.mockk.mockk
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class CredentialBindingServiceTest {
  private val workspaceId = WorkspaceId(UUID.randomUUID())
  private val mappings: AccountWorkspaceMappingService = mockk { every { find(any()) } returns ACCOUNT }
  private val service = service(ENABLED)

  private val postgres = CredentialBindingRequest(BINDING, RESOURCE, "postgres.login")
  private val gmail = CredentialBindingRequest(BINDING, RESOURCE, "gmail.oauth")
  private val saved =
    json(
      """{"host": "db", "port": 5432, "username": {"_secret": "account:$BINDING/$RESOURCE/postgres.login#username"},
         "password": {"_secret": "account:$BINDING/$RESOURCE/postgres.login#password"}}""",
    )

  @Test
  fun `a login fills its fields with references and leaves where the database is to the source`() {
    assertEquals(saved, apply("""{"host": "db", "port": 5432, "username": "ignored"}""", postgres))
  }

  @Test
  fun `choosing the account again can move the source to another server`() {
    val moved = apply("""{"host": "elsewhere", "port": 5433}""", postgres, persisted = saved)

    assertEquals(listOf("elsewhere", 5433), listOf(moved.path("host").textValue(), moved.path("port").intValue()))
  }

  @Test
  fun `a source with an unusable address is refused`() {
    listOf(""""port": 5432""", """"host": "db"""", """"host": "", "port": 5432""", """"host": "db/x?socketFactory=y", "port": 5432""")
      .plus(listOf(""""host": "db", "port": 0""", """"host": "db", "port": "5432""""))
      .forEach { assertRejected("{$it}", postgres) }
  }

  @Test
  fun `a login at the top level is a profile of its own`() {
    val topLevel = CredentialBindingRequest(BINDING, RESOURCE, "gmail.token.top-level")
    val reference = """{"_secret": "account:$BINDING/$RESOURCE/gmail.token.top-level#value"}"""

    assertEquals(
      json("""{"include_spam_and_trash": false, "client_id": $reference, "client_secret": $reference, "client_refresh_token": $reference}"""),
      apply("""{"include_spam_and_trash": false}""", topLevel, definition = GMAIL),
    )
  }

  @Test
  fun `a renewable login replaces the login chosen before`() {
    val result = apply("""{"credentials": {"auth_type": "Service", "service_account_info": "old"}, "num_workers": 2}""", gmail, definition = GMAIL)

    val reference = """{"_secret": "account:$BINDING/$RESOURCE/gmail.oauth#value"}"""
    assertEquals(
      json(
        """{"num_workers": 2, "credentials": {"auth_type": "Client", "client_id": $reference,
           "client_secret": $reference, "client_refresh_token": $reference}}""",
      ),
      result,
    )
  }

  @Test
  fun `masks keep the saved references`() {
    assertEquals(saved, apply("""{"host": "db", "port": 5432, "username": "**********", "password": "**********"}""", persisted = saved))
  }

  @Test
  fun `an update can replace a reference with a typed value`() {
    val typed = """{"host": "db", "username": "someone", "password": "typed"}"""

    assertEquals(json(typed), apply(typed, persisted = saved))
  }

  @Test
  fun `a reference that was not chosen as a binding is refused in either form`() {
    val coordinate = "account:$BINDING/$RESOURCE/postgres.login#password"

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
    val address = """"host": "db", "port": 5432"""
    assertRejected("""{$address, $tunnel}""", postgres)
    assertRejected("""{$address, "jdbc_url_params": "socketFactory=x"}""", postgres)
    assertRejected("""{$address, "jdbc_url_params": {"socketFactory": "x"}}""", postgres)
    assertRejected("""{$address, "entra_service_principal_auth": true}""", postgres)
    apply("""{$address, "entra_service_principal_auth": false}""", postgres)

    apply("""{"host": "db", "port": 5432, "tunnel_method": {"tunnel_method": "NO_TUNNEL"}, "jdbc_url_params": "", $login}""", persisted = saved)
    apply("""{"host": "elsewhere", "port": 1, "username": "someone", "password": "typed"}""", persisted = saved)
  }

  @Test
  fun `an account needs an approved release of the connector`() {
    val gmail = CredentialBindingRequest(BINDING, RESOURCE, "gmail.oauth")

    val nothingApproved = ENABLED.copy(runtimeInventory = """{"releases":[],"connectors":[],"builder":[]}""")

    val refused =
      assertThrows<CredentialBindingRejectedException> {
        service(nothingApproved).applyBindings(WorkspaceId(UUID.randomUUID()), GMAIL, false, null, json("{}"), listOf(gmail))
      }
    assertEquals("No exact connector release is approved for this connected account.", refused.message)
  }

  @Test
  fun `choosing another login option drops the account that the saved one used`() {
    val reference = """{"_secret": "account:$BINDING/$RESOURCE/gmail.oauth#value"}"""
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
    assertRejected("{}", CredentialBindingRequest(BINDING, RESOURCE, "missing"))
    every { mappings.find(workspaceId) } returns null
    assertRejected("{}", postgres)
  }

  private fun service(config: AirbyteCredentialAuthorityConfig) = CredentialBindingService(config, catalogue(config), mappings)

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
