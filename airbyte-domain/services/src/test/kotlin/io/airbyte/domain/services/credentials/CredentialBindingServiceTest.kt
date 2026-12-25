/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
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
      """{"host": "db", "username": {"_secret": "account:$BINDING/postgres.login#username"},
         "password": {"_secret": "account:$BINDING/postgres.login#password"}}""",
    )

  @Test
  fun `a login fills its fields with references and nothing else`() {
    assertEquals(saved, apply("""{"host": "db", "username": "ignored"}""", postgres))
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
  fun `masks keep the saved references without asking the authority`() {
    assertEquals(saved, apply("""{"host": "db", "username": "**********", "password": "**********"}""", persisted = saved))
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

  private fun service(config: AirbyteCredentialAuthorityConfig) =
    CredentialBindingService(config, CredentialProfileCatalogue(config), mappings, authority)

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
