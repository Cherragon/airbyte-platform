/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class CredentialBindingServiceTest {
  private val service = CredentialBindingService(ENABLED, catalogue())
  private val binding = CredentialBindingRequest(BINDING, "postgres.login")
  private val context = CredentialAdmissionContext(ACCOUNT, UUID(9, 9), POSTGRES, mapOf("login" to BINDING), emptyMap())

  private fun config() =
    Jsons.jsonNode(
      mapOf(
        "host" to "db",
        "port" to 5432,
        "username" to "reader",
        AccountCredentialReferences.ADMISSION_CONTEXT to context.toNode(),
      ),
    )

  @Test
  fun `ordinary connector config needs no admission`() {
    val ordinary = json("""{"host":"db","password":"local"}""")
    assertEquals(
      ordinary,
      CredentialBindingService(ENABLED.copy(enabled = false), catalogue()).applyBindings(POSTGRES, false, null, ordinary, emptyList()),
    )
  }

  @Test
  fun `public identity is pinned and secrets become references`() {
    val stored = service.applyBindings(POSTGRES, false, null, config(), listOf(binding))
    assertEquals(setOf("/username", "/password"), AccountCredentialReferences.find(stored).keys.map { it.toString() }.toSet())
    assertEquals("reader", CredentialAdmissionContext.read(stored).expectedMaterial.getValue(binding.profileId).getValue("username").asText())
    assertFalse(AccountCredentialReferences.mask(stored).has(AccountCredentialReferences.ADMISSION_CONTEXT))
    assertEquals(stored, service.applyBindings(POSTGRES, false, stored, stored, emptyList()))
    val changed = stored.deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>().put("host", "other")
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(POSTGRES, false, stored, changed, listOf(binding))
    }
  }

  @Test
  fun `reject missing correlation wrong binding duplicates custom connectors and unapproved profiles`() {
    val missing = config().deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>()
    missing.remove(AccountCredentialReferences.ADMISSION_CONTEXT)
    listOf(
      missing to listOf(binding),
      config() to listOf(binding.copy(bindingId = UUID.randomUUID())),
      config() to listOf(binding, binding),
      config() to listOf(binding.copy(profileId = "unknown")),
      config() to emptyList(),
    ).forEach { (input, bindings) ->
      assertThrows<CredentialBindingRejectedException> {
        service.applyBindings(POSTGRES, false, null, input, bindings)
      }
    }
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(POSTGRES, true, null, config(), listOf(binding))
    }
  }

  @Test
  fun `an injected credential coordinate is not an authorized binding`() {
    val injected = config().deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>()
    injected.set<com.fasterxml.jackson.databind.JsonNode>("password", json("""{"_secret":"account:$BINDING/postgres.login#password"}"""))
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(POSTGRES, false, null, injected, listOf(binding))
    }
  }
}
