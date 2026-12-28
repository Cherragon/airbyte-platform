/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.data.services.ManagedRuntimeInventory
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

class CredentialBindingServiceTest {
  private val service = CredentialBindingService(ENABLED, catalogue())
  private val binding = CredentialBindingRequest(BINDING, "postgres.login")
  private val context = CredentialSourceContext(ACCOUNT, UUID(9, 9), POSTGRES, mapOf("login" to BINDING), emptyMap())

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
  fun `only managed provisioning can stamp trusted source provenance`() {
    val input = config() as com.fasterxml.jackson.databind.node.ObjectNode
    val context = input.path(AccountCredentialReferences.ADMISSION_CONTEXT) as com.fasterxml.jackson.databind.node.ObjectNode
    context.put("trusted_provisioning", true)
    assertThrows<CredentialBindingRejectedException> {
      service.applyBindings(POSTGRES, false, null, input, listOf(binding))
    }

    val stored = service.applyBindings(POSTGRES, false, null, config(), listOf(binding))
    assertTrue(CredentialSourceContext.read(stored).trustedProvisioning)
  }

  @Test
  fun `public identity is pinned and secrets become references`() {
    val stored = service.applyBindings(POSTGRES, false, null, config(), listOf(binding))
    assertEquals(
      setOf("/username", "/password"),
      AccountCredentialReferences
        .find(stored)
        .keys
        .map { it.toString() }
        .toSet(),
    )
    assertEquals(
      "reader",
      CredentialSourceContext
        .read(stored)
        .expectedMaterial
        .getValue(binding.profileId)
        .getValue("username")
        .asText(),
    )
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
  fun `an approved object reference has a validation-only example without changing storage or readback`(
    @TempDir directory: Path,
  ) {
    val yaml =
      """
      - id: fixture.key
        sourceDefinitionId: $POSTGRES
        provider: fixture
        kind: api_key
        mode: MATERIAL
        secretFields:
          /key: value
        materialFieldTypes:
          /key: OBJECT
        materialValidationValues:
          /key:
            type: service_account
            project_id: fixture
      """.trimIndent()
    val file = Files.writeString(directory.resolve("profiles.yaml"), yaml)
    val profile = CredentialProfileCatalogue.parse(yaml).single()
    val revision = ManagedRuntimeInventory.digest(Jsons.jsonNode(profile))
    val inventory = Jsons.deserialize(ENABLED.runtimeInventory).deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>()
    val approval = inventory.path("connectors").get(0).deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>()
    approval.put("profileId", profile.id)
    approval.put("profileSha256", revision)
    inventory.putArray("connectors").add(approval)
    val config = ENABLED.copy(profilesFile = file.toString(), runtimeInventory = Jsons.serialize(inventory))
    val service = CredentialBindingService(config, catalogue(config))
    val incoming = Jsons.jsonNode(mapOf(AccountCredentialReferences.ADMISSION_CONTEXT to context.toNode()))
    val binding = CredentialBindingRequest(BINDING, profile.id)
    val stored = service.applyBindings(POSTGRES, false, null, incoming, listOf(binding))
    val masked = AccountCredentialReferences.mask(stored)
    val projected = service.configurationForValidation(POSTGRES, stored, masked)
    assertEquals(json("""{"key":{"type":"service_account","project_id":"fixture"}}"""), projected)
    assertEquals("**********", masked.path("key").textValue())
    assertEquals(
      setOf("/key"),
      AccountCredentialReferences
        .find(stored)
        .keys
        .map { it.toString() }
        .toSet(),
    )
    assertEquals(stored, service.applyBindings(POSTGRES, false, stored, stored, emptyList()))
    assertFalse(stored.toString().contains("service_account"))

    assertThrows<CredentialBindingRejectedException> {
      service.configurationForValidation(GMAIL, stored, masked)
    }
    val shifted =
      AccountCredentialReferences.replace(
        stored,
        mapOf(
          com.fasterxml.jackson.core.JsonPointer
            .compile("/other") to stored.path("key"),
        ),
      )
    assertThrows<CredentialBindingRejectedException> {
      service.configurationForValidation(POSTGRES, shifted, AccountCredentialReferences.mask(shifted))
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
