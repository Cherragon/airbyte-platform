/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.commons.json.Jsons
import io.airbyte.config.ActorDefinitionVersion
import io.airbyte.config.SourceConnection
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class CredentialProfileCatalogueTest {
  private val catalogue = catalogue(ENABLED)

  private val valid =
    """
    - id: example.key
      sourceDefinitionId: $POSTGRES
      provider: example
      kind: api_key
      mode: MATERIAL
      secretFields:
        /api_key: value
    """.trimIndent()

  @Test
  fun `the bundled profiles load`() {
    assertEquals(CredentialDeliveryMode.MATERIAL, catalogue.find("postgres.login")?.mode)
    assertEquals(CredentialDeliveryMode.RENEWABLE_TOKEN, catalogue.find("gmail.oauth")?.mode)
  }

  @Test
  fun `nothing loads while the feature is off`() {
    assertNull(CredentialProfileCatalogue(AirbyteCredentialAuthorityConfig()).find("postgres.login"))
  }

  @Test
  fun `only exact registered profiles are approved`() {
    assertEquals(true, catalogue.supportsProfile(GMAIL, "gmail.oauth"))
    assertEquals(false, catalogue.supportsProfile(POSTGRES, "gmail.oauth"))
    assertEquals(false, catalogue(ENABLED.copy(runtimeInventory = "")).supportsProfile(GMAIL, "gmail.oauth"))
  }

  @Test
  fun `queued managed jobs reject changed connector release runtime or binding`() {
    val source =
      SourceConnection()
        .withSourceId(UUID.randomUUID())
        .withWorkspaceId(UUID.randomUUID())
        .withSourceDefinitionId(catalogue.find("gmail.oauth")!!.sourceDefinitionId)
        .withConfiguration(using("gmail.oauth"))
    val version = credentialVersion(GMAIL)
    val image = "airbyte/source-gmail:1"
    val selection = catalogue.jobSelection(source, version, image)
    assertEquals(RUNTIME_IMAGE, catalogue.verifyJobSelection(selection, source, version, image)?.path("runtimeImage")?.textValue())
    assertThrows<CredentialBindingRejectedException> { catalogue.verifyJobSelection(null, source, version, image) }
    assertThrows<CredentialBindingRejectedException> { catalogue.verifyJobSelection(selection, source, version, "airbyte/source-gmail:2") }
    assertThrows<CredentialBindingRejectedException> {
      catalogue.verifyJobSelection(selection, source, ActorDefinitionVersion().withVersionId(UUID.randomUUID()), image)
    }
    val anotherRuntime = catalogue(ENABLED.copy(runtimeInventory = ENABLED.runtimeInventory.replace("7.53.0", "7.54.0")))
    assertThrows<CredentialBindingRejectedException> { anotherRuntime.verifyJobSelection(selection, source, version, image) }
    source.configuration = Jsons.emptyObject()
    assertThrows<CredentialBindingRejectedException> { catalogue.verifyJobSelection(selection, source, version, image) }
    assertNull(catalogue.verifyJobSelection(null, source, version, image))
  }

  @Test
  fun `material jobs need no shared runtime`() {
    val source =
      SourceConnection()
        .withSourceId(UUID.randomUUID())
        .withWorkspaceId(UUID.randomUUID())
        .withSourceDefinitionId(catalogue.find("postgres.login")!!.sourceDefinitionId)
        .withConfiguration(using("postgres.login"))
    val version = credentialVersion(POSTGRES)
    val image = "airbyte/source-postgres:3"
    val withoutRuntime = catalogue
    val selection = withoutRuntime.jobSelection(source, version, image)
    assertEquals(2, selection?.path("version")?.asInt())
    assertNull(withoutRuntime.verifyJobSelection(selection, source, version, image)?.path("runtimeImage")?.textValue())
  }

  @Test
  fun `the shared image must be pinned and say its version`() {
    listOf("example/runtime:7.53.0", "example/runtime@sha256:${"a".repeat(64)}", "example/runtime:latest@sha256:${"a".repeat(64)}").forEach {
      assertThrows<IllegalArgumentException>(it) { ENABLED.copy(runtimeImage = it) }
    }
  }

  @Test
  fun `inventory rejects invalid and ambiguous executable approvals`() {
    val parse = io.airbyte.data.services.ManagedRuntimeInventory.Companion::parse
    assertEquals(1, parse(ENABLED.runtimeInventory).releases.size)
    listOf(
      ENABLED.runtimeInventory.replace("7.53.0", "8.53.0"),
      ENABLED.runtimeInventory.replace("registry.example/runtime", "example/runtime"),
      ENABLED.runtimeInventory.replace("OAuthAuthenticator", "CustomAuthenticator"),
      ENABLED.runtimeInventory.replace("airbyte/source-gmail:1", "airbyte/source-gmail:latest"),
      """{"releases":[],"releases":[]}""",
    ).forEach { invalid -> assertThrows<Exception> { parse(invalid) } }
  }

  @Test
  fun `mistakes in a catalogue are refused`() {
    assertEquals(1, CredentialProfileCatalogue.parse(valid).size)
    listOf(
      "$valid\n$valid",
      valid.replace("/api_key", "api_key"),
      "$valid\n  image: example/image:1",
      "$valid\n  unknown: true",
      valid.replace("example.key", "Example Key"),
      valid.replace("/api_key: value", "{}"),
    ).forEach { assertThrows<Exception>(it) { CredentialProfileCatalogue.parse(it) } }
  }

  private fun using(profileId: String) = if (profileId == "gmail.oauth") {
    json("""{"credentials":{"auth_type":"Client","client_id":{"_secret":"account:$BINDING/$profileId#value"},"client_secret":{"_secret":"account:$BINDING/$profileId#value"},"client_refresh_token":{"_secret":"account:$BINDING/$profileId#value"}}}""")
  } else {
    json("""{"username":{"_secret":"account:$BINDING/$profileId#username"},"password":{"_secret":"account:$BINDING/$profileId#password"}}""")
  }
}
