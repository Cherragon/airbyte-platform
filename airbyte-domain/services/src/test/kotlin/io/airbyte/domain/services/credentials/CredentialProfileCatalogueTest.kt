/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.commons.json.Jsons
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class CredentialProfileCatalogueTest {
  private val catalogue = CredentialProfileCatalogue(ENABLED)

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
  fun `only a source that renews tokens runs on the shared image`() {
    assertEquals(RUNTIME_IMAGE, catalogue.runtimeImageFor(using("gmail.oauth")))
    listOf(using("postgres.login"), using("no.longer.exists"), Jsons.emptyObject(), null).forEach {
      assertNull(catalogue.runtimeImageFor(it))
    }
    assertNull(CredentialProfileCatalogue(ENABLED.copy(runtimeImage = "")).runtimeImageFor(using("gmail.oauth")))
  }

  @Test
  fun `the shared image must be pinned and say its version`() {
    listOf("example/runtime:7.53.0", "example/runtime@sha256:${"a".repeat(64)}", "example/runtime:latest@sha256:${"a".repeat(64)}").forEach {
      assertThrows<IllegalArgumentException>(it) { ENABLED.copy(runtimeImage = it) }
    }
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

  private fun using(profileId: String) = json("""{"field": {"_secret": "account:$BINDING/$profileId#value"}}""")
}
