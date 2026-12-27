/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.micronaut.runtime

import io.micronaut.context.env.Environment
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import jakarta.inject.Inject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

/** Most services have no settings for the authority, and must still start. */
@MicronautTest(environments = [Environment.TEST])
internal class AirbyteCredentialAuthorityConfigDefaultTest {
  @Inject
  private lateinit var config: AirbyteCredentialAuthorityConfig

  @Test
  fun testLoadingDefaults() {
    assertEquals(AirbyteCredentialAuthorityConfig(), config)
    assertFalse(config.enabled)
  }
}

@MicronautTest(propertySources = ["classpath:application-credential-authority.yml"])
internal class AirbyteCredentialAuthorityConfigOverridesTest {
  @Inject
  private lateinit var config: AirbyteCredentialAuthorityConfig

  @Test
  fun testLoadingValuesFromConfig() {
    val expected =
      AirbyteCredentialAuthorityConfig(
        enabled = true,
        controlUrl = "https://accounts.example.com",
        controlToken = "test-control-token",
        controlCaFile = "/etc/control-ca.pem",
        dataUrl = "https://credentials.example.com",
        caFile = "/etc/ca.pem",
        profilesFile = "/etc/profiles.yaml",
      )
    assertEquals(expected, config)
    assertFalse("test-control-token" in config.toString())
  }

  @Test
  fun testPlainHttpNeedsToBeAllowed() {
    val http = config.copy(dataUrl = "http://localhost", allowHttp = true)
    assertThrows(IllegalArgumentException::class.java) { http.copy(allowHttp = false) }
  }

  @Test
  fun testIncompleteSettingsAreRefused() {
    listOf<(AirbyteCredentialAuthorityConfig) -> AirbyteCredentialAuthorityConfig>(
      { it.copy(controlUrl = "") },
      { it.copy(controlToken = "") },
      { it.copy(dataUrl = "") },
    ).forEach { change -> assertThrows(IllegalArgumentException::class.java) { change(config) } }
    // None of it matters while the feature is off.
    config.copy(enabled = false, controlUrl = "", controlToken = "", dataUrl = "")
  }
}
