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
import java.time.Duration

/** Most services have no settings for the authority, and must still start. */
@MicronautTest(environments = [Environment.TEST])
internal class AirbyteCredentialAuthorityConfigDefaultTest {
  @Inject
  private lateinit var config: AirbyteCredentialAuthorityConfig

  @Test
  fun testLoadingDefaults() {
    assertEquals(AirbyteCredentialAuthorityConfig(), config)
    assertFalse(config.enabled)
    assertEquals(Duration.ofHours(72).plusMinutes(30), config.maxAttemptDuration)
    assertEquals(Duration.ofDays(3), config.maxSyncDuration)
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
        adapter = "example",
        controlUrl = "https://accounts.example.com",
        controlToken = "test-control-token",
        controlCaFile = "/etc/control-ca.pem",
        installationId = "11111111-1111-4111-8111-111111111111",
        deploymentEpoch = "22222222-2222-4222-8222-222222222222",
        dataUrl = "https://credentials.example.com",
        caFile = "/etc/ca.pem",
        profilesFile = "/etc/profiles.yaml",
        maxAttemptDuration = Duration.ofHours(25),
        maxSyncDuration = Duration.ofDays(1),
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
      { it.copy(adapter = "") },
      { it.copy(installationId = "") },
      { it.copy(deploymentEpoch = "not a UUID") },
      { it.copy(deploymentEpoch = "00000000-0000-0000-0000-000000000000") },
      { it.copy(maxSyncDuration = Duration.ZERO) },
      // A sync could outlive its access.
      { it.copy(maxAttemptDuration = Duration.ofHours(24).plusMinutes(29)) },
    ).forEach { change -> assertThrows(IllegalArgumentException::class.java) { change(config) } }
    // None of it matters while the feature is off.
    config.copy(enabled = false, adapter = "", installationId = "", deploymentEpoch = "", maxSyncDuration = Duration.ZERO)
  }
}
