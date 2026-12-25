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
    assertEquals(Duration.ofHours(73), config.maxAttemptDuration)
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
        dataUrl = "https://credentials.example.com",
        caFile = "/etc/ca.pem",
        profilesFile = "/etc/profiles.yaml",
        maxAttemptDuration = Duration.ofHours(2),
      )
    assertEquals(expected, config)
    assertFalse("test-control-token" in config.toString())
  }

  @Test
  fun testPlainHttpNeedsToBeAllowed() {
    val http = config.copy(controlUrl = "http://localhost", allowHttp = true)
    assertThrows(IllegalArgumentException::class.java) { http.copy(allowHttp = false) }
  }
}
