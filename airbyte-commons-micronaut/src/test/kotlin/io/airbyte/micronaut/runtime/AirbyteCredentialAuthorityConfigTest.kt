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
        accountRpcUrl = "https://accounts.example.com",
        accountWorkloadToken = "test-airbyte-token",
        accountRpcCaFile = "/etc/account-rpc-ca.pem",
        dataUrl = "https://credentials.example.com",
        caFile = "/etc/ca.pem",
        profilesFile = "/etc/profiles.yaml",
      )
    assertEquals(expected, config)
    assertFalse("test-airbyte-token" in config.toString())
  }

  @Test
  fun testPlainHttpNeedsToBeAllowed() {
    val http = config.copy(dataUrl = "http://localhost", allowHttp = true)
    assertThrows(IllegalArgumentException::class.java) { http.copy(allowHttp = false) }
  }

  @Test
  fun testIncompleteSettingsAreRefused() {
    assertThrows(IllegalArgumentException::class.java) { config.copy(dataUrl = "") }
    config.copy(enabled = false, dataUrl = "")
  }
}
