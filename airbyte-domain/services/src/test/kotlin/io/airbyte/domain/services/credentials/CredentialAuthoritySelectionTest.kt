/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.micronaut.context.ApplicationContext
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class CredentialAuthoritySelectionTest {
  @Test
  fun `without an adapter Airbyte starts and no account can be used`() {
    start().use { context ->
      val authority = context.getBean(CredentialAuthority::class.java)
      assertThrows<CredentialAuthorityUnavailableException> { authority.describe(ACCOUNT, BINDING) }
    }
  }

  @Test
  fun `an adapter works while the feature is off, to end the access given before`() {
    start("adapter" to "fixture", "control-url" to "https://authority", "control-token" to "token").use { context ->
      assertInstanceOf(HttpCredentialAuthority::class.java, context.getBean(CredentialAuthority::class.java))
    }
  }

  @Test
  fun `an adapter that is missing or not set up stops Airbyte from starting`() {
    assertThrows<RuntimeException> { start("adapter" to "another") }
    assertThrows<RuntimeException> { start("adapter" to "fixture", "control-url" to "https://authority") }
  }

  private fun start(vararg settings: Pair<String, String>): ApplicationContext =
    ApplicationContext
      .builder()
      .deduceEnvironment(false)
      .properties(settings.associate { (name, value) -> "airbyte.credential-authority.$name" to value })
      .start()
}
