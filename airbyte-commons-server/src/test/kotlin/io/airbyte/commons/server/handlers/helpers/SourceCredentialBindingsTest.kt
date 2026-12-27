/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.commons.server.handlers.helpers

import io.airbyte.api.problems.throwable.generated.ServiceUnavailableProblem
import io.airbyte.api.problems.throwable.generated.UnprocessableEntityProblem
import io.airbyte.api.server.generated.models.SourceCredentialBinding
import io.airbyte.commons.json.Jsons
import io.airbyte.config.StandardSourceDefinition
import io.airbyte.data.services.SourceService
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import io.airbyte.domain.services.credentials.CredentialBindingService
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class SourceCredentialBindingsTest {
  private val service: CredentialBindingService = mockk()
  private val sources: SourceService =
    mockk { every { getStandardSourceDefinition(any()) } returns StandardSourceDefinition().withCustom(true) }
  private val bindings = SourceCredentialBindings(service, sources)
  private val binding = SourceCredentialBinding(bindingId = UUID.randomUUID(), resourceId = UUID.randomUUID(), profile = "postgres.login")
  private val config = Jsons.emptyObject()

  @Test
  fun `passes on what was asked and whether the connector is custom`() {
    every { service.applyBindings(any(), any(), any(), any(), any(), any()) } returns config

    apply(listOf(binding))
    verify {
      service.applyBindings(
        any(),
        any(),
        true,
        null,
        config,
        listOf(CredentialBindingRequest(binding.bindingId, binding.resourceId, "postgres.login")),
      )
    }

    apply(null)
    verify { service.applyBindings(any(), any(), false, null, config, emptyList()) }
  }

  @Test
  fun `a refusal and an outage are different API errors`() {
    every { service.applyBindings(any(), any(), any(), any(), any(), any()) } throws CredentialBindingRejectedException("no")
    assertThrows<UnprocessableEntityProblem> { apply(listOf(binding)) }

    every { service.applyBindings(any(), any(), any(), any(), any(), any()) } throws CredentialAuthorityUnavailableException("down")
    assertThrows<ServiceUnavailableProblem> { apply(listOf(binding)) }
  }

  @Test
  fun `describes each connected account once`() {
    val reference = "account:${binding.bindingId}/${binding.resourceId}/postgres.login"
    val saved =
      Jsons.jsonNode(mapOf("username" to mapOf("_secret" to "$reference#username"), "password" to mapOf("_secret" to "$reference#password")))

    assertEquals(listOf(binding), bindings.describe(saved))
    assertEquals(emptyList<SourceCredentialBinding>(), bindings.describe(config))
  }

  private fun apply(requested: List<SourceCredentialBinding>?) = bindings.apply(UUID.randomUUID(), UUID.randomUUID(), null, config, requested)
}
