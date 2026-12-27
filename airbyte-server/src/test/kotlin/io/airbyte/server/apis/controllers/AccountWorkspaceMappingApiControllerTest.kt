/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.server.apis.controllers

import io.airbyte.api.problems.throwable.generated.ResourceNotFoundProblem
import io.airbyte.api.problems.throwable.generated.StateConflictProblem
import io.airbyte.api.server.generated.models.AccountWorkspaceMapping
import io.airbyte.domain.models.credentials.AccountWorkspaceMappingConflictException
import io.airbyte.domain.services.credentials.AccountWorkspaceMappingService
import io.mockk.every
import io.mockk.mockk
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class AccountWorkspaceMappingApiControllerTest {
  private val service: AccountWorkspaceMappingService = mockk()
  private val controller = AccountWorkspaceMappingApiController(service)
  private val body = AccountWorkspaceMapping(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID())

  @Test
  fun `a link, a missing workspace and another link are told apart`() {
    every { service.set(any(), any()) } returns true andThen false andThenThrows AccountWorkspaceMappingConflictException()

    assertEquals(body, controller.setAccountWorkspaceMapping(body))
    assertThrows<ResourceNotFoundProblem> { controller.setAccountWorkspaceMapping(body) }
    assertThrows<StateConflictProblem> { controller.setAccountWorkspaceMapping(body) }
  }
}
