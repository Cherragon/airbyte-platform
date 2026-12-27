/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.data.repositories.AccountWorkspaceMappingRepository
import io.airbyte.data.repositories.entities.AccountWorkspaceMapping
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.AccountWorkspaceMappingConflictException
import io.mockk.every
import io.mockk.mockk
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class AccountWorkspaceMappingServiceTest {
  private val repository: AccountWorkspaceMappingRepository = mockk()
  private val service = AccountWorkspaceMappingService(repository, ENABLED)
  private val workspaceId = WorkspaceId(WORKSPACE)

  @Test
  fun `links a workspace once, and accepts the same link again`() {
    every { repository.insertIfAbsent(WORKSPACE, ACCOUNT.tenantId, ACCOUNT.workspaceId) } returnsMany listOf(1, 0)
    every { repository.findForExistingWorkspace(WORKSPACE) } returns AccountWorkspaceMapping(WORKSPACE, ACCOUNT.tenantId, ACCOUNT.workspaceId)

    assertTrue(service.set(workspaceId, ACCOUNT))
    assertTrue(service.set(workspaceId, ACCOUNT))
    assertEquals(ACCOUNT, service.find(workspaceId))
  }

  @Test
  fun `never replaces a link`() {
    every { repository.insertIfAbsent(any(), any(), any()) } returns 0
    every { repository.findForExistingWorkspace(WORKSPACE) } returns AccountWorkspaceMapping(WORKSPACE, ACCOUNT.tenantId, ACCOUNT.workspaceId)

    listOf(ACCOUNT.copy(tenantId = UUID.randomUUID()), ACCOUNT.copy(workspaceId = UUID.randomUUID())).forEach {
      assertThrows<AccountWorkspaceMappingConflictException> { service.set(workspaceId, it) }
    }
  }

  @Test
  fun `a workspace that does not exist or was deleted has no link and gets none`() {
    every { repository.insertIfAbsent(any(), any(), any()) } returns 0
    every { repository.findForExistingWorkspace(WORKSPACE) } returns null

    assertFalse(service.set(workspaceId, ACCOUNT))
    assertNull(service.find(workspaceId))
  }
}
