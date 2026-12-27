/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.data.repositories.AccountWorkspaceMappingRepository
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.AccountWorkspaceMappingConflictException
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import jakarta.inject.Singleton

/** Knows which authority tenant and workspace each Airbyte workspace acts as. */
@Singleton
class AccountWorkspaceMappingService(
  private val repository: AccountWorkspaceMappingRepository,
  private val config: AirbyteCredentialAuthorityConfig,
) {
  /** Returns null for a workspace that is not linked, does not exist or has been deleted. */
  fun find(workspaceId: WorkspaceId): AccountWorkspace? =
    if (config.fixture) {
      repository.findForExistingWorkspace(workspaceId.value)?.let { AccountWorkspace(it.accountTenantId, it.accountWorkspaceId) }
    } else {
      null
    }

  /**
   * Links a workspace. Setting the same link again succeeds, and no other link can replace it.
   *
   * @return false if the Airbyte workspace does not exist
   * @throws AccountWorkspaceMappingConflictException if it has another link
   */
  fun set(
    workspaceId: WorkspaceId,
    account: AccountWorkspace,
  ): Boolean {
    if (!config.fixture) throw AccountWorkspaceMappingConflictException()
    if (repository.insertIfAbsent(workspaceId.value, account.tenantId, account.workspaceId) == 1L) return true
    // Waited for any other request that was linking the same workspace, so this reads the link that stays.
    val linked = find(workspaceId) ?: return false
    if (linked != account) throw AccountWorkspaceMappingConflictException()
    return true
  }
}
