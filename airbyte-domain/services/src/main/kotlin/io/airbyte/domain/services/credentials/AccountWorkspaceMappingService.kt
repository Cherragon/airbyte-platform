/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.data.repositories.AccountWorkspaceMappingRepository
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.AccountWorkspace
import jakarta.inject.Singleton

/** Knows which authority tenant and workspace each Airbyte workspace acts as. */
@Singleton
class AccountWorkspaceMappingService(
  private val repository: AccountWorkspaceMappingRepository,
) {
  fun find(workspaceId: WorkspaceId): AccountWorkspace? =
    repository.findByWorkspaceId(workspaceId.value)?.let { AccountWorkspace(it.accountTenantId, it.accountWorkspaceId) }

  /** Returns false if the Airbyte workspace does not exist. */
  fun set(
    workspaceId: WorkspaceId,
    account: AccountWorkspace,
  ): Boolean = repository.upsert(workspaceId.value, account.tenantId, account.workspaceId) == 1L
}
