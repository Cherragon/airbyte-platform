/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories

import io.airbyte.data.repositories.entities.AccountWorkspaceMapping
import io.micronaut.data.annotation.Query
import io.micronaut.data.jdbc.annotation.JdbcRepository
import io.micronaut.data.model.query.builder.sql.Dialect
import io.micronaut.data.repository.CrudRepository
import java.util.UUID

@JdbcRepository(dialect = Dialect.POSTGRES, dataSource = "config")
interface AccountWorkspaceMappingRepository : CrudRepository<AccountWorkspaceMapping, UUID> {
  fun findByWorkspaceId(workspaceId: UUID): AccountWorkspaceMapping?

  /** Leaves out the link of a workspace that has been deleted. */
  @Query(
    """
    SELECT mapping.* FROM account_workspace_mapping mapping
    JOIN workspace ON workspace.id = mapping.workspace_id AND NOT workspace.tombstone
    WHERE mapping.workspace_id = :workspaceId
    """,
    nativeQuery = true,
  )
  fun findForExistingWorkspace(workspaceId: UUID): AccountWorkspaceMapping?

  /**
   * Links a workspace once and for all, because its saved sources and queued jobs rely on the link. Returns 0
   * when the workspace does not exist, or already has a link, which stays as it is.
   */
  @Query(
    """
    INSERT INTO account_workspace_mapping (workspace_id, account_tenant_id, account_workspace_id)
    SELECT id, :accountTenantId, :accountWorkspaceId FROM workspace WHERE id = :workspaceId AND NOT tombstone
    ON CONFLICT (workspace_id) DO NOTHING
    """,
  )
  fun insertIfAbsent(
    workspaceId: UUID,
    accountTenantId: UUID,
    accountWorkspaceId: UUID,
  ): Long
}
