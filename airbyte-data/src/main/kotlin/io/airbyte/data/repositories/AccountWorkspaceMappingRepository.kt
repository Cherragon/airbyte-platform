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

  /** Returns 0 when the workspace does not exist. */
  @Query(
    """
    INSERT INTO account_workspace_mapping (workspace_id, account_tenant_id, account_workspace_id)
    SELECT id, :accountTenantId, :accountWorkspaceId FROM workspace WHERE id = :workspaceId AND NOT tombstone
    ON CONFLICT (workspace_id) DO UPDATE
    SET account_tenant_id = EXCLUDED.account_tenant_id,
        account_workspace_id = EXCLUDED.account_workspace_id,
        updated_at = NOW()
    """,
  )
  fun upsert(
    workspaceId: UUID,
    accountTenantId: UUID,
    accountWorkspaceId: UUID,
  ): Long
}
