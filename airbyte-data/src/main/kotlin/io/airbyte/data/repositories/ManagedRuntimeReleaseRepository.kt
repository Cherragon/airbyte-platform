/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories

import io.airbyte.data.repositories.entities.ManagedRuntimeRelease
import io.micronaut.data.annotation.Query
import io.micronaut.data.jdbc.annotation.JdbcRepository
import io.micronaut.data.model.query.builder.sql.Dialect
import io.micronaut.data.repository.CrudRepository

@JdbcRepository(dialect = Dialect.POSTGRES, dataSource = "config")
interface ManagedRuntimeReleaseRepository : CrudRepository<ManagedRuntimeRelease, String> {
  @Query(
    """
    INSERT INTO managed_runtime_release (release_id, major, version, repository, digest)
    VALUES (:releaseId, :major, :version, :repository, :digest)
    ON CONFLICT DO NOTHING
    """,
    nativeQuery = true,
  )
  fun register(
    releaseId: String,
    major: Int,
    version: String,
    repository: String,
    digest: String,
  ): Long

  @Query(
    "INSERT INTO managed_runtime_approval (approval_id, fingerprint) VALUES (:approvalId, :fingerprint) ON CONFLICT DO NOTHING",
    nativeQuery = true,
  )
  fun registerApproval(
    approvalId: String,
    fingerprint: String,
  ): Long

  @Query("SELECT fingerprint FROM managed_runtime_approval WHERE approval_id = :approvalId")
  fun approvalFingerprint(approvalId: String): String?
}
