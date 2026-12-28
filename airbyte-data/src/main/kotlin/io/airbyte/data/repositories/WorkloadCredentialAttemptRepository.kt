/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories

import io.micronaut.data.annotation.Id
import io.micronaut.data.annotation.MappedEntity
import io.micronaut.data.annotation.Query
import io.micronaut.data.jdbc.annotation.JdbcRepository
import io.micronaut.data.model.query.builder.sql.Dialect
import io.micronaut.data.repository.GenericRepository
import java.util.UUID

@MappedEntity("workload")
data class WorkloadCredentialAttemptRecord(
  @field:Id val id: String,
  val organizationId: UUID?,
  val credentialAttempts: String,
  val credentialAttemptsAborted: Boolean,
  val status: String,
)

@JdbcRepository(dialect = Dialect.POSTGRES, dataSource = "config")
interface WorkloadCredentialAttemptRepository : GenericRepository<WorkloadCredentialAttemptRecord, String> {
  @Query(
    """
    SELECT EXISTS (
      SELECT 1 FROM workload
      WHERE starts_with(id, :connectionPrefix)
        AND type = 'sync' AND status IN ('pending', 'claimed', 'launched', 'running')
    )
    """,
  )
  fun hasUnfinishedSync(connectionPrefix: String): Boolean

  // A single native row write serializes reservation with success, failure and cancellation.
  @Query(
    """
    UPDATE workload
    SET credential_attempts = COALESCE(credential_attempts, :intent),
        credential_settlement_after = COALESCE(credential_settlement_after, now())
    WHERE id = :workloadId AND organization_id IS NOT DISTINCT FROM CAST(:organizationId AS uuid)
      AND status IN ('claimed', 'launched', 'running') AND NOT credential_attempts_aborted
    RETURNING id, organization_id, credential_attempts, credential_attempts_aborted, CAST(status AS text) AS status
    """,
  )
  fun reserve(
    workloadId: String,
    organizationId: UUID?,
    intent: String,
  ): WorkloadCredentialAttemptRecord?

  @Query(
    """
    SELECT EXISTS (
      SELECT 1 FROM workload
      WHERE id = :workloadId AND organization_id IS NOT DISTINCT FROM CAST(:organizationId AS uuid)
        AND credential_settlement_after IS NOT NULL AND NOT credential_attempts_aborted
        AND status IN ('claimed', 'launched', 'running')
    )
    """,
  )
  fun isOpen(
    workloadId: String,
    organizationId: UUID?,
  ): Boolean

  @Query(
    """
    UPDATE workload
    SET credential_attempts_aborted = true
    WHERE id = :workloadId AND organization_id IS NOT DISTINCT FROM CAST(:organizationId AS uuid)
      AND credential_settlement_after IS NOT NULL AND status IN ('claimed', 'launched', 'running')
    """,
  )
  fun abort(
    workloadId: String,
    organizationId: UUID?,
  ): Long

  @Query(
    """
    SELECT id, organization_id, credential_attempts, credential_attempts_aborted, CAST(status AS text) AS status
    FROM workload
    WHERE id = :workloadId AND organization_id IS NOT DISTINCT FROM CAST(:organizationId AS uuid)
      AND credential_settlement_after IS NOT NULL
      AND (credential_attempts_aborted OR status IN ('success', 'failure', 'cancelled'))
    """,
  )
  fun pending(
    workloadId: String,
    organizationId: UUID?,
  ): WorkloadCredentialAttemptRecord?

  // The native monitor processes all installations' workloads. Claim bounded batches across replicas.
  @Query(
    """
    UPDATE workload SET credential_settlement_after = now() + interval '1 minute'
    WHERE id IN (
      SELECT id FROM workload
      WHERE credential_settlement_after <= now()
        AND (credential_attempts_aborted OR status IN ('success', 'failure', 'cancelled'))
      ORDER BY credential_settlement_after, id
      LIMIT :batchSize
    ) AND credential_settlement_after <= now()
    RETURNING id, organization_id, credential_attempts, credential_attempts_aborted, CAST(status AS text) AS status
    """,
  )
  fun claimPending(batchSize: Int): List<WorkloadCredentialAttemptRecord>

  @Query(
    """
    UPDATE workload SET credential_settlement_after = NULL
    WHERE id = :workloadId AND organization_id IS NOT DISTINCT FROM CAST(:organizationId AS uuid)
      AND credential_settlement_after IS NOT NULL
      AND (credential_attempts_aborted OR status IN ('success', 'failure', 'cancelled'))
    """,
  )
  fun complete(
    workloadId: String,
    organizationId: UUID?,
  ): Long
}
