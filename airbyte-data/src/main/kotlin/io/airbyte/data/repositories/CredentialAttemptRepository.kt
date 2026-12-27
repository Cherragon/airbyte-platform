/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories

import io.airbyte.data.repositories.entities.CredentialAttempt
import io.micronaut.data.annotation.Query
import io.micronaut.data.jdbc.annotation.JdbcRepository
import io.micronaut.data.model.query.builder.sql.Dialect
import io.micronaut.data.repository.CrudRepository
import java.time.OffsetDateTime
import java.util.UUID

@JdbcRepository(dialect = Dialect.POSTGRES, dataSource = "config")
interface CredentialAttemptRepository : CrudRepository<CredentialAttempt, UUID> {
  fun findByWorkloadIdAndStatus(
    workloadId: String,
    status: String,
  ): List<CredentialAttempt>

  /** Pending terminal requests, including those recovered from missed workload callbacks. */
  @Query(
    """
    SELECT attempt.*
    FROM credential_attempt attempt
    WHERE attempt.status IN ('cancel_pending', 'settle_pending')
    ORDER BY attempt.updated_at, attempt.id
    LIMIT :limit
    """,
    nativeQuery = true,
  )
  fun findOpenForFinishedWorkloads(limit: Int): List<CredentialAttempt>

  /** Reconcile missed terminal callbacks with the actual disposition, in bounded batches. */
  @Query(
    """
    UPDATE credential_attempt attempt SET status = finished.intent, updated_at = NOW()
    FROM (
      SELECT candidate.id, CASE WHEN workload.status = 'cancelled' OR workload.id IS NULL THEN 'cancel_pending'
        ELSE 'settle_pending' END AS intent
      FROM credential_attempt candidate LEFT JOIN workload ON workload.id = candidate.workload_id
      WHERE candidate.status = 'open'
        AND (workload.id IS NULL OR workload.status IN ('success', 'failure', 'cancelled'))
      ORDER BY candidate.updated_at, candidate.id LIMIT :limit
    ) finished WHERE attempt.id = finished.id AND attempt.status = 'open'
    """,
    nativeQuery = true,
  )
  fun requestEndForFinishedWorkloads(limit: Int): Long

  /** Persist the requested terminal disposition before asking the remote authority. First intent wins. */
  @Query("UPDATE credential_attempt SET status = :status, updated_at = NOW() WHERE id = :id AND status = 'open'")
  fun requestEnd(
    id: UUID,
    status: String,
  ): Long

  /**
   * Records that the authority admitted an attempt. Returns 0 if the attempt may no longer be used: it is
   * being ended or has ended, its workspace was deleted, or the authority had recorded something else before.
   */
  @Query(
    """
    UPDATE credential_attempt attempt
    SET receipt_status = 'admitted', receipt_generation = :generation, receipt_expires_at = :expiresAt, updated_at = NOW()
    WHERE attempt.id = :id AND attempt.status = 'open' AND CAST(:expiresAt AS TIMESTAMPTZ) > NOW()
      AND (attempt.receipt_generation IS NULL OR attempt.receipt_generation = :generation)
      AND EXISTS (SELECT 1 FROM workspace WHERE workspace.id = attempt.workspace_id AND NOT workspace.tombstone)
    """,
    nativeQuery = true,
  )
  fun recordAdmission(
    id: UUID,
    generation: Long,
    expiresAt: OffsetDateTime,
  ): Long

  /** Records how the authority says an attempt ended. An attempt that has ended here never changes again. */
  @Query(
    """
    UPDATE credential_attempt
    SET status = :status, receipt_status = :status, receipt_generation = :generation, updated_at = NOW()
    WHERE id = :id AND status IN ('open', 'cancel_pending', 'settle_pending')
      AND (receipt_generation IS NULL OR receipt_generation <= :generation)
    """,
  )
  fun recordEnd(
    id: UUID,
    status: String,
    generation: Long,
  ): Long

  /** Moves a failed attempt behind the others, so one that keeps failing cannot block the queue. */
  @Query("UPDATE credential_attempt SET updated_at = NOW() WHERE id = :id AND status IN ('cancel_pending', 'settle_pending')")
  fun deferRetry(id: UUID): Long

  /**
   * The authority gives no access after the expiry, so nothing more needs to be sent. The delay leaves
   * time to hear that from the authority itself, and for clocks that disagree.
   */
  @Query(
    """
    UPDATE credential_attempt SET status = 'expired', updated_at = NOW()
    WHERE status IN ('open', 'cancel_pending', 'settle_pending') AND expires_at <= NOW() - INTERVAL '5 minutes'
    """,
  )
  fun expireOverdue(): Long
}
