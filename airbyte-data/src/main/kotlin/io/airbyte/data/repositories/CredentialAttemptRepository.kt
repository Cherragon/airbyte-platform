/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories

import io.airbyte.data.repositories.entities.CredentialAttempt
import io.micronaut.data.annotation.Query
import io.micronaut.data.jdbc.annotation.JdbcRepository
import io.micronaut.data.model.query.builder.sql.Dialect
import io.micronaut.data.repository.CrudRepository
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
    WHERE attempt.expires_at > NOW()
      AND attempt.status IN ('cancel_pending', 'settle_pending')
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
      WHERE candidate.status = 'open' AND candidate.expires_at > NOW()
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

  @Query("SELECT EXISTS(SELECT 1 FROM credential_attempt WHERE id = :id AND status = 'open' AND expires_at > NOW())")
  fun isOpen(id: UUID): Boolean

  /** Complete only the corresponding recorded intent, preserving the first disposition. */
  @Query("UPDATE credential_attempt SET status = :status, updated_at = NOW() WHERE id = :id AND status = :pendingStatus")
  fun end(
    id: UUID,
    status: String,
    pendingStatus: String,
  ): Long

  /** Moves a failed attempt behind the others, so one that keeps failing cannot block the queue. */
  @Query("UPDATE credential_attempt SET updated_at = NOW() WHERE id = :id AND status IN ('cancel_pending', 'settle_pending')")
  fun deferRetry(id: UUID): Long

  /** The authority refuses an attempt after its expiry, so nothing needs to be sent for these. */
  @Query(
    "UPDATE credential_attempt SET status = 'expired', updated_at = NOW() WHERE status IN ('open', 'cancel_pending', 'settle_pending') AND expires_at <= NOW()",
  )
  fun expireOverdue(): Long
}
