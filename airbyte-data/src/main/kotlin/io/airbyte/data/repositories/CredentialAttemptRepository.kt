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

  /** Attempts still open although their job has ended or its record is gone. */
  @Query(
    """
    SELECT attempt.*
    FROM credential_attempt attempt
    LEFT JOIN workload ON workload.id = attempt.workload_id
    WHERE attempt.expires_at > NOW()
      AND (attempt.status IN ('cancel_pending', 'settle_pending')
        OR (attempt.status = 'open' AND (workload.id IS NULL OR workload.status IN ('success', 'failure', 'cancelled'))))
    ORDER BY attempt.updated_at
    LIMIT :limit
    """,
    nativeQuery = true,
  )
  fun findOpenForFinishedWorkloads(limit: Int): List<CredentialAttempt>

  /** Persist the requested terminal disposition before asking the remote authority. First intent wins. */
  @Query("UPDATE credential_attempt SET status = :status, updated_at = NOW() WHERE id = :id AND status = 'open'")
  fun requestEnd(
    id: UUID,
    status: String,
  ): Long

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
  @Query("UPDATE credential_attempt SET status = 'expired', updated_at = NOW() WHERE status IN ('open', 'cancel_pending', 'settle_pending') AND expires_at <= NOW()")
  fun expireOverdue(): Long
}
