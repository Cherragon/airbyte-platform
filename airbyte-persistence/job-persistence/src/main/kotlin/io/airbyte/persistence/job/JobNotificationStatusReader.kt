/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.persistence.job

import io.airbyte.db.Database
import io.airbyte.db.ExceptionWrappingDatabase
import io.airbyte.db.instance.jobs.jooq.generated.Tables.JOB_NOTIFICATION_DELIVERY
import io.airbyte.domain.models.auth.WorkspaceAndOrganization
import java.time.Instant
import java.util.UUID

data class JobNotificationStatus(
  val state: String,
  val eventId: String,
  val deliveredVia: String?,
  val createdAt: Instant,
  val lastAttemptAt: Instant?,
  val deliveredAt: Instant?,
  val nextAttemptAt: Instant?,
  val lastErrorCode: String?,
  val attemptCount: Int,
  val webhook: Transport,
  val kafka: Transport,
) {
  data class Transport(
    val status: String,
    val attempts: Int,
    val lastAttemptAt: Instant?,
  )
}

/** Reads only safe delivery metadata for one job using its authorized saved owner. */
class JobNotificationStatusReader(
  jobDatabase: Database,
  private val target: JobNotificationTarget,
) {
  private val database = ExceptionWrappingDatabase(jobDatabase)

  val enabled: Boolean
    get() = target.enabled

  fun read(
    jobId: Long,
    connectionId: UUID,
    owner: WorkspaceAndOrganization,
  ): JobNotificationStatus? {
    if (!enabled || owner.workspaceId != target.workspaceId) return null
    val delivery = JOB_NOTIFICATION_DELIVERY
    return database.query { ctx ->
      ctx
        .select(
          delivery.STATE,
          delivery.EVENT_ID,
          delivery.DELIVERED_VIA,
          delivery.CREATED_AT,
          delivery.LAST_ATTEMPT_AT,
          delivery.DELIVERED_AT,
          delivery.NEXT_ATTEMPT_AT,
          delivery.LAST_ERROR_CODE,
          delivery.ATTEMPT_COUNT,
          delivery.WEBHOOK_STATUS,
          delivery.WEBHOOK_ATTEMPTS,
          delivery.WEBHOOK_LAST_ATTEMPT_AT,
          delivery.KAFKA_STATUS,
          delivery.KAFKA_ATTEMPTS,
          delivery.KAFKA_LAST_ATTEMPT_AT,
        ).from(delivery)
        .where(delivery.JOB_ID.eq(jobId))
        .and(delivery.TARGET_ID.eq(requireNotNull(target.targetId)))
        .and(delivery.CONNECTION_ID.eq(connectionId))
        .and(delivery.WORKSPACE_ID.eq(owner.workspaceId))
        .and(
          delivery.ORGANIZATION_ID.eq(owner.organizationId).or(
            delivery.ORGANIZATION_ID.isNull
              .and(delivery.STATE.eq("exhausted"))
              .and(delivery.PAYLOAD.isNull),
          ),
        ).fetchOne { row ->
          JobNotificationStatus(
            state = row.get(delivery.STATE),
            eventId = row.get(delivery.EVENT_ID),
            deliveredVia = row.get(delivery.DELIVERED_VIA),
            createdAt = row.get(delivery.CREATED_AT).toInstant(),
            lastAttemptAt = row.get(delivery.LAST_ATTEMPT_AT)?.toInstant(),
            deliveredAt = row.get(delivery.DELIVERED_AT)?.toInstant(),
            nextAttemptAt = row.get(delivery.NEXT_ATTEMPT_AT)?.toInstant(),
            lastErrorCode = row.get(delivery.LAST_ERROR_CODE),
            attemptCount = row.get(delivery.ATTEMPT_COUNT),
            webhook =
              JobNotificationStatus.Transport(
                row.get(delivery.WEBHOOK_STATUS),
                row.get(delivery.WEBHOOK_ATTEMPTS),
                row.get(delivery.WEBHOOK_LAST_ATTEMPT_AT)?.toInstant(),
              ),
            kafka =
              JobNotificationStatus.Transport(
                row.get(delivery.KAFKA_STATUS),
                row.get(delivery.KAFKA_ATTEMPTS),
                row.get(delivery.KAFKA_LAST_ATTEMPT_AT)?.toInstant(),
              ),
          )
        }
    }
  }
}
