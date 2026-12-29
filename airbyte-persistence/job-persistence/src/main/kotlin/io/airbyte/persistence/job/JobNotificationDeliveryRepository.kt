/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.persistence.job

import io.airbyte.commons.json.Jsons
import io.airbyte.config.Job
import io.airbyte.config.JobConfig
import io.airbyte.config.JobStatus
import io.airbyte.config.SyncStats
import io.airbyte.db.Database
import io.airbyte.db.ExceptionWrappingDatabase
import io.airbyte.db.instance.jobs.jooq.generated.Tables.JOBS
import io.airbyte.db.instance.jobs.jooq.generated.enums.JobConfigType
import io.airbyte.db.instance.jobs.jooq.generated.tables.records.JobNotificationDeliveryRecord
import io.airbyte.notification.messages.SyncJobOrder
import io.airbyte.notification.messages.SyncSummary
import io.airbyte.notification.messages.TerminalSyncNotification
import io.airbyte.notification.messages.TerminalSyncStatus
import io.github.oshai.kotlinlogging.KotlinLogging
import org.jooq.Condition
import org.jooq.DSLContext
import org.jooq.impl.DSL
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID
import io.airbyte.db.instance.jobs.jooq.generated.Tables.JOB_NOTIFICATION_DELIVERY as DELIVERY
import io.airbyte.db.instance.jobs.jooq.generated.enums.JobStatus as DbJobStatus

internal class JobNotificationDeliveryRepository(
  private val target: JobNotificationTarget,
) {
  /** Runs in the native jobs transaction, with the winning terminal row locked. */
  fun insert(
    ctx: DSLContext,
    job: Job,
    stats: SyncStats?,
    terminalAt: OffsetDateTime,
  ): Boolean {
    val sync = job.config.sync ?: return false
    val workspaceId = sync.workspaceId ?: return false
    if (job.configType != JobConfig.ConfigType.SYNC || workspaceId != target.workspaceId) return false

    val connectionId = UUID.fromString(job.scope)
    val status = TerminalSyncStatus.valueOf(job.status.name)
    val snapshot =
      sync.additionalProperties[JOB_NOTIFICATION_SNAPSHOT]
        ?.let {
          runCatching { Jsons.convertValue(it, JobNotificationSnapshot::class.java) }.getOrNull()
        }?.takeIf { it.workspace.id == workspaceId && it.connection.id == connectionId }

    val previous = previousSync(ctx, job)
    val firstProven =
      snapshot?.connectionCreatedAt?.let {
        it > terminalAt.minusMonths(NATIVE_JOB_RETENTION_MONTHS).toEpochSecond() && it <= job.createdAtInSecond
      } == true
    val failure =
      job
        .getLastAttempt()
        .orElse(null)
        ?.failureSummary
        ?.failures
        ?.firstOrNull()
    val payload =
      if (snapshot != null && (previous != null || firstProven)) {
        val summary =
          SyncSummary(
            snapshot.workspace,
            snapshot.connection,
            snapshot.source,
            snapshot.destination,
            job.id,
            job.status == JobStatus.SUCCEEDED,
            Instant.ofEpochSecond(job.createdAtInSecond),
            Instant.ofEpochSecond(terminalAt.toEpochSecond()),
            stats?.bytesEmitted ?: 0,
            stats?.bytesCommitted ?: 0,
            stats?.recordsEmitted ?: 0,
            stats?.recordsCommitted ?: 0,
            stats?.recordsFilteredOut ?: 0,
            stats?.bytesFilteredOut ?: 0,
            errorType = failure?.failureType,
            errorOrigin = failure?.failureOrigin,
          )
        runCatching { TerminalSyncNotification.encode(summary, status, previous) }.getOrNull()
      } else {
        null
      }
    val error =
      when {
        snapshot == null -> "invalid_snapshot"
        previous == null && !firstProven -> "predecessor_unknown"
        payload == null -> "invalid_payload"
        else -> null
      }
    val delivery = DELIVERY
    ctx
      .insertInto(delivery)
      .set(delivery.JOB_ID, job.id)
      .set(delivery.TARGET_ID, requireNotNull(target.targetId))
      .set(delivery.TARGET_FINGERPRINT, requireNotNull(target.fingerprint))
      .set(delivery.EVENT_ID, "$workspaceId:$connectionId:${job.id}")
      .set(delivery.ORGANIZATION_ID, snapshot?.organizationId)
      .set(delivery.WORKSPACE_ID, workspaceId)
      .set(delivery.CONNECTION_ID, connectionId)
      .set(delivery.JOB_STATUS, DbJobStatus.valueOf(status.wireValue))
      .set(delivery.PAYLOAD, payload)
      .set(delivery.CREATED_AT, terminalAt)
      .set(delivery.NEXT_ATTEMPT_AT, terminalAt.takeIf { error == null })
      .set(delivery.STATE, if (error == null) "pending" else "exhausted")
      .set(delivery.NEXT_TRANSPORT, "webhook")
      .set(delivery.LAST_ERROR_CODE, error)
      .execute()
    if (error != null) {
      log.warn { "Job notification exhausted for job ${job.id} ($error)" }
    }
    return error == null
  }

  private val log = KotlinLogging.logger {}

  private fun previousSync(
    ctx: DSLContext,
    job: Job,
  ): SyncJobOrder? {
    val created = Instant.ofEpochSecond(job.createdAtInSecond).atOffset(ZoneOffset.UTC)
    val seconds = DSL.field("date_trunc('second', {0})", JOBS.CREATED_AT.dataType, JOBS.CREATED_AT)
    return ctx
      .select(JOBS.ID, JOBS.CREATED_AT)
      .from(JOBS)
      .where(JOBS.SCOPE.eq(job.scope))
      .and(JOBS.CONFIG_TYPE.eq(JobConfigType.sync))
      .and(JOBS.CREATED_AT.lt(created.plusSeconds(1)))
      .and(JOBS.CREATED_AT.lt(created).or(JOBS.ID.lt(job.id)))
      .orderBy(seconds.desc(), JOBS.ID.desc())
      .limit(1)
      .fetchOne { SyncJobOrder(it.value1(), it.value2().toInstant()) }
  }
}

internal const val NATIVE_JOB_RETENTION_MONTHS = 6L

internal class JobNotificationDispatchRepository(
  jobDatabase: Database,
  private val target: JobNotificationTarget,
) {
  private val database = ExceptionWrappingDatabase(jobDatabase)
  private val log = KotlinLogging.logger {}

  fun dueJobs(): List<Long> =
    database.query { ctx ->
      ctx
        .select(DELIVERY.JOB_ID)
        .from(DELIVERY)
        .where(scope().and(due(now())))
        .orderBy(DSL.coalesce(DELIVERY.NEXT_ATTEMPT_AT, DELIVERY.LEASE_UNTIL), DELIVERY.JOB_ID)
        .limit(RECOVERY_BATCH)
        .fetch(DELIVERY.JOB_ID)
    }

  fun claim(jobId: Long): JobNotificationDeliveryRecord? =
    database.transaction { ctx ->
      val now = now()
      val row =
        ctx
          .selectFrom(DELIVERY)
          .where(scope().and(DELIVERY.JOB_ID.eq(jobId)).and(due(now)))
          .forUpdate()
          .skipLocked()
          .fetchOne() ?: return@transaction null
      val error =
        when {
          row.targetFingerprint != target.fingerprint -> "target_changed"
          row.attemptCount >= MAX_CYCLES -> "attempt_limit"
          else -> null
        }
      if (error != null) {
        ctx
          .update(DELIVERY)
          .set(DELIVERY.STATE, "exhausted")
          .setNull(DELIVERY.LEASE_TOKEN)
          .setNull(DELIVERY.LEASE_UNTIL)
          .setNull(DELIVERY.NEXT_ATTEMPT_AT)
          .set(DELIVERY.LAST_ERROR_CODE, error)
          .where(scope().and(DELIVERY.JOB_ID.eq(jobId)))
          .execute()
        log.warn { "Job notification exhausted for job $jobId ($error)" }
        return@transaction null
      }
      ctx
        .update(DELIVERY)
        .set(DELIVERY.STATE, "delivering")
        .set(DELIVERY.ATTEMPT_COUNT, row.attemptCount + 1)
        .set(DELIVERY.LEASE_TOKEN, UUID.randomUUID())
        .set(DELIVERY.LEASE_UNTIL, now.plusSeconds(60))
        .setNull(DELIVERY.NEXT_ATTEMPT_AT)
        .where(scope().and(DELIVERY.JOB_ID.eq(jobId)))
        .returning()
        .fetchOne()
    }

  fun discard(claim: JobNotificationDeliveryRecord) {
    database.query { ctx ->
      ctx.deleteFrom(DELIVERY).where(owned(claim, now())).execute()
    }
  }

  fun begin(
    claim: JobNotificationDeliveryRecord,
    transport: String,
  ): Boolean =
    database.query { ctx ->
      val now = now()
      val (status, attempts, lastAttempt) =
        if (transport == WEBHOOK) {
          Triple(DELIVERY.WEBHOOK_STATUS, DELIVERY.WEBHOOK_ATTEMPTS, DELIVERY.WEBHOOK_LAST_ATTEMPT_AT)
        } else {
          Triple(DELIVERY.KAFKA_STATUS, DELIVERY.KAFKA_ATTEMPTS, DELIVERY.KAFKA_LAST_ATTEMPT_AT)
        }
      ctx
        .update(DELIVERY)
        .set(status, "unknown")
        .set(attempts, attempts.plus(1))
        .set(lastAttempt, now)
        .set(DELIVERY.LAST_ATTEMPT_AT, now)
        .where(owned(claim, now).and(DELIVERY.NEXT_TRANSPORT.eq(transport)))
        .execute() == 1
    }

  fun settle(
    claim: JobNotificationDeliveryRecord,
    transport: String,
    error: String?,
    unknown: Boolean,
    fallback: Boolean,
  ): Boolean =
    database.query { ctx ->
      val now = now()
      val status = if (transport == WEBHOOK) DELIVERY.WEBHOOK_STATUS else DELIVERY.KAFKA_STATUS
      val attemptStatus =
        if (error == null) {
          "acknowledged"
        } else if (unknown) {
          "unknown"
        } else {
          "failed"
        }
      val query = ctx.update(DELIVERY).set(status, attemptStatus).set(DELIVERY.LAST_ERROR_CODE, error?.let { "${transport}_$it" })
      if (fallback) {
        query.set(DELIVERY.NEXT_TRANSPORT, KAFKA)
      } else {
        query.setNull(DELIVERY.LEASE_TOKEN).setNull(DELIVERY.LEASE_UNTIL)
        when {
          error == null ->
            query
              .set(DELIVERY.STATE, "delivered")
              .set(DELIVERY.DELIVERED_AT, now)
              .set(DELIVERY.DELIVERED_VIA, transport)
          claim.attemptCount >= MAX_CYCLES -> query.set(DELIVERY.STATE, "exhausted")
          else ->
            query
              .set(DELIVERY.STATE, "pending")
              .set(DELIVERY.NEXT_TRANSPORT, WEBHOOK)
              .set(DELIVERY.NEXT_ATTEMPT_AT, now.plusSeconds(RETRY_SECONDS[claim.attemptCount - 1]))
        }
      }
      val settled = query.where(owned(claim, now).and(DELIVERY.NEXT_TRANSPORT.eq(transport))).execute() == 1
      if (settled && error != null && !fallback && claim.attemptCount >= MAX_CYCLES) {
        log.warn { "Job notification exhausted for job ${claim.jobId} (${transport}_$error)" }
      }
      settled
    }

  private fun scope(): Condition = DELIVERY.TARGET_ID.eq(target.targetId).and(DELIVERY.WORKSPACE_ID.eq(target.workspaceId))

  private fun owned(
    claim: JobNotificationDeliveryRecord,
    now: OffsetDateTime,
  ): Condition =
    scope()
      .and(DELIVERY.JOB_ID.eq(claim.jobId))
      .and(DELIVERY.LEASE_TOKEN.eq(claim.leaseToken))
      .and(DELIVERY.LEASE_UNTIL.gt(now))
      .and(DELIVERY.STATE.eq("delivering"))

  private fun due(now: OffsetDateTime): Condition =
    DELIVERY.STATE
      .eq("pending")
      .and(DELIVERY.NEXT_ATTEMPT_AT.le(now))
      .or(DELIVERY.STATE.eq("delivering").and(DELIVERY.LEASE_UNTIL.le(now)))

  private fun now(): OffsetDateTime = OffsetDateTime.now(ZoneOffset.UTC)

  private companion object {
    const val WEBHOOK = "webhook"
    const val KAFKA = "kafka"
    const val MAX_CYCLES = 5
    const val RECOVERY_BATCH = 100
    val RETRY_SECONDS = listOf(30L, 120L, 600L, 1800L)
  }
}
