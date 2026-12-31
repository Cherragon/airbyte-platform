/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.persistence.job

import io.airbyte.config.StandardSync
import io.airbyte.data.ConfigNotFoundException
import io.airbyte.data.services.ConnectionService
import io.airbyte.db.Database
import io.airbyte.domain.models.auth.AuthorizationResourceNotFoundException
import io.airbyte.domain.models.auth.WorkspaceAndOrganization
import io.airbyte.domain.services.auth.AuthorizationDataService
import io.airbyte.metrics.MetricAttribute
import io.airbyte.metrics.MetricClient
import io.airbyte.metrics.OssMetricsRegistry
import io.airbyte.notification.TerminalSyncKafka
import io.airbyte.notification.TerminalSyncWebhook
import io.github.oshai.kotlinlogging.KotlinLogging
import jakarta.inject.Named
import jakarta.inject.Singleton
import java.util.UUID
import java.util.concurrent.Executor
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.Semaphore

@Singleton
class JobNotificationDispatcher(
  @Named("jobsDatabase") jobDatabase: Database,
  private val target: JobNotificationTarget,
  private val webhook: TerminalSyncWebhook,
  private val kafka: TerminalSyncKafka,
  private val connections: ConnectionService,
  private val authorization: AuthorizationDataService,
  private val metrics: MetricClient,
) {
  private val repository = JobNotificationDispatchRepository(jobDatabase, target)
  private val log = KotlinLogging.logger {}

  fun wake(
    executor: Executor,
    jobId: Long,
  ) {
    if (!wakeSlots.tryAcquire()) return
    try {
      executor.execute {
        try {
          dispatch(jobId)
        } catch (_: Exception) {
          log.warn { "Could not advance job notification for job $jobId" }
        } finally {
          wakeSlots.release()
        }
      }
    } catch (_: RejectedExecutionException) {
      wakeSlots.release()
    }
  }

  fun recover() {
    if (!target.enabled) return
    val jobs = repository.dueJobs()
    val deadline = System.nanoTime() + 25_000_000_000L
    for (jobId in jobs) {
      if (System.nanoTime() >= deadline) break
      try {
        dispatch(jobId)
      } catch (_: Exception) {
        log.warn { "Could not recover job notification for job $jobId" }
      }
    }
  }

  private fun dispatch(jobId: Long) {
    val claim = repository.claim(jobId) ?: return
    if (!isActiveScope(claim.connectionId, claim.workspaceId, requireNotNull(claim.organizationId))) {
      repository.discard(claim)
      return
    }
    val payload = requireNotNull(claim.payload)
    var transport = claim.nextTransport
    if (transport == WEBHOOK) {
      if (!repository.begin(claim, WEBHOOK)) return
      val result = webhook.deliver(requireNotNull(target.endpoint), target.authorization, payload)
      if (result == TerminalSyncWebhook.Result.ACKNOWLEDGED) {
        repository.settle(claim, WEBHOOK, null, false, false)
        recordOutcome(WEBHOOK, result.name.lowercase())
        return
      }
      val fallback = target.kafka != null
      val unknown = result.name.endsWith("_UNKNOWN")
      val advanced = repository.settle(claim, WEBHOOK, result.name.lowercase(), unknown, fallback)
      recordOutcome(WEBHOOK, result.name.lowercase())
      if (!advanced || !fallback) return
      transport = KAFKA
    }

    if (transport == KAFKA && repository.begin(claim, KAFKA)) {
      val result = kafka.deliver(requireNotNull(target.kafka), claim.connectionId, payload)
      repository.settle(
        claim,
        KAFKA,
        result.name.lowercase().takeUnless { result == TerminalSyncKafka.Result.ACKNOWLEDGED },
        result.name.endsWith("_UNKNOWN"),
        false,
      )
      recordOutcome(KAFKA, result.name.lowercase())
    }
  }

  private fun isActiveScope(
    connectionId: UUID,
    workspaceId: UUID,
    organizationId: UUID,
  ): Boolean =
    try {
      val connection = connections.getStandardSync(connectionId)
      val scope = WorkspaceAndOrganization(workspaceId, organizationId)
      connection.status != StandardSync.Status.DEPRECATED &&
        authorization.savedConnectionOwners(connectionId).let { (source, destination) -> source == scope && destination == scope }
    } catch (_: ConfigNotFoundException) {
      false
    } catch (_: AuthorizationResourceNotFoundException) {
      false
    }

  private fun recordOutcome(
    transport: String,
    result: String,
  ) {
    try {
      metrics.count(
        OssMetricsRegistry.NOTIFICATIONS_SENT,
        1,
        MetricAttribute("notification_trigger", "terminal_sync"),
        MetricAttribute("notification_client", transport),
        MetricAttribute("status", result),
      )
    } catch (_: Exception) {
      log.warn { "Could not record terminal job notification metric" }
    }
  }

  private companion object {
    const val WEBHOOK = "webhook"
    const val KAFKA = "kafka"
    val wakeSlots = Semaphore(16)
  }
}
