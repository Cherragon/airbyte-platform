/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.cron.jobs

import io.airbyte.domain.services.credentials.CredentialAttemptService
import io.airbyte.metrics.MetricAttribute
import io.airbyte.metrics.MetricClient
import io.airbyte.metrics.OssMetricsRegistry
import io.airbyte.metrics.lib.MetricTags
import io.github.oshai.kotlinlogging.KotlinLogging
import io.micronaut.context.annotation.Requires
import io.micronaut.scheduling.annotation.Scheduled
import io.opentelemetry.instrumentation.annotations.WithSpan
import jakarta.inject.Singleton

private val log = KotlinLogging.logger {}

/** Ends access to connected accounts that a finished job still holds, for example after a lost request. */
@Singleton
@Requires(property = "airbyte.credential-authority.enabled", value = "true")
open class CredentialAttemptCleanup(
  private val credentialAttemptService: CredentialAttemptService,
  private val metricClient: MetricClient,
) {
  @WithSpan
  @Scheduled(fixedRate = "1m")
  open fun endLeftOverAttempts() {
    metricClient.count(
      metric = OssMetricsRegistry.CRON_JOB_RUN_BY_CRON_TYPE,
      attributes = arrayOf(MetricAttribute(MetricTags.CRON_TYPE, "credential_attempt_cleanup")),
    )
    try {
      credentialAttemptService.endLeftOver()
    } catch (e: Exception) {
      log.error(e) { "Failed to end left-over credential attempts" }
    }
  }
}
