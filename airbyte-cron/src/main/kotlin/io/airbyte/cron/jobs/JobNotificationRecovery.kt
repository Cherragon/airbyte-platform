/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.cron.jobs

import io.airbyte.commons.micronaut.EnvConstants
import io.airbyte.persistence.job.JobNotificationDispatcher
import io.micronaut.context.annotation.Requires
import io.micronaut.scheduling.annotation.Scheduled
import jakarta.inject.Singleton

@Singleton
@Requires(env = [EnvConstants.CONTROL_PLANE], property = "airbyte.job-notifications.enabled", value = "true")
class JobNotificationRecovery(
  private val dispatcher: JobNotificationDispatcher,
) {
  @Scheduled(fixedDelay = "30s", initialDelay = "30s")
  fun recover() = dispatcher.recover()
}
