/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.config

import java.util.UUID

/** Evidence recorded by the replication attempt, using source stream identities. */
data class SyncExecutionCoverage(
  val version: Int,
  val jobId: Long,
  val connectionId: UUID,
  val sourceId: UUID,
  val destinationId: UUID,
  val attemptNumber: Int,
  val streams: List<Stream>,
  val sourceConfigurationRevision: UUID? = null,
) {
  data class Stream(
    val namespace: String?,
    val name: String,
    val sourceSyncMode: String,
    val destinationSyncMode: String,
    val recordsCommitted: Long,
    val recordsRejected: Long,
  )

  companion object {
    const val KEY = "executionCoverage"
    const val VERSION = 1
  }
}
