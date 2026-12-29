/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.notification.messages

import com.fasterxml.jackson.databind.node.JsonNodeFactory
import com.fasterxml.jackson.databind.node.ObjectNode
import java.net.URI
import java.time.Instant
import java.util.UUID

/**
 * The final native job outcome, not the outcome of an individual attempt or of notification delivery.
 */
enum class TerminalSyncStatus(
  val wireValue: String,
) {
  SUCCEEDED("succeeded"),
  FAILED("failed"),
  CANCELLED("cancelled"),
}

/**
 * Native SYNC job ordering uses creation time at the existing epoch-second precision, then job ID.
 */
data class SyncJobOrder(
  val jobId: Long,
  val createdAt: Instant,
)

/**
 * Versioned machine notification, separate from the human Slack/email notification.
 *
 * The caller must obtain the summary and previous job from the authoritative native job and
 * connection records. A null previousSync is allowed only for a proven initial sync or an
 * explicitly established migration anchor. An unknown predecessor must not be passed as null.
 *
 * Encode once at terminal persistence and reuse the persisted payload for both transports.
 * Only the explicitly selected fields below are serialized, never provider free text, the
 * connector config, destination data, or the notification target/authentication configuration.
 */
object TerminalSyncNotification {
  private val factory = JsonNodeFactory.instance

  fun encode(
    summary: SyncSummary,
    status: TerminalSyncStatus,
    previousSync: SyncJobOrder?,
  ): String {
    val workspaceId = requireNotNull(summary.workspace.id) { "Terminal sync requires a workspace ID" }
    val startedAt = requireNotNull(summary.startedAt) { "Terminal sync requires a creation time" }
    val finishedAt = requireNotNull(summary.finishedAt) { "Terminal sync requires a completion time" }
    val createdAt = Instant.ofEpochSecond(startedAt.epochSecond)

    require(summary.jobId > 0) { "Invalid terminal sync job ID" }
    require(!finishedAt.isBefore(startedAt)) { "Invalid terminal sync time range" }
    require(summary.isSuccess == (status == TerminalSyncStatus.SUCCEEDED)) { "Inconsistent terminal sync status" }

    if (previousSync != null) {
      require(previousSync.jobId > 0 && previousSync.jobId != summary.jobId) { "Invalid predecessor job ID" }
      require(
        previousSync.createdAt.epochSecond < createdAt.epochSecond ||
          (previousSync.createdAt.epochSecond == createdAt.epochSecond && previousSync.jobId < summary.jobId),
      ) { "Predecessor must precede the terminal sync" }
    }

    val root = factory.objectNode()
    val data = root.putObject("data")
    data.put("schemaVersion", 1)
    data.put("eventId", "$workspaceId:${summary.connection.id}:${summary.jobId}")
    data.put("jobType", "sync")
    data.put("jobStatus", status.wireValue)
    data.put("jobId", summary.jobId)
    data.put("jobCreatedAt", createdAt.toString())
    if (previousSync == null) {
      data.putNull("previousSync")
    } else {
      data
        .putObject("previousSync")
        .put("jobId", previousSync.jobId)
        .put("jobCreatedAt", Instant.ofEpochSecond(previousSync.createdAt.epochSecond).toString())
    }

    data.set<ObjectNode>(
      "workspace",
      resource(workspaceId, requireNotNull(summary.workspace.name), requireNotNull(summary.workspace.url)),
    )
    data.set<ObjectNode>("connection", resource(summary.connection.id, summary.connection.name, summary.connection.url))
    data.set<ObjectNode>("source", resource(summary.source.id, summary.source.name, summary.source.url))
    data.set<ObjectNode>(
      "destination",
      resource(summary.destination.id, summary.destination.name, summary.destination.url),
    )
    data.put("success", summary.isSuccess)
    data.put("startedAt", startedAt.toString())
    data.put("finishedAt", finishedAt.toString())
    data.put("bytesEmitted", summary.bytesEmitted)
    data.put("bytesCommitted", summary.bytesCommitted)
    data.put("recordsEmitted", summary.recordsEmitted)
    data.put("recordsCommitted", summary.recordsCommitted)
    data.put("recordsFilteredOut", summary.recordsFilteredOut)
    data.put("bytesFilteredOut", summary.bytesFilteredOut)
    data.put("bytesEmittedFormatted", summary.getBytesEmittedFormatted())
    data.put("bytesCommittedFormatted", summary.getBytesCommittedFormatted())
    data.put("durationInSeconds", requireNotNull(summary.getDurationInSeconds()))
    data.put("durationFormatted", requireNotNull(summary.getDurationFormatted()))
    data.put("errorType", summary.errorType?.value())
    data.put("errorOrigin", summary.errorOrigin?.value())
    return root.toString()
  }

  private fun resource(
    id: UUID,
    name: String,
    url: String,
  ): ObjectNode {
    // These are generated WebUrlHelper links, not provider URLs or webhook targets.
    // Refuse URLs that could carry inline credentials rather than serializing them.
    val uri = runCatching { URI(url) }.getOrNull()
    require(
      uri != null &&
        (uri.scheme.equals("http", ignoreCase = true) || uri.scheme.equals("https", ignoreCase = true)) &&
        uri.host != null &&
        uri.rawUserInfo == null &&
        uri.rawQuery == null &&
        uri.rawFragment == null,
    ) { "Invalid terminal sync resource URL" }

    return factory
      .objectNode()
      .put("id", id.toString())
      .put("name", name)
      .put("url", url)
  }
}
