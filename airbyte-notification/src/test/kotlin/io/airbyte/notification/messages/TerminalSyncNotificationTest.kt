/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.notification.messages

import com.fasterxml.jackson.databind.ObjectMapper
import io.airbyte.config.FailureReason
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class TerminalSyncNotificationTest {
  private val mapper = ObjectMapper()
  private val workspaceId = UUID.fromString("00000000-0000-0000-0000-000000000001")
  private val connectionId = UUID.fromString("00000000-0000-0000-0000-000000000002")
  private val sourceId = UUID.fromString("00000000-0000-0000-0000-000000000003")
  private val destinationId = UUID.fromString("00000000-0000-0000-0000-000000000004")
  private val started = Instant.parse("2026-01-01T12:00:00Z")
  private val finished = started.plusSeconds(60)
  private val summary =
    SyncSummary(
      workspace = WorkspaceInfo(workspaceId, "workspace", "https://airbyte.example/workspaces/$workspaceId"),
      connection = ConnectionInfo(connectionId, "connection", "https://airbyte.example/connections/$connectionId"),
      source = SourceInfo(sourceId, "source", "https://airbyte.example/sources/$sourceId"),
      destination =
        DestinationInfo(destinationId, "destination", "https://airbyte.example/destinations/$destinationId"),
      jobId = 42,
      isSuccess = true,
      startedAt = started,
      finishedAt = finished,
      bytesEmitted = 2048,
      bytesCommitted = 1024,
      recordsEmitted = 10,
      recordsCommitted = 9,
    )

  @Test
  fun `first sync has stable scoped identity and legacy data fields`() {
    val payload = TerminalSyncNotification.encode(summary, TerminalSyncStatus.SUCCEEDED, null)
    val root = mapper.readTree(payload)
    val data = root["data"]
    val fixture = requireNotNull(javaClass.getResource("/job-notification/terminal-sync-v1.json"))
    assertEquals(mapper.readTree(fixture), root)

    assertEquals(payload, TerminalSyncNotification.encode(summary, TerminalSyncStatus.SUCCEEDED, null))
    assertEquals(1, data["schemaVersion"].asInt())
    assertEquals("$workspaceId:$connectionId:42", data["eventId"].asText())
    assertEquals("sync", data["jobType"].asText())
    assertEquals("succeeded", data["jobStatus"].asText())
    assertEquals(42L, data["jobId"].asLong())
    assertEquals(started.toString(), data["jobCreatedAt"].asText())
    assertTrue(data["previousSync"].isNull)
    assertEquals(workspaceId.toString(), data["workspace"]["id"].asText())
    assertEquals(connectionId.toString(), data["connection"]["id"].asText())
    assertEquals(sourceId.toString(), data["source"]["id"].asText())
    assertEquals(destinationId.toString(), data["destination"]["id"].asText())
    assertEquals(summary.source.name, data["source"]["name"].asText())
    assertEquals(summary.destination.url, data["destination"]["url"].asText())
    assertEquals(started.toString(), data["startedAt"].asText())
    assertEquals(finished.toString(), data["finishedAt"].asText())
    assertEquals(2048L, data["bytesEmitted"].asLong())
    assertEquals(1024L, data["bytesCommitted"].asLong())
    assertEquals(10L, data["recordsEmitted"].asLong())
    assertEquals(9L, data["recordsCommitted"].asLong())
    assertEquals("2 kB", data["bytesEmittedFormatted"].asText())
    assertEquals("1 kB", data["bytesCommittedFormatted"].asText())
    assertEquals(60L, data["durationInSeconds"].asLong())
    assertEquals("1 min 0 sec", data["durationFormatted"].asText())
    assertTrue(data["success"].asBoolean())
    assertFalse(root.has("text"))
    assertFalse(root.has("blocks"))
  }

  @Test
  fun `failure and cancellation have explicit outcomes and no provider error text`() {
    val failure =
      summary.copy(
        isSuccess = false,
        errorMessage = "sensitive-provider-response",
        errorType = FailureReason.FailureType.CONFIG_ERROR,
        errorOrigin = FailureReason.FailureOrigin.SOURCE,
      )
    val previous = SyncJobOrder(41, started.minusSeconds(60))
    for (status in listOf(TerminalSyncStatus.FAILED, TerminalSyncStatus.CANCELLED)) {
      val payload = TerminalSyncNotification.encode(failure, status, previous)
      val data = mapper.readTree(payload)["data"]
      assertEquals(status.wireValue, data["jobStatus"].asText())
      assertFalse(data["success"].asBoolean())
      assertEquals(41L, data["previousSync"]["jobId"].asLong())
      assertEquals(previous.createdAt.toString(), data["previousSync"]["jobCreatedAt"].asText())
      assertEquals("config_error", data["errorType"].asText())
      assertEquals("source", data["errorOrigin"].asText())
      assertFalse(data.has("errorMessage"))
      assertFalse(payload.contains("sensitive-provider-response"))
    }
  }

  @Test
  fun `creation order uses epoch seconds and job id tie break`() {
    val previous = SyncJobOrder(41, started.plusNanos(900))
    val payload = TerminalSyncNotification.encode(summary, TerminalSyncStatus.SUCCEEDED, previous)
    val data = mapper.readTree(payload)["data"]
    assertEquals(started.toString(), data["previousSync"]["jobCreatedAt"].asText())

    val invalidOrders =
      listOf(SyncJobOrder(42, started.minusSeconds(1)), SyncJobOrder(43, started), SyncJobOrder(1, started.plusSeconds(1)))
    for (invalid in invalidOrders) {
      assertThrows(IllegalArgumentException::class.java) {
        TerminalSyncNotification.encode(summary, TerminalSyncStatus.SUCCEEDED, invalid)
      }
    }
  }

  @Test
  fun `requires scoped consistent terminal metadata`() {
    assertThrows(IllegalArgumentException::class.java) {
      TerminalSyncNotification.encode(summary, TerminalSyncStatus.FAILED, null)
    }
    assertThrows(IllegalArgumentException::class.java) {
      TerminalSyncNotification.encode(
        summary.copy(workspace = summary.workspace.copy(id = null)),
        TerminalSyncStatus.SUCCEEDED,
        null,
      )
    }
    assertThrows(IllegalArgumentException::class.java) {
      TerminalSyncNotification.encode(summary.copy(finishedAt = null), TerminalSyncStatus.SUCCEEDED, null)
    }
    assertThrows(IllegalArgumentException::class.java) {
      TerminalSyncNotification.encode(
        summary.copy(finishedAt = started.minusSeconds(1)),
        TerminalSyncStatus.SUCCEEDED,
        null,
      )
    }
  }

  @Test
  fun `rejects resource URLs carrying credentials or malformed URL text without echoing them`() {
    val unsafeUrls =
      listOf(
        "https://user:secret@airbyte.example/source",
        "https://airbyte.example/source?token=secret",
        "https://airbyte.example/#secret",
        "not a secret URL",
      )
    for (url in unsafeUrls) {
      val unsafe = summary.copy(source = summary.source.copy(url = url))
      val exception =
        assertThrows(IllegalArgumentException::class.java) {
          TerminalSyncNotification.encode(unsafe, TerminalSyncStatus.SUCCEEDED, null)
        }
      assertEquals("Invalid terminal sync resource URL", exception.message)
      assertFalse(exception.toString().contains("secret"))
    }
  }
}
