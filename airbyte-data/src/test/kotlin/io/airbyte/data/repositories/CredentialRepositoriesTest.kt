/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories

import io.airbyte.data.repositories.entities.CredentialAttempt
import io.airbyte.data.repositories.entities.ManagedRuntimeRelease
import io.airbyte.data.services.DeclarativeManifestImageVersionService
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.OffsetDateTime
import java.util.UUID

internal class CredentialRepositoriesTest : AbstractConfigRepositoryTest() {
  private val mappings = context.getBean(AccountWorkspaceMappingRepository::class.java)
  private val attempts = context.getBean(CredentialAttemptRepository::class.java)

  @AfterEach
  fun cleanUp() {
    jooqDslContext.execute(
      "TRUNCATE credential_attempt, account_workspace_mapping, managed_runtime_release, managed_runtime_approval, workload, workspace CASCADE",
    )
  }

  @Test
  fun `managed releases and approval IDs are immutable and idempotent`() {
    val service = context.getBean(DeclarativeManifestImageVersionService::class.java)
    val release = ManagedRuntimeRelease("cdk-753", 7, "7.53.0", "registry.example/runtime", "sha256:${"a".repeat(64)}")
    assertEquals(release, service.registerManagedRuntimeRelease(release))
    assertEquals(release, service.registerManagedRuntimeRelease(release))
    assertThrows<IllegalStateException> { service.registerManagedRuntimeRelease(release.copy(digest = "sha256:${"b".repeat(64)}")) }
    service.registerManagedApproval("approved-1", "c".repeat(64))
    service.registerManagedApproval("approved-1", "c".repeat(64))
    assertThrows<IllegalStateException> { service.registerManagedApproval("approved-1", "d".repeat(64)) }
  }

  @Test
  fun `linking a workspace twice keeps the last link`() {
    val workspaceId = insertWorkspace()
    val tenantId = UUID.randomUUID()

    assertEquals(1, mappings.upsert(workspaceId, UUID.randomUUID(), UUID.randomUUID()))
    assertEquals(1, mappings.upsert(workspaceId, tenantId, UUID.randomUUID()))

    assertEquals(tenantId, mappings.findByWorkspaceId(workspaceId)?.accountTenantId)
  }

  @Test
  fun `a workspace that does not exist cannot be linked`() {
    val workspaceId = UUID.randomUUID()

    assertEquals(0, mappings.upsert(workspaceId, UUID.randomUUID(), UUID.randomUUID()))
    assertNull(mappings.findByWorkspaceId(workspaceId))
  }

  @Test
  fun `finds attempts whose job has finished or is gone, longest waiting first`() {
    insertWorkload("running", "running")
    insertWorkload("done", "success")
    val done = save("done")
    val gone = save("gone")
    save("running")
    save("done", expiresAt = OffsetDateTime.now().minusMinutes(1))
    save("done", status = "settled")

    assertEquals(2L, attempts.requestEndForFinishedWorkloads(10))
    assertEquals(setOf(done, gone), attempts.findOpenForFinishedWorkloads(10).map { it.id }.toSet())

    attempts.deferRetry(done)
    assertEquals(listOf(gone), attempts.findOpenForFinishedWorkloads(1).map { it.id })
  }

  @Test
  fun `missed cancellation stays cancellation and cleanup is bounded`() {
    insertWorkload("canceled", "cancelled")
    insertWorkload("succeeded", "success")
    val canceled = save("canceled")
    val succeeded = save("succeeded")
    assertEquals(1L, attempts.requestEndForFinishedWorkloads(1))
    assertEquals("cancel_pending", attempts.findById(canceled).get().status)
    assertEquals("open", attempts.findById(succeeded).get().status)
    assertEquals(1L, attempts.requestEndForFinishedWorkloads(1))
    assertEquals("settle_pending", attempts.findById(succeeded).get().status)
  }

  @Test
  fun `pending cleanup is recoverable while the workload is still running`() {
    insertWorkload("running", "running")
    val id = save("running")
    assertEquals(1, attempts.requestEnd(id, "cancel_pending"))
    assertEquals(listOf(id), attempts.findOpenForFinishedWorkloads(10).map { it.id })
    assertEquals(0, attempts.requestEnd(id, "settle_pending"))
  }

  @Test
  fun `only an open attempt can be ended`() {
    val id = save("done")

    assertEquals(1, attempts.requestEnd(id, "settle_pending"))
    assertEquals(0, attempts.requestEnd(id, "cancel_pending"))
    assertEquals(1, attempts.end(id, "settled", "settle_pending"))
    assertEquals(0, attempts.end(id, "canceled", "cancel_pending"))
    assertEquals("settled", attempts.findById(id).get().status)
    assertEquals(emptyList<CredentialAttempt>(), attempts.findByWorkloadIdAndStatus("done", "open"))
  }

  @Test
  fun `overdue attempts expire`() {
    val overdue = save("a", expiresAt = OffsetDateTime.now().minusMinutes(1))
    val current = save("a")

    assertEquals(1, attempts.expireOverdue())
    assertEquals("expired", attempts.findById(overdue).get().status)
    assertEquals("open", attempts.findById(current).get().status)
  }

  private fun save(
    workloadId: String,
    status: String = "open",
    expiresAt: OffsetDateTime = OffsetDateTime.now().plusHours(1),
  ): UUID =
    attempts
      .save(
        CredentialAttempt(
          id = UUID.randomUUID(),
          workloadId = workloadId,
          workspaceId = UUID.randomUUID(),
          accountTenantId = UUID.randomUUID(),
          accountWorkspaceId = UUID.randomUUID(),
          bindingId = UUID.randomUUID(),
          profileId = "postgres.login",
          operation = "read",
          status = status,
          expiresAt = expiresAt,
        ),
      ).id

  private fun insertWorkload(
    id: String,
    status: String,
  ) = jooqDslContext.execute(
    "INSERT INTO workload (id, status, input_payload, log_path, type) VALUES (?, ?::workload_status, '', '', 'sync'::workload_type)",
    id,
    status,
  )

  private fun insertWorkspace(): UUID {
    val id = UUID.randomUUID()
    jooqDslContext.execute(
      """
      INSERT INTO workspace (id, name, slug, initial_setup_complete, tombstone, organization_id, dataplane_group_id)
      SELECT ?, 'w', ?, true, false, o.id, d.id
      FROM organization o CROSS JOIN dataplane_group d LIMIT 1
      """.trimIndent(),
      id,
      id.toString(),
    )
    return id
  }
}
