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
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors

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
  fun `a workspace keeps its first link`() {
    val workspaceId = insertWorkspace()
    val tenantId = UUID.randomUUID()

    assertEquals(1, mappings.insertIfAbsent(workspaceId, tenantId, UUID.randomUUID()))
    assertEquals(0, mappings.insertIfAbsent(workspaceId, UUID.randomUUID(), UUID.randomUUID()))

    assertEquals(tenantId, mappings.findForExistingWorkspace(workspaceId)?.accountTenantId)
  }

  @Test
  fun `only one of many requests at once links a workspace`() {
    val workspaceId = insertWorkspace()
    val tenantIds = List(8) { UUID.randomUUID() }

    val inserted =
      Executors.newFixedThreadPool(tenantIds.size).use { pool ->
        pool.invokeAll(tenantIds.map { Callable { mappings.insertIfAbsent(workspaceId, it, it) } }).map { it.get() }
      }

    val winner = tenantIds[inserted.indexOf(1L)]
    assertEquals(1L, inserted.sum())
    assertEquals(winner, mappings.findForExistingWorkspace(workspaceId)?.accountTenantId)
  }

  @Test
  fun `a workspace that does not exist or was deleted has no link and gets none`() {
    val missing = UUID.randomUUID()
    val linked = insertWorkspace()
    val unlinked = insertWorkspace()
    mappings.insertIfAbsent(linked, UUID.randomUUID(), UUID.randomUUID())
    deleteWorkspace(linked)
    deleteWorkspace(unlinked)

    listOf(missing, linked, unlinked).forEach {
      assertEquals(0, mappings.insertIfAbsent(it, UUID.randomUUID(), UUID.randomUUID()))
      assertNull(mappings.findForExistingWorkspace(it))
    }
  }

  @Test
  fun `finds attempts whose job has finished or is gone, longest waiting first`() {
    insertWorkload("running", "running")
    insertWorkload("done", "success")
    val done = save("done")
    val gone = save("gone")
    save("running")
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
  fun `an admission is recorded only while the attempt may be used`() {
    val expiresAt = OffsetDateTime.now().plusHours(1)
    val id = save("job")

    assertEquals(1, attempts.recordAdmission(id, 3, expiresAt))
    assertEquals(1, attempts.recordAdmission(id, 3, expiresAt))
    assertEquals(0, attempts.recordAdmission(id, 4, expiresAt))
    val row = attempts.findById(id).get()
    assertEquals(listOf("open", "admitted", 3L), listOf(row.status, row.receiptStatus, row.receiptGeneration))
    assertEquals(expiresAt.toInstant().truncatedTo(ChronoUnit.MILLIS), row.receiptExpiresAt!!.toInstant().truncatedTo(ChronoUnit.MILLIS))

    attempts.requestEnd(id, "cancel_pending")
    val late = save("job", expiresAt = OffsetDateTime.now().minusMinutes(1))
    val deleted = insertWorkspace()
    val orphan = save("job", workspaceId = deleted)
    deleteWorkspace(deleted)
    assertEquals(0, attempts.recordAdmission(id, 3, expiresAt))
    assertEquals(0, attempts.recordAdmission(late, 3, OffsetDateTime.now().minusMinutes(1)))
    assertEquals(0, attempts.recordAdmission(orphan, 3, expiresAt))
  }

  @Test
  fun `an attempt ends once, with the status and generation from the authority`() {
    val id = save("done")
    attempts.recordAdmission(id, 3, OffsetDateTime.now().plusHours(1))

    assertEquals(1, attempts.requestEnd(id, "settle_pending"))
    assertEquals(0, attempts.requestEnd(id, "cancel_pending"))
    assertEquals(0, attempts.recordEnd(id, "settled", 2))
    assertEquals(1, attempts.recordEnd(id, "expired", 4))
    assertEquals(0, attempts.recordEnd(id, "canceled", 5))
    val row = attempts.findById(id).get()
    assertEquals(listOf("expired", "expired", 4L), listOf(row.status, row.receiptStatus, row.receiptGeneration))
    assertEquals(emptyList<CredentialAttempt>(), attempts.findByWorkloadIdAndStatus("done", "open"))
  }

  @Test
  fun `attempts are kept when their workspace is removed`() {
    val workspaceId = insertWorkspace()
    val id = save("job", workspaceId = workspaceId)
    attempts.requestEnd(id, "cancel_pending")

    jooqDslContext.execute("DELETE FROM workspace WHERE id = ?", workspaceId)

    assertEquals(listOf(id), attempts.findOpenForFinishedWorkloads(10).map { it.id })
  }

  @Test
  fun `overdue attempts expire, after some time to hear from the authority`() {
    val overdue = save("a", expiresAt = OffsetDateTime.now().minusMinutes(6))
    val recent = save("a", expiresAt = OffsetDateTime.now().minusMinutes(1))
    val current = save("a")

    assertEquals(1, attempts.expireOverdue())
    assertEquals("expired", attempts.findById(overdue).get().status)
    assertEquals("open", attempts.findById(recent).get().status)
    assertEquals("open", attempts.findById(current).get().status)
  }

  private fun save(
    workloadId: String,
    status: String = "open",
    expiresAt: OffsetDateTime = OffsetDateTime.now().plusHours(1),
    workspaceId: UUID = insertWorkspace(),
  ): UUID =
    attempts
      .save(
        CredentialAttempt(
          id = UUID.randomUUID(),
          workloadId = workloadId,
          workspaceId = workspaceId,
          accountTenantId = UUID.randomUUID(),
          accountWorkspaceId = UUID.randomUUID(),
          bindingId = UUID.randomUUID(),
          profileId = "postgres.login",
          operation = "read",
          status = status,
          expiresAt = expiresAt,
          operationId = UUID.randomUUID(),
          resourceId = UUID.randomUUID(),
          installationId = UUID.randomUUID(),
          deploymentEpoch = UUID.randomUUID(),
          authorityVersion = "version",
          authenticationDigest = "a".repeat(64),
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

  private fun deleteWorkspace(id: UUID) = jooqDslContext.execute("UPDATE workspace SET tombstone = true WHERE id = ?", id)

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
