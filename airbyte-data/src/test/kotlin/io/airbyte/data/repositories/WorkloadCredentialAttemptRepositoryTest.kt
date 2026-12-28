/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories

import io.airbyte.db.instance.configs.jooq.generated.Tables.WORKLOAD
import io.airbyte.db.instance.configs.jooq.generated.enums.WorkloadStatus
import io.airbyte.db.instance.configs.jooq.generated.enums.WorkloadType
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.UUID

class WorkloadCredentialAttemptRepositoryTest : AbstractConfigRepositoryTest() {
  private val attempts = context.getBean(WorkloadCredentialAttemptRepository::class.java)
  private val organization = UUID.randomUUID()

  @AfterEach
  fun cleanUp() {
    jooqDslContext.deleteFrom(WORKLOAD).where(WORKLOAD.ORGANIZATION_ID.eq(organization)).execute()
  }

  @Test
  fun `only the first live native reservation survives and only in its own organization`() {
    val id = workload(WorkloadStatus.claimed)
    assertNull(attempts.reserve(id, UUID.randomUUID(), "foreign"))
    assertEquals("first", attempts.reserve(id, organization, "first")?.credentialAttempts)
    assertEquals("first", attempts.reserve(id, organization, "second")?.credentialAttempts)
    assertTrue(attempts.isOpen(id, organization))
    assertFalse(attempts.isOpen(id, null))
    assertTrue(attempts.claimPending(4).isEmpty())
  }

  @Test
  fun `a terminal workload is recoverable after a lost settlement and a native retry has fresh correlation`() {
    val id = workload(WorkloadStatus.launched)
    attempts.reserve(id, organization, "original")
    jooqDslContext
      .update(WORKLOAD)
      .set(WORKLOAD.STATUS, WorkloadStatus.cancelled)
      .where(WORKLOAD.ID.eq(id))
      .execute()

    assertFalse(attempts.isOpen(id, organization))
    assertNull(attempts.reserve(id, organization, "late"))
    val pending = attempts.claimPending(4).single()
    assertEquals(id, pending.id)
    assertEquals("cancelled", pending.status)
    assertEquals("original", pending.credentialAttempts)
    assertTrue(attempts.claimPending(4).isEmpty())
    assertEquals(pending, context.getBean(WorkloadCredentialAttemptRepository::class.java).pending(id, organization))

    val retry = workload(WorkloadStatus.claimed)
    assertEquals("fresh", attempts.reserve(retry, organization, "fresh")?.credentialAttempts)
    attempts.complete(id, organization)
    assertNull(attempts.pending(id, organization))
    assertNull(attempts.reserve(id, organization, "late again"))
  }

  @Test
  fun `a partial open is fenced and remains closed after settlement`() {
    val id = workload(WorkloadStatus.running)
    attempts.reserve(id, organization, "all groups")
    attempts.abort(id, organization)
    assertTrue(checkNotNull(attempts.claimPending(4).singleOrNull()).credentialAttemptsAborted)
    attempts.complete(id, organization)
    assertNull(attempts.reserve(id, organization, "duplicate"))
  }

  private fun workload(status: WorkloadStatus): String {
    val id = UUID.randomUUID().toString()
    jooqDslContext
      .insertInto(WORKLOAD)
      .set(WORKLOAD.ID, id)
      .set(WORKLOAD.STATUS, status)
      .set(WORKLOAD.TYPE, WorkloadType.sync)
      .set(WORKLOAD.INPUT_PAYLOAD, "{}")
      .set(WORKLOAD.LOG_PATH, "")
      .set(WORKLOAD.ORGANIZATION_ID, organization)
      .execute()
    return id
  }
}
