/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workload.services

import io.airbyte.api.problems.throwable.generated.ServiceUnavailableProblem
import io.airbyte.api.problems.throwable.generated.StateConflictProblem
import io.airbyte.api.problems.throwable.generated.UnprocessableEntityProblem
import io.airbyte.config.WorkloadType
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialRefusal
import io.airbyte.domain.services.credentials.CredentialAttemptService
import io.airbyte.workload.api.domain.Workload
import io.airbyte.workload.api.domain.WorkloadCredentialRequest
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenRequest
import io.airbyte.workload.api.domain.WorkloadStatus
import io.airbyte.workload.handler.WorkloadHandler
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.UUID

class WorkloadCredentialServiceTest {
  private val handler: WorkloadHandler = mockk()
  private val attempts: CredentialAttemptService = mockk(relaxed = true)
  private val service = WorkloadCredentialService(handler, attempts)
  private val request = WorkloadCredentialsOpenRequest("id", listOf(WorkloadCredentialRequest(UUID.randomUUID(), "gmail.oauth", "digest")))

  @Test
  fun `describes the job from the stored workload, not from the request`() {
    val workload = workload(WorkloadStatus.LAUNCHED)
    every { handler.getWorkload("id") } returns workload
    val job = slot<CredentialJob>()
    every { attempts.open(capture(job), any()) } returns emptyList()

    service.open(request)

    assertEquals(CredentialJob("id", workload.autoId, workload.workspaceId!!, CredentialOperation.READ, "payload"), job.captured)
  }

  @Test
  fun `a finished workload and one of another type get nothing`() {
    listOf(WorkloadStatus.SUCCESS, WorkloadStatus.FAILURE, WorkloadStatus.CANCELLED).forEach {
      every { handler.getWorkload("id") } returns workload(it)
      assertThrows<StateConflictProblem> { service.open(request) }
    }
    every { handler.getWorkload("id") } returns workload(WorkloadStatus.RUNNING, WorkloadType.SPEC)
    assertThrows<UnprocessableEntityProblem> { service.open(request) }
    verify(exactly = 0) { attempts.open(any(), any()) }
  }

  @Test
  fun `a workload canceled while its access was opening does not keep it`() {
    every { handler.getWorkload("id") } returnsMany listOf(workload(WorkloadStatus.LAUNCHED), workload(WorkloadStatus.CANCELLED))

    assertThrows<StateConflictProblem> { service.open(request) }

    verify { attempts.endForWorkload("id", canceled = true) }
  }

  @Test
  fun `a refusal and an outage are different API errors`() {
    every { handler.getWorkload("id") } returns workload(WorkloadStatus.RUNNING)

    every { attempts.open(any(), any()) } throws CredentialAuthorityRefusedException(CredentialRefusal.DENIED)
    assertThrows<UnprocessableEntityProblem> { service.open(request) }
    every { attempts.open(any(), any()) } throws CredentialAuthorityUnavailableException("down")
    assertThrows<ServiceUnavailableProblem> { service.open(request) }
  }

  private fun workload(
    status: WorkloadStatus,
    type: WorkloadType = WorkloadType.SYNC,
  ) = Workload(
    id = "id",
    status = status,
    type = type,
    inputPayload = "payload",
    workspaceId = UUID.randomUUID(),
    autoId = UUID.randomUUID(),
  )
}
