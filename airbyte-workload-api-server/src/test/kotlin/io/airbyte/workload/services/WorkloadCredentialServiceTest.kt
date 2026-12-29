/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workload.services

import io.airbyte.api.problems.model.generated.ProblemMessageData
import io.airbyte.api.problems.throwable.generated.ServiceUnavailableProblem
import io.airbyte.api.problems.throwable.generated.StateConflictProblem
import io.airbyte.api.problems.throwable.generated.UnprocessableEntityProblem
import io.airbyte.config.WorkloadType
import io.airbyte.domain.models.credentials.CredentialAuthorityEndpoint
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialMaterialType
import io.airbyte.domain.models.credentials.CredentialMaterialValueFormat
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialRefusal
import io.airbyte.domain.models.credentials.CredentialScope
import io.airbyte.domain.models.credentials.OpenedCredentialAttempt
import io.airbyte.domain.services.credentials.CredentialAttemptService
import io.airbyte.domain.services.credentials.WorkloadCredentialAttemptLifecycle
import io.airbyte.workload.api.domain.Workload
import io.airbyte.workload.api.domain.WorkloadCredentialRequest
import io.airbyte.workload.api.domain.WorkloadCredentialValueFormat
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
import java.time.OffsetDateTime
import java.util.UUID

class WorkloadCredentialServiceTest {
  private val handler: WorkloadHandler = mockk()
  private val attempts: CredentialAttemptService = mockk(relaxed = true)
  private val lifecycle = mockk<WorkloadCredentialAttemptLifecycle>(relaxed = true)
  private val service = WorkloadCredentialService(handler, attempts, lifecycle)
  private val request = WorkloadCredentialsOpenRequest("id", listOf(WorkloadCredentialRequest(UUID.randomUUID(), "gmail.oauth", "digest")))

  @Test
  fun `describes the job from the stored workload, not from the request`() {
    val workload = workload(WorkloadStatus.LAUNCHED)
    every { handler.getWorkload("id") } returns workload
    val job = slot<CredentialJob>()
    every { attempts.open(capture(job), any(), any()) } returns emptyList()

    service.open(request)

    assertEquals(CredentialJob("id", workload.autoId, workload.workspaceId!!, CredentialOperation.READ, "payload"), job.captured)
  }

  @Test
  fun `the workload receipt carries the profile approved material representation`() {
    every { handler.getWorkload("id") } returns workload(WorkloadStatus.LAUNCHED)
    every { attempts.endpoint() } returns CredentialAuthorityEndpoint("https://authority", null, false)
    val deadline = OffsetDateTime.now().plusMinutes(5)
    val admitted =
      OpenedCredentialAttempt(
        attemptId = UUID.randomUUID(),
        bindingId = request.credentials.single().bindingId,
        profileId = "fixture.key",
        mode = CredentialDeliveryMode.MATERIAL,
        account = CredentialScope(UUID.randomUUID(), UUID.randomUUID()),
        expiresAt = deadline,
        materialFieldTypes = mapOf("/key" to CredentialMaterialType.OBJECT),
        materialValueFormat = CredentialMaterialValueFormat.JSON_OBJECT,
      )
    every { attempts.open(any(), any(), any()) } returns listOf(admitted)
    val receipt = service.open(request).attempts.single()
    assertEquals(WorkloadCredentialValueFormat.JSON_OBJECT, receipt.materialValueFormat)
    assertEquals(mapOf("/key" to "OBJECT"), receipt.materialFieldTypes)
  }

  @Test
  fun `a finished workload and one of another type get nothing`() {
    listOf(WorkloadStatus.SUCCESS, WorkloadStatus.FAILURE, WorkloadStatus.CANCELLED).forEach {
      every { handler.getWorkload("id") } returns workload(it)
      assertThrows<StateConflictProblem> { service.open(request) }
    }
    every { handler.getWorkload("id") } returns workload(WorkloadStatus.RUNNING, WorkloadType.SPEC)
    assertThrows<UnprocessableEntityProblem> { service.open(request) }
    verify(exactly = 0) { attempts.open(any(), any(), any()) }
  }

  @Test
  fun `a workload canceled during Account establishment gets no receipt`() {
    every { handler.getWorkload("id") } returnsMany listOf(workload(WorkloadStatus.LAUNCHED), workload(WorkloadStatus.CANCELLED))

    assertThrows<StateConflictProblem> { service.open(request) }

    verify(exactly = 1) { attempts.open(any(), any(), any()) }
    verify(exactly = 1) { lifecycle.settleTerminal("id", null) }
  }

  @Test
  fun `a refusal and an outage are different API errors`() {
    every { handler.getWorkload("id") } returns workload(WorkloadStatus.RUNNING)

    listOf(CredentialRefusal.DENIED, CredentialRefusal.INVALID).forEach {
      every { attempts.open(any(), any(), any()) } throws CredentialAuthorityRefusedException(it)
      assertThrows<UnprocessableEntityProblem> { service.open(request) }
    }
    every { attempts.open(any(), any(), any()) } throws CredentialAuthorityRefusedException(CredentialRefusal.STARTED_TWICE)
    val startedTwice = assertThrows<StateConflictProblem> { service.open(request) }
    assertEquals(CredentialRefusal.STARTED_TWICE.message, (startedTwice.problem.getData() as ProblemMessageData).message)
    every { attempts.open(any(), any(), any()) } throws CredentialAuthorityUnavailableException("down")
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
