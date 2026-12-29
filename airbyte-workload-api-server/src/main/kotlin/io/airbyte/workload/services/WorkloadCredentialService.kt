/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workload.services

import io.airbyte.api.problems.model.generated.ProblemMessageData
import io.airbyte.api.problems.throwable.generated.ServiceUnavailableProblem
import io.airbyte.api.problems.throwable.generated.StateConflictProblem
import io.airbyte.api.problems.throwable.generated.UnprocessableEntityProblem
import io.airbyte.config.WorkloadType
import io.airbyte.domain.models.credentials.CredentialAttemptRequest
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialRefusal
import io.airbyte.domain.models.credentials.OpenedCredentialAttempt
import io.airbyte.domain.services.credentials.CredentialAttemptService
import io.airbyte.domain.services.credentials.WorkloadCredentialAttemptLifecycle
import io.airbyte.workload.api.domain.Workload
import io.airbyte.workload.api.domain.WorkloadCredentialAttempt
import io.airbyte.workload.api.domain.WorkloadCredentialMode
import io.airbyte.workload.api.domain.WorkloadCredentialValueFormat
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenRequest
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenResponse
import io.airbyte.workload.api.domain.WorkloadStatus
import io.airbyte.workload.handler.WorkloadHandler
import jakarta.inject.Singleton

private val FINISHED = setOf(WorkloadStatus.SUCCESS, WorkloadStatus.FAILURE, WorkloadStatus.CANCELLED)

/** Converts between the workload API and the service that opens access to connected accounts. */
@Singleton
class WorkloadCredentialService(
  private val workloadHandler: WorkloadHandler,
  private val credentialAttemptService: CredentialAttemptService,
  private val credentialLifecycle: WorkloadCredentialAttemptLifecycle,
) {
  fun open(request: WorkloadCredentialsOpenRequest): WorkloadCredentialsOpenResponse {
    val workload = workloadHandler.getWorkload(request.workloadId)
    if (workload.status in FINISHED) {
      throw StateConflictProblem(ProblemMessageData().message("Workload ${workload.id} has already finished."))
    }
    val attempts =
      try {
        credentialAttemptService.open(
          job = workload.toCredentialJob().copy(observedManifestSha256 = request.manifestSha256),
          requests = request.credentials.map { CredentialAttemptRequest(it.bindingId, it.profileId, it.authenticationDigest) },
          organizationId = workload.organizationId,
        )
      } catch (e: CredentialBindingRejectedException) {
        throw UnprocessableEntityProblem(ProblemMessageData().message(e.message))
      } catch (e: CredentialAuthorityRefusedException) {
        val data = ProblemMessageData().message(e.message)
        // A second start is a failure of the platform. Only a 422 is reported as a refused account.
        throw if (e.refusal == CredentialRefusal.STARTED_TWICE) StateConflictProblem(data) else UnprocessableEntityProblem(data)
      } catch (e: CredentialAuthorityUnavailableException) {
        throw ServiceUnavailableProblem(e.message, null)
      }
    // A native terminal transition may have committed while Account was opening the attempts.
    if (workloadHandler.getWorkload(workload.id).status in FINISHED) {
      credentialLifecycle.settleTerminal(workload.id, workload.organizationId)
      throw StateConflictProblem(ProblemMessageData().message("Workload ${workload.id} has already finished."))
    }
    val endpoint = credentialAttemptService.endpoint()
    return WorkloadCredentialsOpenResponse(
      authorityUrl = endpoint.url,
      caCertificate = endpoint.caCertificate,
      allowHttp = endpoint.allowHttp,
      attempts = attempts.map { it.toApi() },
    )
  }

  private fun Workload.toCredentialJob(): CredentialJob =
    CredentialJob(
      workloadId = id,
      operationId = autoId,
      workspaceId = workspaceId ?: throw CredentialBindingRejectedException("Workload $id does not belong to a workspace."),
      operation =
        when (type) {
          WorkloadType.CHECK -> CredentialOperation.CHECK
          WorkloadType.DISCOVER -> CredentialOperation.DISCOVER
          WorkloadType.SYNC -> CredentialOperation.READ
          else -> throw CredentialBindingRejectedException("A $type workload cannot use connected accounts.")
        },
      inputPayload = inputPayload,
    )

  private fun OpenedCredentialAttempt.toApi(): WorkloadCredentialAttempt =
    WorkloadCredentialAttempt(
      attemptId = attemptId,
      bindingId = bindingId,
      profileId = profileId,
      mode = WorkloadCredentialMode.valueOf(mode.name),
      tenantId = account.tenantId,
      accountWorkspaceId = account.workspaceId,
      expiresAt = expiresAt,
      materialFieldTypes = materialFieldTypes.mapValues { it.value.name },
      scope = scope,
      expectedMaterial = expectedMaterial,
      materialValueFormat = WorkloadCredentialValueFormat.valueOf(materialValueFormat.name),
    )
}
