/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.data.repositories.CredentialAttemptRepository
import io.airbyte.data.repositories.entities.CredentialAttempt
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialAttemptRequest
import io.airbyte.domain.models.credentials.CredentialAuthorityEndpoint
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialProfile
import io.airbyte.domain.models.credentials.OpenedCredentialAttempt
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import jakarta.inject.Singleton
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID

private val logger = KotlinLogging.logger {}

/** How long a job has to collect a secret that it needs only once, at its start. */
private val COLLECTION_WINDOW = Duration.ofMinutes(15)

/** Longer than any check or schema discovery is allowed to run. */
private val SHORT_JOB_DURATION = Duration.ofHours(2)

private const val OPEN = "open"
private const val SETTLED = "settled"
private const val CANCELED = "canceled"
private const val RETRY_BATCH_SIZE = 100
private val SHA_256_HEX = Regex("^[0-9a-f]{64}$")

/** Gives running jobs temporary access to connected accounts, and takes it away when they finish. */
@Singleton
class CredentialAttemptService(
  private val config: AirbyteCredentialAuthorityConfig,
  private val catalogue: CredentialProfileCatalogue,
  private val workspaceMappings: AccountWorkspaceMappingService,
  private val authority: CredentialAuthority,
  private val repository: CredentialAttemptRepository,
) {
  private val caCertificate: String? by lazy { config.caFile.takeIf { it.isNotBlank() }?.let { Files.readString(Path.of(it)) } }

  fun endpoint(): CredentialAuthorityEndpoint = CredentialAuthorityEndpoint(config.dataUrl.trimEnd('/'), caCertificate, config.allowHttp)

  /**
   * Opens one attempt for each requested credential.
   *
   * What the job may use comes from its stored input, never from the request, so a job cannot ask
   * for a credential its source does not reference.
   */
  fun open(
    job: CredentialJob,
    requests: List<CredentialAttemptRequest>,
  ): List<OpenedCredentialAttempt> {
    if (!config.enabled) throw CredentialBindingRejectedException("Connected accounts are not enabled on this Airbyte instance.")
    val source = sourceOf(job)
    val account =
      workspaceMappings.find(WorkspaceId(job.workspaceId))
        ?: throw CredentialBindingRejectedException("This workspace is not linked to the account service.")
    val approved = requests.map { it to approvedProfile(it, source) }

    // The init container restarts with new secrets, so whatever it opened before is of no use now.
    endAll(repository.findByWorkloadIdAndStatus(job.workloadId, OPEN), canceled = true)

    return approved.map { (request, profile) -> open(job, account, request, profile) }
  }

  private fun open(
    job: CredentialJob,
    account: AccountWorkspace,
    request: CredentialAttemptRequest,
    profile: CredentialProfile,
  ): OpenedCredentialAttempt {
    val jobDuration = if (job.operation == CredentialOperation.READ) config.maxAttemptDuration else SHORT_JOB_DURATION
    val now = OffsetDateTime.now(ZoneOffset.UTC)
    val expiresAt = now.plus(if (profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN) jobDuration else COLLECTION_WINDOW)
    val attemptId = UUID.randomUUID()
    // Recorded first, so an attempt the authority accepted is always known here and can be ended.
    repository.save(
      CredentialAttempt(
        id = attemptId,
        workloadId = job.workloadId,
        workspaceId = job.workspaceId,
        accountTenantId = account.tenantId,
        accountWorkspaceId = account.workspaceId,
        bindingId = request.bindingId,
        profileId = profile.id,
        operation = job.operation.wireValue,
        status = OPEN,
        expiresAt = expiresAt,
      ),
    )
    authority.open(account, request.bindingId, attemptId, job.operation, job.operationId, request.authenticationDigest, expiresAt)
    return OpenedCredentialAttempt(
      attemptId = attemptId,
      bindingId = request.bindingId,
      profileId = profile.id,
      mode = profile.mode,
      account = account,
      expiresAt = expiresAt,
      jobEndsBy = now.plus(jobDuration),
    )
  }

  /** Ends a finished job's attempts. Never throws, because the job's own result is already decided. */
  fun endForWorkload(
    workloadId: String,
    canceled: Boolean,
  ) {
    if (!config.enabled) return
    try {
      endAll(repository.findByWorkloadIdAndStatus(workloadId, OPEN), canceled)
    } catch (e: Exception) {
      logger.warn(e) { "Could not look up credential attempts for workload $workloadId. They will be retried." }
    }
  }

  /** Ends attempts whose job finished without them being ended. Run periodically. */
  fun endLeftOver() {
    if (!config.enabled) return
    repository.expireOverdue()
    endAll(repository.findOpenForFinishedWorkloads(RETRY_BATCH_SIZE), canceled = false)
  }

  private fun endAll(
    attempts: List<CredentialAttempt>,
    canceled: Boolean,
  ) {
    attempts.forEach { attempt ->
      try {
        authority.end(AccountWorkspace(attempt.accountTenantId, attempt.accountWorkspaceId), attempt.id, canceled)
        repository.end(attempt.id, if (canceled) CANCELED else SETTLED)
      } catch (e: Exception) {
        logger.warn(e) { "Could not end credential attempt ${attempt.id}. It will be retried." }
        repository.deferRetry(attempt.id)
      }
    }
  }

  private fun approvedProfile(
    request: CredentialAttemptRequest,
    source: SourceJob,
  ): CredentialProfile {
    if (!SHA_256_HEX.matches(request.authenticationDigest)) {
      throw CredentialBindingRejectedException("The authentication digest must be a SHA-256 digest in lower-case hexadecimal.")
    }
    val isReferenced =
      AccountCredentialReferences.find(source.configuration).values.any {
        it.bindingId == request.bindingId && it.profileId == request.profileId
      }
    if (!isReferenced) throw CredentialBindingRejectedException("This job's source does not use connected account ${request.bindingId}.")
    if (source.isCustomConnector) throw CredentialBindingRejectedException("Custom connectors cannot use connected accounts.")
    val profile =
      catalogue.find(request.profileId)?.takeIf { it.sourceDefinitionId == source.definitionId }
        ?: throw CredentialBindingRejectedException("This connector does not support the credential profile ${request.profileId}.")
    if (profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN && source.image != profile.image) {
      throw CredentialBindingRejectedException("Connector image ${source.image} cannot renew tokens. Expected ${profile.image}.")
    }
    return profile
  }

  private data class SourceJob(
    val configuration: JsonNode,
    val definitionId: UUID?,
    val image: String?,
    val isCustomConnector: Boolean,
  )

  private fun sourceOf(job: CredentialJob): SourceJob {
    val input = Jsons.deserialize(job.inputPayload)
    return when (job.operation) {
      CredentialOperation.READ ->
        sourceJob(input.path("sourceConfiguration"), input.path("connectionContext").path("sourceDefinitionId"), input.path("sourceLauncherConfig"))
      CredentialOperation.DISCOVER ->
        input.path("discoverCatalogInput").let {
          sourceJob(it.path("connectionConfiguration"), it.path("actorContext").path("actorDefinitionId"), input.path("launcherConfig"))
        }
      CredentialOperation.CHECK ->
        input.path("checkConnectionInput").let {
          if (it.path("actorType").asText() != "source") throw CredentialBindingRejectedException("Only sources can use connected accounts.")
          sourceJob(it.path("connectionConfiguration"), it.path("actorContext").path("actorDefinitionId"), input.path("launcherConfig"))
        }
    }
  }

  private fun sourceJob(
    configuration: JsonNode,
    definitionId: JsonNode,
    launcherConfig: JsonNode,
  ): SourceJob =
    SourceJob(
      configuration = configuration,
      definitionId = definitionId.textValue()?.let(UUID::fromString),
      image = launcherConfig.path("dockerImage").textValue(),
      // Unknown counts as custom, so a missing value cannot open access.
      isCustomConnector = launcherConfig.path("isCustomConnector").asBoolean(true),
    )
}
