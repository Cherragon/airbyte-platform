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
import java.time.temporal.ChronoUnit
import java.util.UUID

private val logger = KotlinLogging.logger {}

/** How long a job has to collect a secret that it needs only once, at its start. */
private val COLLECTION_WINDOW = Duration.ofMinutes(15)

/** Longer than any check or schema discovery is allowed to run. */
private val SHORT_JOB_DURATION = Duration.ofHours(2)

/** Longer than a request to open an attempt can still be on its way after it was given up. */
private val OPEN_REQUEST_WINDOW = Duration.ofMinutes(5)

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
   *
   * Asking again with the same digest returns the same attempt, so a lost answer can be retried.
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
    val wanted = requests.map { attemptId(job, it) }.toSet()
    val earlier = repository.findByWorkloadIdAndStatus(job.workloadId, OPEN).associateBy { it.id }
    endAll((earlier - wanted).values, canceled = true)

    return approved.map { (request, profile) -> open(job, account, request, profile, earlier[attemptId(job, request)]) }
  }

  private fun attemptId(
    job: CredentialJob,
    request: CredentialAttemptRequest,
  ): UUID = UUID.nameUUIDFromBytes("${job.workloadId}/${request.bindingId}/${request.profileId}/${request.authenticationDigest}".toByteArray())

  private fun open(
    job: CredentialJob,
    account: AccountWorkspace,
    request: CredentialAttemptRequest,
    profile: CredentialProfile,
    earlier: CredentialAttempt?,
  ): OpenedCredentialAttempt {
    val jobDuration = if (job.operation == CredentialOperation.READ) config.maxAttemptDuration else SHORT_JOB_DURATION
    val now = OffsetDateTime.now(ZoneOffset.UTC)
    val attemptId = attemptId(job, request)
    // A repeated request must be identical, or the authority refuses it. The database keeps microseconds.
    val expiresAt =
      earlier?.expiresAt
        ?: now
          .plus(if (profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN) jobDuration else COLLECTION_WINDOW)
          .truncatedTo(ChronoUnit.SECONDS)
    if (earlier == null) {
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
    }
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
    if (!isConfigured) return
    try {
      endAll(repository.findByWorkloadIdAndStatus(workloadId, OPEN), canceled)
    } catch (e: Exception) {
      logger.warn(e) { "Could not look up credential attempts for workload $workloadId. They will be retried." }
    }
  }

  /** Ends attempts whose job finished without them being ended. Run periodically. */
  fun endLeftOver() {
    if (!isConfigured) return
    repository.expireOverdue()
    endAll(repository.findOpenForFinishedWorkloads(RETRY_BATCH_SIZE), canceled = false)
  }

  /** Turning the feature off stops new access. What is still open must be ended all the same. */
  private val isConfigured get() = config.controlUrl.isNotBlank()

  private fun endAll(
    attempts: Collection<CredentialAttempt>,
    canceled: Boolean,
  ) {
    attempts.forEach { attempt ->
      try {
        val isKnown = authority.end(AccountWorkspace(attempt.accountTenantId, attempt.accountWorkspaceId), attempt.id, canceled)
        if (isKnown || !mayStillBeOpening(attempt)) {
          repository.end(attempt.id, if (canceled) CANCELED else SETTLED)
        } else {
          repository.deferRetry(attempt.id)
        }
      } catch (e: Exception) {
        logger.warn(e) { "Could not end credential attempt ${attempt.id}. It will be retried." }
        repository.deferRetry(attempt.id)
      }
    }
  }

  private fun mayStillBeOpening(attempt: CredentialAttempt): Boolean =
    attempt.createdAt?.isAfter(OffsetDateTime.now().minus(OPEN_REQUEST_WINDOW)) ?: false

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
    if (profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN && source.runtimeImage == null) {
      throw CredentialBindingRejectedException("This job does not run on an image that can renew tokens.")
    }
    return profile
  }

  private data class SourceJob(
    val configuration: JsonNode,
    val definitionId: UUID?,
    val runtimeImage: String?,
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
      runtimeImage = launcherConfig.path("credentialRuntimeImage").textValue(),
      // Unknown counts as custom, so a missing value cannot open access.
      isCustomConnector = launcherConfig.path("isCustomConnector").asBoolean(true),
    )
}
