/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.SourceConnection
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.data.repositories.CredentialAttemptRepository
import io.airbyte.data.repositories.entities.CredentialAttempt
import io.airbyte.data.services.ActorDefinitionService
import io.airbyte.data.services.SourceService
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialAttemptIdentity
import io.airbyte.domain.models.credentials.CredentialAttemptOpening
import io.airbyte.domain.models.credentials.CredentialAttemptRequest
import io.airbyte.domain.models.credentials.CredentialAttemptStatus
import io.airbyte.domain.models.credentials.CredentialAuthorityEndpoint
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialInstallation
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialMaterialType
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialProfile
import io.airbyte.domain.models.credentials.OpenedCredentialAttempt
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import jakarta.inject.Singleton
import java.nio.file.Files
import java.nio.file.Path
import java.sql.SQLException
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

private const val OPEN = "open"
private const val CANCEL_PENDING = "cancel_pending"
private const val SETTLE_PENDING = "settle_pending"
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
  private val actorDefinitions: ActorDefinitionService,
  private val sources: SourceService,
  private val delegatedAdmission: DelegatedCredentialAdmission = DelegatedCredentialAdmission(config),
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
    val (source, selection) =
      try {
        val source = sourceOf(job)
        source to verifySelection(job, source)
      } catch (e: IllegalArgumentException) {
        throw CredentialBindingRejectedException("Invalid stored managed workload identity.")
      }
    val requested = requests.map { it.bindingId to it.profileId }
    val required =
      AccountCredentialReferences
        .find(source.configuration)
        .values
        .map { it.bindingId to it.profileId }
        .toSet()
    if (requested.toSet() != required || requested.size != required.size) {
      throw CredentialBindingRejectedException("The request must contain exactly the credentials referenced by the workload's source.")
    }
    if (config.delegated) return admitDelegated(job, requests, source, selection)
    if (!config.fixture || source.configuration.has(AccountCredentialReferences.ADMISSION_CONTEXT)) {
      throw CredentialBindingRejectedException("No matching delegated credential admission is configured.")
    }
    val account =
      workspaceMappings.find(WorkspaceId(job.workspaceId))
        ?: throw CredentialBindingRejectedException("This workspace is not linked to the account service.")
    val approved =
      requests.map { request ->
        val profile = approvedProfile(request, source)
        val description = validateAccount(account, request, profile, source.configuration)
        Approval(request, profile, description.authorityVersion)
      }
    if (approved.count { it.profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN } > 1) {
      throw CredentialBindingRejectedException("Only one renewable credential per source is supported.")
    }

    // The init container restarts with new secrets, so whatever it opened before is of no use now.
    val wanted = requests.map { attemptId(job, it) }.toSet()
    val earlier = repository.findByWorkloadIdAndStatus(job.workloadId, OPEN).associateBy { it.id }
    endAll((earlier - wanted).values, canceled = true)
    // A restarted init must not coexist with an unconfirmed older grant.
    val pending =
      repository.findByWorkloadIdAndStatus(job.workloadId, CANCEL_PENDING) +
        repository.findByWorkloadIdAndStatus(job.workloadId, SETTLE_PENDING)
    if (pending.isNotEmpty()) {
      throw CredentialAuthorityUnavailableException(
        "Previous credential access for this workload is still being closed. Retry initialization.",
      )
    }

    return try {
      approved.map { open(job, account, it, earlier[attemptId(job, it.request)], selection) }
    } catch (e: CredentialAuthorityUnavailableException) {
      // The authority may have admitted the attempt, so it is kept for the job to repeat the same request.
      throw e
    } catch (e: Exception) {
      // The job cannot start without all of its credentials.
      endForWorkload(job.workloadId, canceled = true)
      throw e
    }
  }

  private fun admitDelegated(
    job: CredentialJob,
    requests: List<CredentialAttemptRequest>,
    source: SourceJob,
    selection: JsonNode,
  ): List<OpenedCredentialAttempt> {
    if (source.sourceId == null || requests.isEmpty()) {
      throw CredentialBindingRejectedException("A delegated credential requires a persisted connection source.")
    }
    val context = CredentialAdmissionContext.read(source.configuration)
    context.validate(source.definitionId, requests.map { it.bindingId })
    val byBinding = context.groups.entries.associate { (group, binding) -> binding to group }
    val profiles = requests.associateWith { approvedProfile(it, source) }
    if (profiles.values.count { it.mode == CredentialDeliveryMode.RENEWABLE_TOKEN } > 1) {
      throw CredentialBindingRejectedException("Only one renewable credential per source is supported.")
    }
    if (profiles.values.any { it.mode == CredentialDeliveryMode.FIXED_TOKEN }) {
      throw CredentialBindingRejectedException("Fixed tokens are not enabled for delegated admission.")
    }
    val expectedManifest = selection.path("manifestSha256").textValue()
    if (expectedManifest != job.observedManifestSha256) {
      throw CredentialBindingRejectedException("The copied manifest does not match the approved workload release.")
    }
    val expectedChecks = profiles.values.filter { it.expectedMaterialFields.isNotEmpty() }.map { it.id }.toSet()
    if (context.expectedMaterial.keys != expectedChecks ||
      profiles.values.any { profile ->
        context.expectedMaterial[profile.id].orEmpty().keys != profile.expectedMaterialFields.values.toSet() ||
          profile.constantFields.any { (field, value) -> source.configuration.at(field) != Jsons.jsonNode(value) } ||
          profile.disallowedField(source.configuration) != null
      }
    ) {
      throw CredentialBindingRejectedException("The delegated credential fields no longer match the approved profile.")
    }
    // The connection owner independently verifies this evidence against the actual workload and
    // its own committed approval. No binding metadata here creates an authorization grant.
    val evidence =
      Jsons.jsonNode(
        mapOf(
          "version" to 1,
          "source_id" to source.sourceId,
          "definition_version_id" to selection.path("definitionVersionId"),
          "source_image" to selection.path("pinnedSourceImage"),
          "runtime_image" to selection.path("runtimeImage"),
          "runtime_release_id" to selection.path("runtimeReleaseId"),
          "runtime_version" to selection.path("runtimeVersion"),
          "spec_sha256" to selection.path("specSha256"),
          "manifest_sha256" to job.observedManifestSha256,
          "profile_revisions" to selection.path("profileRevisions"),
          "approvals" to selection.path("approvals"),
          "authenticators" to selection.path("authenticators"),
        ),
      )
    val receipt =
      delegatedAdmission.admit(
        job,
        context,
        requests.associate { byBinding.getValue(it.bindingId) to it.authenticationDigest },
        evidence,
      )
    return requests.map { request ->
      val profile = profiles.getValue(request)
      OpenedCredentialAttempt(
        attemptId = receipt.attempts.getValue(byBinding.getValue(request.bindingId)),
        bindingId = request.bindingId,
        profileId = profile.id,
        mode = profile.mode,
        account = context.account,
        expiresAt = receipt.expiresAt,
        jobEndsBy = receipt.expiresAt,
        materialFieldTypes =
          if (profile.mode == CredentialDeliveryMode.MATERIAL) {
            profile.secretFields.keys.associateWith { profile.materialFieldTypes[it] ?: CredentialMaterialType.STRING }
          } else {
            emptyMap()
          },
        scope =
          operationScope(job, request, profile, selection)?.deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>()?.also {
            it.put("mode", "delegated_token")
            it.set<JsonNode>(
              "admission",
              Jsons.jsonNode(
                mapOf(
                  "operation_id" to job.operationId,
                  "connection_id" to context.connectionId,
                  "attempt_id" to receipt.attempts.getValue(byBinding.getValue(request.bindingId)),
                  "tenant_id" to context.account.tenantId,
                  "workspace_id" to context.account.workspaceId,
                ),
              ),
            )
          },
        expectedMaterial = context.expectedMaterial[profile.id].orEmpty(),
      )
    }
  }

  private fun operationScope(
    job: CredentialJob,
    request: CredentialAttemptRequest,
    profile: CredentialProfile,
    selection: JsonNode,
  ): JsonNode? =
    if (profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN) {
      Jsons.jsonNode(
        mapOf(
          "operation" to job.operation.name,
          "workload_id" to job.workloadId,
          "airbyte_workspace_id" to job.workspaceId.toString(),
          "source_id" to selection.path("sourceId").textValue(),
          "definition_id" to selection.path("definitionId").textValue(),
          "definition_version_id" to selection.path("definitionVersionId").textValue(),
          "runtime_release_id" to selection.path("runtimeReleaseId").textValue(),
          "runtime_version" to selection.path("runtimeVersion").textValue(),
          "manifest_sha256" to selection.path("manifestSha256").textValue(),
          "credential_ref" to request.bindingId.toString(),
          "authenticators" to selection.path("authenticators"),
          "mode" to "token",
        ),
      )
    } else {
      null
    }

  private class Approval(
    val request: CredentialAttemptRequest,
    val profile: CredentialProfile,
    val authorityVersion: String,
  )

  private fun attemptId(
    job: CredentialJob,
    request: CredentialAttemptRequest,
  ): UUID = UUID.nameUUIDFromBytes("${job.workloadId}/${request.bindingId}/${request.profileId}/${request.authenticationDigest}".toByteArray())

  private fun open(
    job: CredentialJob,
    account: AccountWorkspace,
    approval: Approval,
    earlier: CredentialAttempt?,
    selection: JsonNode,
  ): OpenedCredentialAttempt {
    val (request, profile) = approval.request to approval.profile
    val now = OffsetDateTime.now(ZoneOffset.UTC)
    val attempt =
      CredentialAttempt(
        id = attemptId(job, request),
        workloadId = job.workloadId,
        workspaceId = job.workspaceId,
        accountTenantId = account.tenantId,
        accountWorkspaceId = account.workspaceId,
        bindingId = request.bindingId,
        profileId = profile.id,
        operation = job.operation.wireValue,
        status = OPEN,
        expiresAt = earlier?.expiresAt ?: now.plus(accessDuration(job.operation, profile.mode)).truncatedTo(ChronoUnit.SECONDS),
        operationId = job.operationId,
        resourceId = account.resourceId,
        installationId = UUID.fromString(config.installationId),
        deploymentEpoch = UUID.fromString(config.deploymentEpoch),
        authorityVersion = approval.authorityVersion,
        authenticationDigest = request.authenticationDigest,
      )
    if (earlier != null) {
      // Only an identical request may be repeated.
      val requested = earlier.copy(receiptStatus = null, receiptGeneration = null, receiptExpiresAt = null, createdAt = null, updatedAt = null)
      if (requested != attempt) {
        throw CredentialBindingRejectedException("The connected account or this Airbyte instance changed since the job started. Run the job again.")
      }
      if (!attempt.expiresAt.isAfter(now)) throw CredentialBindingRejectedException("The credential attempt has expired.")
    } else {
      // A terminal or pending attempt cannot be reopened with the same ID.
      if (repository.findById(attempt.id).isPresent) {
        throw CredentialBindingRejectedException("The credential attempt already ended or is being closed.")
      }
      // Recorded first, so an attempt the authority accepted is always known here and can be ended.
      try {
        repository.save(attempt)
      } catch (e: Exception) {
        if (generateSequence<Throwable>(e) { it.cause }.none { it is SQLException && it.sqlState == "23505" }) throw e
        val raced = repository.findById(attempt.id).orElse(null)
        if (raced != null && raced.status == OPEN) return open(job, account, approval, raced, selection)
        throw CredentialAuthorityUnavailableException("Another initialization is settling credential access. Retry initialization.")
      }
    }
    establish(attempt)
    return OpenedCredentialAttempt(
      attemptId = attempt.id,
      bindingId = request.bindingId,
      profileId = profile.id,
      mode = profile.mode,
      account = account,
      expiresAt = attempt.expiresAt,
      jobEndsBy =
        if (profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN) {
          attempt.expiresAt
        } else {
          val jobDuration = if (job.operation == CredentialOperation.READ) config.maxSyncDuration else SHORT_JOB_DURATION
          attempt.expiresAt.minus(COLLECTION_WINDOW).plus(jobDuration)
        },
      scope = operationScope(job, request, profile, selection),
      materialFieldTypes =
        if (profile.mode == CredentialDeliveryMode.MATERIAL) {
          profile.secretFields.keys.associateWith { profile.materialFieldTypes[it] ?: CredentialMaterialType.STRING }
        } else {
          emptyMap()
        },
    )
  }

  private fun accessDuration(
    operation: CredentialOperation,
    mode: CredentialDeliveryMode,
  ): Duration =
    when {
      mode != CredentialDeliveryMode.RENEWABLE_TOKEN -> COLLECTION_WINDOW
      operation == CredentialOperation.READ -> config.maxAttemptDuration
      else -> SHORT_JOB_DURATION
    }

  /** Asks the authority for the access, and returns only if it recorded exactly what was asked for. */
  private fun establish(attempt: CredentialAttempt) {
    val identity = checkNotNull(identityOf(attempt))
    val receipt =
      authority.open(
        CredentialAttemptOpening(
          identity = identity,
          bindingId = attempt.bindingId,
          authenticationDigest = checkNotNull(attempt.authenticationDigest),
          authorityVersion = checkNotNull(attempt.authorityVersion),
          expiresAt = attempt.expiresAt,
        ),
      )
    if (receipt.attemptId != attempt.id || receipt.generation < 0) {
      throw CredentialBindingRejectedException("The credential authority confirmed something other than what was asked for.")
    }
    if (receipt.status != CredentialAttemptStatus.ADMITTED) {
      repository.recordEnd(attempt.id, receipt.status.value, receipt.generation)
      throw CredentialBindingRejectedException("Access to the connected account has already ended. Run the job again.")
    }
    if (receipt.expiresAt?.toInstant() != attempt.expiresAt.toInstant()) {
      throw CredentialBindingRejectedException("The credential authority does not allow access for as long as the job may take.")
    }
    if (repository.recordAdmission(attempt.id, receipt.generation, attempt.expiresAt) == 0L) {
      throw CredentialBindingRejectedException("Credential access ended while initialization was in progress.")
    }
  }

  /** Returns null for a row from before all of this was kept. */
  private fun identityOf(attempt: CredentialAttempt): CredentialAttemptIdentity? {
    return CredentialAttemptIdentity(
      attemptId = attempt.id,
      installation = CredentialInstallation(attempt.installationId ?: return null, attempt.deploymentEpoch ?: return null),
      account = AccountWorkspace(attempt.accountTenantId, attempt.accountWorkspaceId),
      resourceId = attempt.resourceId ?: return null,
      operation = CredentialOperation.entries.single { it.wireValue == attempt.operation },
      operationId = attempt.operationId ?: return null,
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
    repository.requestEndForFinishedWorkloads(RETRY_BATCH_SIZE)
    endAll(repository.findOpenForFinishedWorkloads(RETRY_BATCH_SIZE), canceled = false)
  }

  /** Turning the feature off stops new access. What is still open must be ended all the same. */
  private val isConfigured get() = config.fixture

  private fun endAll(
    attempts: Collection<CredentialAttempt>,
    canceled: Boolean,
  ) {
    attempts.forEach { attempt ->
      try {
        val pending =
          when (attempt.status) {
            CANCEL_PENDING, SETTLE_PENDING -> attempt.status
            OPEN -> {
              val requested = if (canceled) CANCEL_PENDING else SETTLE_PENDING
              if (repository.requestEnd(attempt.id, requested) == 0L) return@forEach
              requested
            }
            else -> return@forEach
          }
        if (!settle(attempt, canceled = pending == CANCEL_PENDING)) {
          logger.warn { "Credential attempt ${attempt.id} has not ended. It will be retried until it expires." }
          repository.deferRetry(attempt.id)
        }
      } catch (e: Exception) {
        logger.warn(e) { "Could not end credential attempt ${attempt.id}. It will be retried." }
        // A failing retry-bookkeeping write must not prevent settlement of other grants.
        runCatching { repository.deferRetry(attempt.id) }.onFailure {
          logger.warn(it) { "Could not update the credential settlement retry time for ${attempt.id}." }
        }
      }
    }
  }

  /** Returns true once the authority says that the attempt has ended, however it did, and that is recorded. */
  private fun settle(
    attempt: CredentialAttempt,
    canceled: Boolean,
  ): Boolean {
    val identity = identityOf(attempt) ?: return false
    val receipt = authority.end(identity, canceled)
    return receipt.attemptId == attempt.id &&
      receipt.status != CredentialAttemptStatus.ADMITTED &&
      repository.recordEnd(attempt.id, receipt.status.value, receipt.generation) == 1L
  }

  private fun approvedProfile(
    request: CredentialAttemptRequest,
    source: SourceJob,
  ): CredentialProfile {
    if (!SHA_256_HEX.matches(request.authenticationDigest)) {
      throw CredentialBindingRejectedException("The authentication digest must be a SHA-256 digest in lower-case hexadecimal.")
    }
    val references =
      AccountCredentialReferences
        .find(source.configuration)
        .filterValues { it.bindingId == request.bindingId && it.profileId == request.profileId }
    if (references.isEmpty()) throw CredentialBindingRejectedException("This job's source does not use connected account ${request.bindingId}.")
    if (source.isCustomConnector) throw CredentialBindingRejectedException("Custom connectors cannot use connected accounts.")
    val profile =
      catalogue.find(request.profileId)?.takeIf { it.sourceDefinitionId == source.definitionId }
        ?: throw CredentialBindingRejectedException("This connector does not support the credential profile ${request.profileId}.")
    if (references.mapKeys { it.key.toString() }.mapValues { it.value.part } != profile.secretFields) {
      throw CredentialBindingRejectedException("The job uses connected account ${request.bindingId} outside its approved fields.")
    }
    if (profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN && source.runtimeImage == null) {
      throw CredentialBindingRejectedException("This job does not run on an image that can renew tokens.")
    }
    return profile
  }

  private fun validateAccount(
    account: AccountWorkspace,
    request: CredentialAttemptRequest,
    profile: CredentialProfile,
    configuration: JsonNode,
  ): CredentialBindingDescription {
    val description =
      authority.describe(account, request.bindingId)
        ?: throw CredentialBindingRejectedException("Reconnect the account.")
    if (!description.active || description.bindingId != request.bindingId ||
      !profile.matches(description) ||
      !description.scopes.containsAll(profile.requiredScopes) || !description.parts.containsAll(profile.secretFields.values)
    ) {
      throw CredentialBindingRejectedException("Reconnect the account.")
    }
    if (profile.detailFields.any { (field, detail) -> description.details[detail] != configuration.at(field) } ||
      profile.constantFields.any { (field, value) -> Jsons.jsonNode(value) != configuration.at(field) } ||
      profile.disallowedField(configuration) != null
    ) {
      throw CredentialBindingRejectedException("Source configuration no longer matches the approved account binding.")
    }
    return description
  }

  private data class SourceJob(
    val configuration: JsonNode,
    val definitionId: UUID?,
    val runtimeImage: String?,
    val isCustomConnector: Boolean,
    val sourceId: UUID?,
    val workspaceId: UUID?,
    val launcher: JsonNode,
  )

  private fun sourceOf(job: CredentialJob): SourceJob {
    val input = Jsons.deserialize(job.inputPayload)
    return when (job.operation) {
      CredentialOperation.READ ->
        sourceJob(input.path("sourceConfiguration"), input.path("connectionContext"), input.path("sourceLauncherConfig"), true)
      CredentialOperation.DISCOVER ->
        input.path("discoverCatalogInput").let {
          sourceJob(it.path("connectionConfiguration"), it.path("actorContext"), input.path("launcherConfig"))
        }
      CredentialOperation.CHECK ->
        input.path("checkConnectionInput").let {
          if (it.path("actorType").asText() != "source") throw CredentialBindingRejectedException("Only sources can use connected accounts.")
          sourceJob(it.path("connectionConfiguration"), it.path("actorContext"), input.path("launcherConfig"))
        }
    }
  }

  private fun verifySelection(
    job: CredentialJob,
    source: SourceJob,
  ): JsonNode {
    val stored = source.launcher.path(CredentialProfileCatalogue.JOB_SELECTION)
    if (!stored.isObject || source.workspaceId != job.workspaceId ||
      source.launcher.path("workspaceId").textValue() != job.workspaceId.toString() ||
      (source.sourceId == null && (job.operation != CredentialOperation.CHECK || config.delegated))
    ) {
      throw CredentialBindingRejectedException("Missing or inconsistent managed job identity.")
    }
    val versionId =
      stored.path("definitionVersionId").textValue()?.let(UUID::fromString)
        ?: throw CredentialBindingRejectedException("Missing managed source release.")
    val version = actorDefinitions.getActorDefinitionVersion(versionId)
    val sourceImage = "${version.dockerRepository}:${version.dockerImageTag}"
    val isRead = job.operation == CredentialOperation.READ
    val requirePersisted = isRead || config.delegated
    val currentSource =
      if (requirePersisted) {
        val persisted =
          try {
            sources.getSourceConnection(checkNotNull(source.sourceId))
          } catch (_: io.airbyte.data.ConfigNotFoundException) {
            throw CredentialBindingRejectedException("The managed source no longer exists.")
          }
        if (persisted.tombstone == true || persisted.sourceId != source.sourceId ||
          persisted.workspaceId != job.workspaceId || persisted.sourceDefinitionId != source.definitionId ||
          catalogue.inlinedConfiguration(persisted, stored) != source.configuration
        ) {
          throw CredentialBindingRejectedException("The managed source configuration changed. Start a new sync.")
        }
        persisted
      } else {
        SourceConnection()
          .withSourceId(source.sourceId)
          .withWorkspaceId(job.workspaceId)
          .withSourceDefinitionId(source.definitionId)
          .withConfiguration(source.configuration)
      }
    val selection =
      catalogue.verifyJobSelection(
        stored,
        currentSource,
        version,
        sourceImage,
        pinSourceConfiguration = requirePersisted,
      ) ?: throw CredentialBindingRejectedException("No managed selection is approved.")
    if (selection.path("pinnedSourceImage").textValue() != source.launcher.path("dockerImage").textValue() ||
      selection.path("runtimeImage").textValue() != source.runtimeImage
    ) {
      throw CredentialBindingRejectedException("The workload executable does not match the managed selection.")
    }
    return selection
  }

  private fun sourceJob(
    configuration: JsonNode,
    context: JsonNode,
    launcherConfig: JsonNode,
    replication: Boolean = false,
  ): SourceJob =
    SourceJob(
      configuration = configuration,
      definitionId = context.path(if (replication) "sourceDefinitionId" else "actorDefinitionId").textValue()?.let(UUID::fromString),
      sourceId = context.path(if (replication) "sourceId" else "actorId").textValue()?.let(UUID::fromString),
      workspaceId = context.path("workspaceId").textValue()?.let(UUID::fromString),
      launcher = launcherConfig,
      runtimeImage = launcherConfig.path("credentialRuntimeImage").textValue(),
      // Unknown counts as custom, so a missing value cannot open access.
      isCustomConnector = launcherConfig.path("isCustomConnector").asBoolean(true),
    )
}
