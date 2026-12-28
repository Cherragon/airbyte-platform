/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.StandardSync
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.data.ConfigNotFoundException
import io.airbyte.data.services.ActorDefinitionService
import io.airbyte.data.services.ConnectionService
import io.airbyte.data.services.SourceService
import io.airbyte.domain.models.credentials.CredentialAttemptRequest
import io.airbyte.domain.models.credentials.CredentialAuthorityEndpoint
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialMaterialType
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialProfile
import io.airbyte.domain.models.credentials.OpenedCredentialAttempt
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import jakarta.inject.Singleton
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID

private val SHA_256_HEX = Regex("^[0-9a-f]{64}$")

/** Establishes Account attempts for the exact persisted native workload and approved source. */
@Singleton
class CredentialAttemptService(
  private val config: AirbyteCredentialAuthorityConfig,
  private val catalogue: CredentialProfileCatalogue,
  private val actorDefinitions: ActorDefinitionService,
  private val sources: SourceService,
  private val connections: ConnectionService,
  private val attemptLifecycle: WorkloadCredentialAttemptLifecycle,
) {
  private val caCertificate: String? by lazy { config.caFile.takeIf { it.isNotBlank() }?.let { Files.readString(Path.of(it)) } }

  private val legacyAdoptions by lazy { LegacyManagedSourceAdoptions.load(config.legacyAdoptionsFile) }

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
    organizationId: UUID?,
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
    verifyActiveConnection(job, source)
    return establish(job, requests, source, selection, organizationId)
  }

  internal fun leaseFor(operation: CredentialOperation): Duration {
    val nativeTimeout =
      when (operation) {
        CredentialOperation.CHECK -> maxOf(Duration.ofMinutes(10), Duration.ofSeconds(config.accountCheckTimeoutSeconds))
        CredentialOperation.DISCOVER -> maxOf(Duration.ofMinutes(10), Duration.ofSeconds(config.accountDiscoverTimeoutSeconds))
        CredentialOperation.READ -> Duration.ofDays(config.accountSyncTimeoutDays)
      }
    return config.accountAttemptLease?.let { minOf(it, nativeTimeout) } ?: nativeTimeout
  }

  private fun establish(
    job: CredentialJob,
    requests: List<CredentialAttemptRequest>,
    source: SourceJob,
    selection: JsonNode,
    organizationId: UUID?,
  ): List<OpenedCredentialAttempt> {
    if (source.sourceId == null || requests.isEmpty()) {
      throw CredentialBindingRejectedException("An Account credential requires a persisted source.")
    }
    val context = CredentialSourceContext.read(source.configuration)
    if (!context.trustedProvisioning) {
      legacyAdoptions.requireAdopted(
        source.sourceId,
        job.workspaceId,
        source.configuration,
        source.connectionId,
        source.destinationId,
        job.operation,
      )
    }
    context.validate(source.definitionId, requests.map { it.bindingId })
    val profiles = requests.associateWith { approvedProfile(it, source) }
    if (profiles.values.count { it.mode == CredentialDeliveryMode.RENEWABLE_TOKEN } > 1) {
      throw CredentialBindingRejectedException("Only one renewable credential per source is supported.")
    }
    val expectedManifest = selection.path("manifestSha256").textValue()
    if (expectedManifest != job.observedManifestSha256) {
      throw CredentialBindingRejectedException("The copied manifest does not match the approved workload release.")
    }
    val expectedChecks =
      profiles.values
        .filter { it.expectedMaterialFields.isNotEmpty() }
        .map { it.id }
        .toSet()
    if (context.expectedMaterial.keys != expectedChecks ||
      profiles.values.any { profile ->
        context.expectedMaterial[profile.id].orEmpty().keys != profile.expectedMaterialFields.values.toSet() ||
          profile.constantFields.any { (field, value) -> source.configuration.at(field) != Jsons.jsonNode(value) } ||
          profile.disallowedField(source.configuration) != null
      }
    ) {
      throw CredentialBindingRejectedException("The stored credential fields no longer match the approved profile.")
    }
    val deploymentEpoch =
      runCatching { UUID.fromString(config.accountDeploymentEpoch) }
        .getOrElse { throw CredentialAuthorityUnavailableException("Configure the Airbyte Account deployment epoch.") }
    val proposed =
      CredentialAttemptIntent(
        expiresAt = Instant.now().plus(leaseFor(job.operation)).toEpochMilli(),
        attempts =
          requests.sortedBy { it.bindingId }.map { request ->
            AccountAttempt(
              identity =
                AccountAttemptIdentity(
                  scope = context.account,
                  resourceId = context.connectionId,
                  deploymentEpoch = deploymentEpoch,
                  attemptId = UUID.randomUUID(),
                  operationId = job.operationId,
                  operation = job.operation,
                ),
              bindingId = request.bindingId,
              authenticationDigest = request.authenticationDigest,
            )
          },
      )
    val intent = attemptLifecycle.open(job.workloadId, organizationId, proposed)
    try {
      verifyActiveConnection(job, source)
    } catch (e: CredentialBindingRejectedException) {
      attemptLifecycle.abort(job.workloadId, organizationId)
      throw e
    }
    val identities = intent.attempts.associate { it.bindingId to it.identity.attemptId }
    val expiry = Instant.ofEpochMilli(intent.expiresAt).atOffset(ZoneOffset.UTC)
    return requests.map { request ->
      val profile = profiles.getValue(request)
      OpenedCredentialAttempt(
        attemptId = identities.getValue(request.bindingId),
        bindingId = request.bindingId,
        profileId = profile.id,
        mode = profile.mode,
        account = context.account,
        expiresAt = expiry,
        materialFieldTypes =
          if (profile.mode == CredentialDeliveryMode.MATERIAL) {
            profile.secretFields.keys.associateWith { profile.materialFieldTypes[it] ?: CredentialMaterialType.STRING }
          } else {
            emptyMap()
          },
        scope =
          operationScope(job, request, profile, selection)?.deepCopy<ObjectNode>()?.also {
            it.set<JsonNode>(
              "admission",
              Jsons.jsonNode(
                mapOf(
                  "operation_id" to job.operationId,
                  "connection_id" to context.connectionId,
                  "attempt_id" to identities.getValue(request.bindingId),
                  "tenant_id" to context.account.tenantId,
                  "workspace_id" to context.account.workspaceId,
                ),
              ),
            )
          },
        expectedMaterial = context.expectedMaterial[profile.id].orEmpty(),
        materialValueFormat = profile.materialValueFormat(),
      )
    }
  }

  private fun verifyActiveConnection(
    job: CredentialJob,
    source: SourceJob,
  ) {
    if (job.operation != CredentialOperation.READ) return
    val connectionId =
      source.connectionId
        ?: throw CredentialBindingRejectedException("A managed sync requires a native Airbyte connection.")
    val connection =
      try {
        connections.getStandardSync(connectionId)
      } catch (_: ConfigNotFoundException) {
        throw CredentialBindingRejectedException("The native Airbyte connection no longer exists.")
      }
    if (connection.status != StandardSync.Status.ACTIVE ||
      connection.sourceId != source.sourceId || source.destinationId == null || connection.destinationId != source.destinationId
    ) {
      throw CredentialBindingRejectedException("The native Airbyte connection is inactive or its actors changed.")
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
          "mode" to "delegated_token",
        ),
      )
    } else {
      null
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

  private data class SourceJob(
    val configuration: JsonNode,
    val definitionId: UUID?,
    val runtimeImage: String?,
    val isCustomConnector: Boolean,
    val sourceId: UUID?,
    val connectionId: UUID?,
    val destinationId: UUID?,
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
      source.sourceId == null
    ) {
      throw CredentialBindingRejectedException("Missing or inconsistent managed job identity.")
    }
    val versionId =
      stored.path("definitionVersionId").textValue()?.let(UUID::fromString)
        ?: throw CredentialBindingRejectedException("Missing managed source release.")
    val version = actorDefinitions.getActorDefinitionVersion(versionId)
    val sourceImage = "${version.dockerRepository}:${version.dockerImageTag}"
    val persisted =
      try {
        sources.getSourceConnection(checkNotNull(source.sourceId))
      } catch (_: ConfigNotFoundException) {
        throw CredentialBindingRejectedException("The managed source no longer exists.")
      }
    if (persisted.tombstone == true || persisted.sourceId != source.sourceId ||
      persisted.workspaceId != job.workspaceId || persisted.sourceDefinitionId != source.definitionId ||
      catalogue.inlinedConfiguration(persisted, stored) != source.configuration
    ) {
      throw CredentialBindingRejectedException("The managed source configuration changed. Start a new sync.")
    }
    val selection =
      catalogue.verifyJobSelection(
        stored,
        persisted,
        version,
        sourceImage,
        pinSourceConfiguration = true,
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
      connectionId = if (replication) context.path("connectionId").textValue()?.let(UUID::fromString) else null,
      destinationId = if (replication) context.path("destinationId").textValue()?.let(UUID::fromString) else null,
      workspaceId = context.path("workspaceId").textValue()?.let(UUID::fromString),
      launcher = launcherConfig,
      runtimeImage = launcherConfig.path("credentialRuntimeImage").textValue(),
      // Unknown counts as custom, so a missing value cannot open access.
      isCustomConnector = launcherConfig.path("isCustomConnector").asBoolean(true),
    )
}
