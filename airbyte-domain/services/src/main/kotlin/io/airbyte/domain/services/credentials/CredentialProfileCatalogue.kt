/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.airbyte.commons.json.Jsons
import io.airbyte.config.ActorDefinitionVersion
import io.airbyte.config.SourceConnection
import io.airbyte.config.secrets.AccountCredentialReference
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.config.secrets.ConfigWithSecretReferences
import io.airbyte.config.secrets.toInlined
import io.airbyte.data.services.ManagedRuntimeInventory
import io.airbyte.domain.models.ActorId
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialMaterialType
import io.airbyte.domain.models.credentials.CredentialProfile
import io.airbyte.domain.services.secrets.SecretReferenceService
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.micronaut.context.BeanProvider
import io.micronaut.context.annotation.Context
import jakarta.inject.Inject
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

/**
 * The connectors that can use connected accounts, and how. A bad catalogue stops startup.
 *
 * Every service on this classpath creates it, and some of them, such as the container orchestrator,
 * have no database. So what needs a database is only created when it is used.
 */
@Context
class CredentialProfileCatalogue
  @Inject
  constructor(
    config: AirbyteCredentialAuthorityConfig,
    inventoryProvider: BeanProvider<ManagedRuntimeInventory>?,
    secretReferencesProvider: BeanProvider<SecretReferenceService>?,
  ) {
    constructor(
      config: AirbyteCredentialAuthorityConfig,
      inventory: ManagedRuntimeInventory? = null,
      secretReferences: SecretReferenceService? = null,
    ) : this(config, inventory?.let { BeanProvider { it } }, secretReferences?.let { BeanProvider { it } })

    private val inventory: ManagedRuntimeInventory? by lazy { inventoryProvider?.get() }
    private val secretReferences: SecretReferenceService? by lazy { secretReferencesProvider?.get() }

    init {
      // Reads the approvals now, so that bad ones also stop startup.
      if (config.enabled) inventory
    }

    private val profiles: Map<String, CredentialProfile> =
      if (!config.enabled) {
        emptyMap()
      } else {
        parse(
          if (config.profilesFile.isBlank()) {
            checkNotNull(javaClass.getResource(BUNDLED_CATALOGUE)) { "Missing $BUNDLED_CATALOGUE" }.readText()
          } else {
            Files.readString(Path.of(config.profilesFile))
          },
        ).associateBy { it.id }
      }

    fun find(profileId: String): CredentialProfile? = profiles[profileId]

    fun supportsProfile(
      definitionId: UUID,
      profileId: String,
    ): Boolean =
      find(profileId)?.let {
        it.sourceDefinitionId == definitionId &&
          inventory?.hasProfile(definitionId, profileId, profileDigest(it)) == true
      } == true

    private fun profileDigest(profile: CredentialProfile): String = ManagedRuntimeInventory.digest(Jsons.jsonNode(profile))

    private fun persistedConfiguration(source: SourceConnection): ConfigWithSecretReferences =
      (secretReferences ?: rejected("Source secret reference resolution is unavailable.")).getConfigWithSecretReferences(
        ActorId(source.sourceId),
        source.configuration.deepCopy<JsonNode>(),
        WorkspaceId(source.workspaceId),
      )

    /** Resolve and check the exact coordinates used by the payload, from one reference read. */
    fun inlinedConfiguration(
      source: SourceConnection,
      selection: JsonNode,
    ): JsonNode {
      val resolved = persistedConfiguration(source)
      if (Jsons.jsonNode(secretCoordinates(resolved)) != selection.path("secretCoordinates")) {
        rejected("The source secret references changed. Start a new sync.")
      }
      val inlined = resolved.toInlined().value

      fun unresolved(node: JsonNode): Boolean =
        (node.isObject && node.has("_secret_reference_id") && !node.has("_secret")) ||
          ((node.isObject || node.isArray) && node.any(::unresolved))
      if (unresolved(inlined)) rejected("A source secret reference could not be resolved.")
      return inlined
    }

    fun verifyExecutableConfiguration(
      selection: JsonNode,
      configuration: JsonNode,
    ): JsonNode {
      val builderPin = selection.path("builderPin")
      if (builderPin.isObject &&
        (
          !configuration.path("__injected_declarative_manifest").isObject ||
            ManagedRuntimeInventory.digest(configuration.path("__injected_declarative_manifest")) != builderPin.path("manifestSha256").textValue() ||
            listOf("__injected_components_py", "__injected_components_py_checksums").any(configuration::has)
        )
      ) {
        rejected("The builder manifest does not match the approved executable.")
      }
      return configuration
    }

    private fun secretCoordinates(resolved: ConfigWithSecretReferences) =
      resolved.referencedSecrets.mapValues { (_, reference) ->
        mapOf(
          "coordinate" to reference.secretCoordinate.fullCoordinate,
          "storageId" to reference.secretStorageId?.toString(),
          "referenceId" to reference.secretReferenceId?.toString(),
        )
      }

    private fun configurationIdentity(
      source: SourceConnection,
      pin: Boolean,
    ): Map<String, Any> {
      if (!pin) return emptyMap()
      if (source.sourceId == null || source.workspaceId == null || source.tombstone == true) rejected("Missing active source identity.")
      val revision =
        source.additionalProperties["configurationRevision"] as? String
          ?: rejected("Missing persisted source configuration revision. Start a new sync.")
      try {
        UUID.fromString(revision)
      } catch (_: IllegalArgumentException) {
        rejected("Invalid persisted source configuration revision.")
      }
      return mapOf("configurationRevision" to revision, "secretCoordinates" to secretCoordinates(persistedConfiguration(source)))
    }

    /**
     * Capture release and reference identity without hashing or storing raw configuration.
     * The inventory is independent of upstream connector discovery and mutable defaults.
     */
    fun jobSelection(
      source: SourceConnection,
      version: ActorDefinitionVersion,
      sourceImage: String,
      pinSourceConfiguration: Boolean = false,
    ): JsonNode? {
      val references = AccountCredentialReferences.find(source.configuration)
      val builderPin = version.additionalProperties["managedRuntimePin"]?.let { Jsons.jsonNode(it) }
      if (builderPin != null) {
        if (source.workspaceId == null || version.versionId == null ||
          source.sourceDefinitionId != version.actorDefinitionId
        ) {
          rejected("Builder release identity is incomplete.")
        }
        if (references.isNotEmpty()) rejected("Managed builder credential admission is not enabled.")
        if (listOf("__injected_components_py", "__injected_components_py_checksums").any(source.configuration::has)) {
          rejected("Managed builder custom components are not approved.")
        }
        val approval =
          inventory?.document?.builder?.singleOrNull {
            it.approvalId == builderPin.path("approvalId").textValue() && it.workspaceId == source.workspaceId
          } ?: rejected("The builder release is not approved for this workspace.")
        val runtime = inventory?.runtime(approval.runtimeReleaseId) ?: rejected("The builder runtime is no longer approved.")
        if (runtime.image() != sourceImage || sourceImage != builderPin.path("image").textValue() ||
          approval.runtimeReleaseId != builderPin.path("runtimeReleaseId").textValue() ||
          approval.manifestSha256 != builderPin.path("manifestSha256").textValue() ||
          approval.specSha256 != builderPin.path("specSha256").textValue() ||
          approval.specSha256 != ManagedRuntimeInventory.digest(Jsons.jsonNode(version.spec))
        ) {
          rejected("The managed builder release does not match its approval.")
        }
        return Jsons.jsonNode(
          mapOf(
            "version" to 3,
            "sourceId" to source.sourceId?.toString(),
            "workspaceId" to source.workspaceId.toString(),
            "definitionId" to source.sourceDefinitionId.toString(),
            "definitionVersionId" to version.versionId.toString(),
            "pinnedSourceImage" to sourceImage,
            "builderPin" to builderPin,
          ) + configurationIdentity(source, pinSourceConfiguration),
        )
      }
      if (references.isEmpty()) return null
      val definitionId = source.sourceDefinitionId ?: rejected("Missing source definition identity.")
      if (version.actorDefinitionId != definitionId || version.versionId == null || source.workspaceId == null) {
        rejected("Source release identity is incomplete.")
      }
      val profiles =
        references.values.map { it.profileId }.distinct().map { id ->
          find(id)?.takeIf { it.sourceDefinitionId == definitionId }
            ?: rejected("A connected account profile is no longer approved for this source.")
        }
      val required = references.values.map { it.bindingId to it.profileId }.toSet()
      for ((bindingId, profileId) in required) {
        val profile = checkNotNull(find(profileId))
        val fields =
          references
            .filterValues { it.bindingId == bindingId && it.profileId == profileId }
            .mapKeys { it.key.toString() }
            .mapValues { it.value.part }
        if (fields != profile.secretFields) rejected("The source credential does not match the approved configuration fields.")
      }
      val renewable = required.filter { (_, profileId) -> find(profileId)?.mode == CredentialDeliveryMode.RENEWABLE_TOKEN }
      if (renewable.size > 1) rejected("Only one renewable credential per source is supported.")
      val specHash = ManagedRuntimeInventory.digest(Jsons.jsonNode(version.spec))
      val approvals =
        profiles.associate { profile ->
          val approval =
            inventory?.connector(definitionId, sourceImage, profile.id)
              ?: rejected("No exact connector release is approved for this connected account.")
          if (approval.profileSha256 != profileDigest(profile)) rejected("Credential profile changed from the approved release.")
          if (approval.specSha256 != specHash) rejected("Connector specification changed from the approved release.")
          if ((profile.mode == CredentialDeliveryMode.RENEWABLE_TOKEN) != (approval.runtimeReleaseId != null)) {
            rejected("The credential mode does not match the approved executable release.")
          }
          profile.id to approval
        }
      val pinnedSource =
        approvals.values
          .map { it.pinnedSource() }
          .distinct()
          .singleOrNull()
          ?: rejected("Connected accounts disagree on the exact connector image.")
      val tokenApproval = renewable.singleOrNull()?.let { approvals.getValue(it.second) }
      val runtime =
        tokenApproval?.runtimeReleaseId?.let {
          inventory?.runtime(it) ?: rejected("The approved runtime release is not registered.")
        }
      if (runtime != null &&
        listOf("__injected_declarative_manifest", "__injected_components_py", "__injected_components_py_checksums").any(source.configuration::has)
      ) {
        rejected("Managed published connectors cannot substitute a manifest.")
      }
      return Jsons.jsonNode(
        mapOf(
          "version" to 3,
          "sourceId" to source.sourceId?.toString(),
          "workspaceId" to source.workspaceId.toString(),
          "definitionId" to definitionId.toString(),
          "definitionVersionId" to version.versionId.toString(),
          "sourceImage" to sourceImage,
          "pinnedSourceImage" to pinnedSource,
          "specSha256" to specHash,
          "runtimeImage" to runtime?.image(),
          "runtimeReleaseId" to runtime?.releaseId,
          "runtimeVersion" to runtime?.version,
          "manifestSha256" to tokenApproval?.manifestSha256,
          "authenticators" to tokenApproval?.authenticators,
          "references" to references.mapKeys { it.key.toString() }.mapValues { it.value.coordinate },
          "approvals" to approvals.mapValues { it.value.approvalId },
          "profileRevisions" to profiles.associate { it.id to profileDigest(it) },
          "credentialAdmission" to source.configuration.get(AccountCredentialReferences.ADMISSION_CONTEXT),
        ) + configurationIdentity(source, pinSourceConfiguration || source.configuration.has(AccountCredentialReferences.ADMISSION_CONTEXT)),
      )
    }

    /** Reject changes and removed approvals; a retry never silently adopts a new release. */
    fun verifyJobSelection(
      stored: Any?,
      source: SourceConnection,
      version: ActorDefinitionVersion,
      sourceImage: String,
      pinSourceConfiguration: Boolean = false,
    ): JsonNode? {
      val current = jobSelection(source, version, sourceImage, pinSourceConfiguration)
      val previous = stored?.let { Jsons.jsonNode(it) }
      if (current != previous) rejected("The connected account or runtime selection changed. Start a new sync.")
      return previous
    }

    private fun rejected(message: String): Nothing = throw CredentialBindingRejectedException(message)

    companion object {
      const val JOB_SELECTION = "managedCredentialSelection"
      const val BUNDLED_CATALOGUE = "/credential-profiles.yaml"

      private val mapper = ObjectMapper(YAMLFactory()).registerKotlinModule().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

      fun parse(yaml: String): List<CredentialProfile> {
        val profiles: List<CredentialProfile> = mapper.readValue(yaml)
        profiles.forEach(::validate)
        val repeated = profiles.groupBy { it.id }.filterValues { it.size > 1 }.keys
        require(repeated.isEmpty()) { "Credential profiles are defined more than once: $repeated" }
        return profiles
      }

      private fun validate(profile: CredentialProfile) {
        require(profile.secretFields.isNotEmpty()) { "Credential profile ${profile.id} has no secret fields" }
        require(profile.expectedMaterialFields.all { (field, part) -> profile.secretFields[field] == part }) {
          "Credential profile ${profile.id} checks a material field it does not supply"
        }
        require(profile.expectedMaterialFields.isEmpty() || profile.mode == CredentialDeliveryMode.MATERIAL) {
          "Only material profiles may compare public material values."
        }
        require(profile.materialFieldTypes.keys.all { it in profile.secretFields }) {
          "Credential profile ${profile.id} defines a material type for a field it does not supply"
        }
        require(profile.materialFieldTypes.isEmpty() || profile.mode == CredentialDeliveryMode.MATERIAL) {
          "Credential profile ${profile.id} defines material types for a token credential"
        }
        val objectFields = profile.materialFieldTypes.filterValues { it == CredentialMaterialType.OBJECT }.keys
        require(profile.materialValidationValues.keys == objectFields) {
          "Credential profile ${profile.id} must define exactly one nonsecret validation value for each object field"
        }
        require(profile.materialValidationValues.values.all { it.isObject && AccountCredentialReferences.findInUserInput(it).isEmpty() }) {
          "Credential profile ${profile.id} has an invalid object validation value"
        }
        profile.secretFields.values.forEach { part ->
          val coordinate = AccountCredentialReference(UUID(0, 0), profile.id, part).coordinate
          requireNotNull(AccountCredentialReference.parse(coordinate)) { "Credential profile ${profile.id} has an invalid ID or part: $part" }
        }
        (profile.resetFields + profile.constantFields.keys + profile.secretFields.keys + profile.detailFields.keys + profile.allowedValues.keys)
          .forEach {
            require(it.startsWith("/")) { "Credential profile ${profile.id} has a field that is not a JSON pointer: $it" }
            JsonPointer.compile(it)
          }
      }
    }
  }
