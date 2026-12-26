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
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialProfile
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.micronaut.context.annotation.Context
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat
import java.util.UUID

/** The connectors that can use connected accounts, and how. A bad catalogue stops startup. */
@Context
class CredentialProfileCatalogue(
  config: AirbyteCredentialAuthorityConfig,
) {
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

  /** The image that runs connectors which renew tokens, or null if this Airbyte has none. */
  val runtimeImage: String? = config.runtimeImage.ifBlank { null }

  /** The image to run a source's manifest on, or null if the source runs on its own image as usual. */
  fun runtimeImageFor(configuration: JsonNode?): String? =
    runtimeImage.takeIf {
      AccountCredentialReferences.find(configuration).values.any { find(it.profileId)?.mode == CredentialDeliveryMode.RENEWABLE_TOKEN }
    }

  /**
   * Snapshot only non-secret selection inputs. The image selected here cannot be replaced by
   * a new runtime default when a queued job starts or retries.
   */
  fun jobSelection(
    source: SourceConnection,
    version: ActorDefinitionVersion,
    sourceImage: String,
  ): JsonNode? {
    val references = AccountCredentialReferences.find(source.configuration)
    if (references.isEmpty()) return null
    val approved = references.values.map { reference ->
      find(reference.profileId)?.takeIf { it.sourceDefinitionId == source.sourceDefinitionId }
        ?: throw CredentialBindingRejectedException("A connected account profile is no longer approved for this source.")
    }
    val renewable =
      references.values
        .filter { find(it.profileId)?.mode == CredentialDeliveryMode.RENEWABLE_TOKEN }
        .map { it.bindingId to it.profileId }
        .toSet()
    if (renewable.size > 1) throw CredentialBindingRejectedException("Only one renewable credential per source is supported.")
    val runtime =
      if (renewable.isEmpty()) {
        null
      } else {
        runtimeImage ?: throw CredentialBindingRejectedException("No shared runtime is configured for this connected account.")
      }
    return Jsons.jsonNode(
      mapOf(
        "version" to 1,
        "sourceId" to source.sourceId.toString(),
        "workspaceId" to source.workspaceId.toString(),
        "definitionId" to source.sourceDefinitionId.toString(),
        "definitionVersionId" to version.versionId.toString(),
        "sourceImage" to sourceImage,
        "runtimeImage" to runtime,
        "references" to references.mapKeys { it.key.toString() }.mapValues { it.value.coordinate },
        "profileRevisions" to approved.distinctBy { it.id }.associate { profile ->
          profile.id to HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Jsons.serialize(profile).toByteArray(Charsets.UTF_8)))
        },
      ),
    )
  }

  /** Reject rebindings, version changes, profile changes and removed approvals rather than silently replacing them. */
  fun jobRuntime(
    stored: Any?,
    source: SourceConnection,
    version: ActorDefinitionVersion,
    sourceImage: String,
  ): String? {
    val current = jobSelection(source, version, sourceImage)
    val previous = stored?.let { Jsons.jsonNode(it) }
    if (current != previous) {
      throw CredentialBindingRejectedException("The connected account or runtime selection changed. Start a new sync.")
    }
    return previous?.path("runtimeImage")?.textValue()
  }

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
      require(profile.materialFieldTypes.keys.all { it in profile.secretFields }) {
        "Credential profile ${profile.id} defines a material type for a field it does not supply"
      }
      require(profile.materialFieldTypes.isEmpty() || profile.mode == CredentialDeliveryMode.MATERIAL) {
        "Credential profile ${profile.id} defines material types for a token credential"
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
