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
import io.airbyte.config.secrets.AccountCredentialReference
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialProfile
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.micronaut.context.annotation.Context
import java.nio.file.Files
import java.nio.file.Path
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

  companion object {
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
