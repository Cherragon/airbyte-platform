/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReference
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import io.airbyte.domain.models.credentials.CredentialProfile
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import jakarta.inject.Singleton
import java.util.UUID

private val HOST = Regex("^[A-Za-z0-9._:\\[\\]-]+$")

/** Puts references to connected accounts into source configs, after checking that each is allowed. */
@Singleton
class CredentialBindingService(
  private val config: AirbyteCredentialAuthorityConfig,
  private val catalogue: CredentialProfileCatalogue,
  private val workspaceMappings: AccountWorkspaceMappingService,
  private val authority: CredentialAuthority,
) {
  /**
   * Returns the source config to use, with a reference in every field the bindings fill.
   *
   * References already on the saved source are kept when the caller sends their mask back. Any other
   * reference in [incoming] is refused, so [bindings] is the only way to add one.
   *
   * @param persisted the saved config, or null for a source that does not exist yet
   */
  fun applyBindings(
    workspaceId: WorkspaceId,
    sourceDefinitionId: UUID,
    isCustomConnector: Boolean,
    persisted: JsonNode?,
    incoming: JsonNode,
    bindings: List<CredentialBindingRequest>,
  ): JsonNode {
    val configuration = AccountCredentialReferences.restoreUnchanged(persisted, incoming)
    val known = AccountCredentialReferences.find(persisted)
    AccountCredentialReferences.findInUserInput(configuration).forEach { (pointer, reference) ->
      if (known[pointer] != reference) {
        throw CredentialBindingRejectedException("Choose a connected account with credentialBindings. The reference at $pointer is not accepted.")
      }
    }
    if (bindings.isEmpty()) return checkConnectionFields(persisted, dropUnusedLogins(configuration))

    if (!config.enabled) {
      throw CredentialBindingRejectedException("Connected accounts are not enabled on this Airbyte instance.")
    }
    if (isCustomConnector) {
      throw CredentialBindingRejectedException("Custom connectors cannot use connected accounts.")
    }
    val account =
      workspaceMappings.find(workspaceId)
        ?: throw CredentialBindingRejectedException("This workspace is not linked to the account service.")

    val requestedProfiles = bindings.map { profileFor(it, sourceDefinitionId) }
    if (bindings.map { it.profileId }.distinct().size != bindings.size) throw CredentialBindingRejectedException("Duplicate credential profiles.")
    requestedProfiles.forEachIndexed { index, profile ->
      val paths = profile.secretFields.keys + profile.detailFields.keys + profile.constantFields.keys + profile.resetFields
      val others = requestedProfiles.drop(index + 1).flatMap { it.secretFields.keys + it.detailFields.keys + it.constantFields.keys + it.resetFields }
      if (paths.any { path -> others.any { it == path || it.startsWith("$path/") || path.startsWith("$it/") } }) {
        throw CredentialBindingRejectedException("Overlapping credential profiles are not supported.")
      }
    }
    return bindings
      .fold(configuration) { current, binding ->
        val profile = profileFor(binding, sourceDefinitionId)
        apply(profile, describe(account, binding, profile), current)
      }.also { updated ->
        profilesIn(updated).filter { it.id !in bindings.map { binding -> binding.profileId } }.forEach { profile ->
          profile.detailFields.keys.forEach { field ->
            if (persisted == null || updated.at(field) != persisted.at(field)) {
              throw CredentialBindingRejectedException("The connected account sets $field, so it cannot be changed here.")
            }
          }
        }
        checkAllowedValues(updated)
      }
  }

  /**
   * Removes the references of an account whose login option is no longer the chosen one. A partial
   * update merges the new option into the saved one, which leaves them behind.
   */
  private fun dropUnusedLogins(configuration: JsonNode): JsonNode {
    val unused =
      AccountCredentialReferences.find(configuration).filterValues { reference ->
        catalogue
          .find(reference.profileId)
          ?.constantFields
          .orEmpty()
          .any { (field, value) -> configuration.at(field) != Jsons.jsonNode(value) }
      }
    return AccountCredentialReferences.remove(configuration, unused.keys)
  }

  /**
   * Refuses a config that keeps an account's secret but would send it somewhere else. Whoever edits a
   * source may not be allowed to see the secret.
   */
  private fun checkConnectionFields(
    persisted: JsonNode?,
    configuration: JsonNode,
  ): JsonNode {
    profilesIn(configuration).flatMap { it.detailFields.keys }.forEach { field ->
      if (persisted == null || persisted.at(field) != configuration.at(field)) {
        throw CredentialBindingRejectedException("The connected account sets $field, so it cannot be changed here.")
      }
    }
    checkAllowedValues(configuration)
    return configuration
  }

  private fun checkAllowedValues(configuration: JsonNode) {
    profilesIn(configuration).firstNotNullOfOrNull { it.disallowedField(configuration) }?.let { field ->
      throw CredentialBindingRejectedException("$field cannot be set to this value while the source uses a connected account.")
    }
  }

  private fun profilesIn(configuration: JsonNode): List<CredentialProfile> =
    AccountCredentialReferences
      .find(configuration)
      .values
      .map { it.profileId }
      .distinct()
      .mapNotNull(catalogue::find)

  private fun profileFor(
    binding: CredentialBindingRequest,
    sourceDefinitionId: UUID,
  ): CredentialProfile {
    val profile =
      catalogue.find(binding.profileId)?.takeIf { it.sourceDefinitionId == sourceDefinitionId }
        ?: throw CredentialBindingRejectedException("This connector does not support the credential profile ${binding.profileId}.")
    if (!catalogue.supportsProfile(sourceDefinitionId, profile.id)) {
      throw CredentialBindingRejectedException("No exact connector release is approved for this connected account.")
    }
    return profile
  }

  private fun describe(
    account: AccountWorkspace,
    binding: CredentialBindingRequest,
    profile: CredentialProfile,
  ): CredentialBindingDescription {
    val description =
      authority.describe(account, binding.bindingId)
        ?: throw CredentialBindingRejectedException("Connected account ${binding.bindingId} was not found.")
    if (!description.active) {
      throw CredentialBindingRejectedException("Connected account ${description.name} must be reconnected.")
    }
    if (!profile.matches(description)) {
      throw CredentialBindingRejectedException("Connected account ${description.name} cannot be used with this connector.")
    }
    val missingScopes = profile.requiredScopes - description.scopes
    if (missingScopes.isNotEmpty()) {
      throw CredentialBindingRejectedException(
        "Connected account ${description.name} must be reconnected with these scopes: ${missingScopes.sorted().joinToString()}.",
      )
    }
    val missingParts = profile.secretFields.values.toSet() - description.parts
    if (missingParts.isNotEmpty()) {
      throw CredentialBindingRejectedException("Connected account ${description.name} is missing: ${missingParts.sorted().joinToString()}.")
    }
    return description
  }

  private fun apply(
    profile: CredentialProfile,
    description: CredentialBindingDescription,
    configuration: JsonNode,
  ): JsonNode {
    val values = linkedMapOf<JsonPointer, JsonNode>()
    profile.resetFields.forEach { values[JsonPointer.compile(it)] = Jsons.emptyObject() }
    profile.constantFields.forEach { (field, value) -> values[JsonPointer.compile(field)] = Jsons.jsonNode(value) }
    profile.detailFields.forEach { (field, detail) ->
      val value =
        description.details[detail]
          ?: throw CredentialBindingRejectedException("Connected account ${description.name} does not provide $detail.")
      if (!isUsable(detail, value)) throw CredentialBindingRejectedException("Connected account ${description.name} has an unusable $detail.")
      values[JsonPointer.compile(field)] = value
    }
    profile.secretFields.forEach { (field, part) ->
      values[JsonPointer.compile(field)] = AccountCredentialReference(description.bindingId, profile.id, part).toConfigNode()
    }
    return AccountCredentialReferences.replace(configuration, values)
  }

  private fun isUsable(
    detail: String,
    value: JsonNode,
  ): Boolean =
    when (detail) {
      // Connectors put the host into a connection address, where other characters could add settings.
      "host" -> value.isTextual && HOST.matches(value.textValue())
      "port" -> value.isIntegralNumber && value.canConvertToInt() && value.intValue() in 1..65535
      else -> value.isValueNode && !value.isNull
    }
}
