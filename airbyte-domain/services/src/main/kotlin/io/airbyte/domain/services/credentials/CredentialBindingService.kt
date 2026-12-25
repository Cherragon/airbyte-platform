/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.TextNode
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
    if (bindings.isEmpty()) return configuration

    if (!config.enabled) {
      throw CredentialBindingRejectedException("Connected accounts are not enabled on this Airbyte instance.")
    }
    if (isCustomConnector) {
      throw CredentialBindingRejectedException("Custom connectors cannot use connected accounts.")
    }
    val account =
      workspaceMappings.find(workspaceId)
        ?: throw CredentialBindingRejectedException("This workspace is not linked to the account service.")

    return bindings.fold(configuration) { current, binding ->
      val profile = profileFor(binding, sourceDefinitionId)
      apply(profile, describe(account, binding, profile), current)
    }
  }

  private fun profileFor(
    binding: CredentialBindingRequest,
    sourceDefinitionId: UUID,
  ): CredentialProfile =
    catalogue.find(binding.profileId)?.takeIf { it.sourceDefinitionId == sourceDefinitionId }
      ?: throw CredentialBindingRejectedException("This connector does not support the credential profile ${binding.profileId}.")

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
    if (description.provider != profile.provider || description.kind != profile.kind) {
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
      values[JsonPointer.compile(field)] = TextNode.valueOf(value)
    }
    profile.secretFields.forEach { (field, part) ->
      values[JsonPointer.compile(field)] = AccountCredentialReference(description.bindingId, profile.id, part).toConfigNode()
    }
    return AccountCredentialReferences.replace(configuration, values)
  }
}
