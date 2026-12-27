/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReference
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialMaterialType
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
    return applyDelegated(sourceDefinitionId, isCustomConnector, persisted, configuration, bindings)
  }

  private fun applyDelegated(
    definitionId: UUID,
    isCustomConnector: Boolean,
    persisted: JsonNode?,
    configuration: JsonNode,
    bindings: List<CredentialBindingRequest>,
  ): JsonNode {
    if (bindings.isEmpty() && AccountCredentialReferences.find(configuration).isEmpty() &&
      persisted?.has(AccountCredentialReferences.ADMISSION_CONTEXT) != true &&
      !configuration.has(AccountCredentialReferences.ADMISSION_CONTEXT)
    ) {
      return configuration
    }
    if (!config.enabled) {
      throw CredentialBindingRejectedException("Delegated credential admission is not configured.")
    }
    if (persisted != null) {
      // A connection owner provisions a new source for a changed binding or configuration. An
      // editor or connector config-update message must not redirect a saved connection's secrets.
      if (!persisted.has(AccountCredentialReferences.ADMISSION_CONTEXT)) {
        throw CredentialBindingRejectedException("Create a new source for delegated credential admission.")
      }
      val normalized =
        configuration.deepCopy<ObjectNode>().also {
          if (!it.has(AccountCredentialReferences.ADMISSION_CONTEXT)) {
            it.set<JsonNode>(AccountCredentialReferences.ADMISSION_CONTEXT, persisted.path(AccountCredentialReferences.ADMISSION_CONTEXT))
          }
        }
      val savedBindings =
        AccountCredentialReferences
          .find(persisted)
          .values
          .map { CredentialBindingRequest(it.bindingId, it.profileId) }
          .toSet()
      if (normalized != persisted ||
        (bindings.isNotEmpty() && (bindings.size != savedBindings.size || bindings.toSet() != savedBindings))
      ) {
        throw CredentialBindingRejectedException("A delegated source cannot be reconfigured. Provision an authorized new source.")
      }
      return persisted
    }
    if (bindings.isEmpty() || isCustomConnector || !configuration.isObject) {
      throw CredentialBindingRejectedException("Delegated credential admission requires a published source and explicit credential bindings.")
    }
    val correlation = CredentialAdmissionContext.read(configuration)
    correlation.validate(definitionId, bindings.map { it.bindingId })
    if (correlation.expectedMaterial.isNotEmpty() || bindings.map { it.profileId }.distinct().size != bindings.size) {
      throw CredentialBindingRejectedException("Invalid credential binding metadata.")
    }
    val profiles = bindings.map { profileFor(it, definitionId) }
    if (profiles.count { it.mode == CredentialDeliveryMode.RENEWABLE_TOKEN } > 1) {
      throw CredentialBindingRejectedException("Only one renewable credential per source is supported.")
    }
    profiles.forEachIndexed { index, profile ->
      val paths = profile.secretFields.keys + profile.detailFields.keys + profile.constantFields.keys + profile.resetFields
      val others = profiles.drop(index + 1).flatMap { it.secretFields.keys + it.detailFields.keys + it.constantFields.keys + it.resetFields }
      if (paths.any { path -> others.any { it == path || it.startsWith("$path/") || path.startsWith("$it/") } }) {
        throw CredentialBindingRejectedException("Overlapping credential profiles are not supported.")
      }
    }

    val checks = mutableMapOf<String, Map<String, JsonNode>>()
    val updated =
      bindings.zip(profiles).fold(configuration) { current, (binding, profile) ->
        // Account owns material, not the public endpoint. The connection owner supplied these
        // values; the delegated authority will verify the actual persisted workload before vends.
        profile.detailFields.forEach { (field, detail) ->
          val value = current.at(field)
          if (value.isMissingNode || value.isNull || !isUsable(detail, value)) {
            throw CredentialBindingRejectedException("A required public connector configuration field is invalid.")
          }
        }
        checks[profile.id] =
          profile.expectedMaterialFields.entries.associate { (field, part) ->
            val value = current.at(field)
            if (!value.isTextual || value.asText().isBlank()) {
              throw CredentialBindingRejectedException("A required public credential identity field is invalid.")
            }
            part to value
          }
        val values = linkedMapOf<JsonPointer, JsonNode>()
        profile.resetFields.forEach { values[JsonPointer.compile(it)] = Jsons.emptyObject() }
        profile.constantFields.forEach { (field, value) -> values[JsonPointer.compile(field)] = Jsons.jsonNode(value) }
        profile.secretFields.forEach { (field, part) ->
          values[JsonPointer.compile(field)] = AccountCredentialReference(binding.bindingId, profile.id, part).toConfigNode()
        }
        AccountCredentialReferences.replace(current, values)
      }
    checkAllowedValues(updated)
    return updated.deepCopy<ObjectNode>().also {
      it.set<JsonNode>(
        AccountCredentialReferences.ADMISSION_CONTEXT,
        correlation
          .copy(
            expectedMaterial =
              checks.filterValues { parts ->
                parts.isNotEmpty()
              },
          ).toNode(),
      )
    }
  }

  /**
   * Validates the connector schema without resolving secrets. Only approved object references
   * receive synthetic validation values; the stored config and API readback retain their references
   * and ordinary masks respectively.
   */
  fun configurationForValidation(
    definitionId: UUID,
    configuration: JsonNode,
    masked: JsonNode,
  ): JsonNode {
    val profiles = mutableMapOf<String, CredentialProfile>()
    val replacements =
      buildMap {
        AccountCredentialReferences.find(configuration).forEach { (pointer, reference) ->
          val profile =
            profiles.getOrPut(reference.profileId) {
              profileFor(CredentialBindingRequest(reference.bindingId, reference.profileId), definitionId)
            }
          val field = pointer.toString()
          if (profile.secretFields[field] != reference.part) {
            throw CredentialBindingRejectedException("Credential field does not match the approved profile.")
          }
          if (profile.materialFieldTypes[field] == CredentialMaterialType.OBJECT) {
            val value =
              profile.materialValidationValues[field]
                ?: throw CredentialBindingRejectedException("No object validation value is approved for the credential field.")
            put(pointer, value.deepCopy<JsonNode>())
          }
        }
      }
    return AccountCredentialReferences.replace(masked, replacements)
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
