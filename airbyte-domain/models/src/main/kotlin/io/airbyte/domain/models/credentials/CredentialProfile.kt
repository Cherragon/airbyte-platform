/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.models.credentials

import com.fasterxml.jackson.databind.JsonNode
import java.util.UUID

/**
 * Describes how one connector consumes one kind of credential.
 *
 * Field locations are JSON pointers into the connector config, such as `/credentials/client_id`.
 */
data class CredentialProfile(
  /** Stable name that saved sources refer to, such as `gmail.oauth`. */
  val id: String,
  val sourceDefinitionId: UUID,
  /** The authority's provider name. A connected account of another provider is refused. */
  val provider: String,
  /** The authority's credential kind, such as `username_password` or `bearer_token`. */
  val kind: String,
  val mode: CredentialDeliveryMode,
  /** Scopes the connected account must have. Extra scopes are allowed. */
  val requiredScopes: Set<String> = emptySet(),
  /** Objects emptied first, so a previously chosen login leaves nothing behind. */
  val resetFields: List<String> = emptyList(),
  /** Fields set to a fixed value, such as the option that selects this login. */
  val constantFields: Map<String, Any> = emptyMap(),
  /** Fields that receive the credential, mapped to the part each one takes. */
  val secretFields: Map<String, String>,
  /**
   * Fields filled from the account's non-secret details, mapped to the name of the detail. They stay
   * as the account has them for as long as the source uses it.
   */
  val detailFields: Map<String, String> = emptyMap(),
  /**
   * The only values some other fields may have. For fields that could send the secret somewhere the
   * account does not name, such as a tunnel.
   */
  val allowedValues: Map<String, Set<String>> = emptyMap(),
  /** Expected JSON representation by secret field; omitted fields require nonblank strings. */
  val materialFieldTypes: Map<String, CredentialMaterialType> = emptyMap(),
  /** Public configuration values to compare against resolved material before starting a delegated job. */
  val expectedMaterialFields: Map<String, String> = emptyMap(),
) {
  /** Whether an account is of the provider and kind that this describes, and is delivered in this way. */
  fun matches(account: CredentialBindingDescription): Boolean =
    account.provider == provider && account.kind == kind && account.issuesTokens == (mode != CredentialDeliveryMode.MATERIAL)

  /** Returns a field that has a value outside [allowedValues], or null. A field that is not set is fine. */
  fun disallowedField(configuration: JsonNode): String? =
    allowedValues.entries
      .firstOrNull { (field, allowed) ->
        val value = configuration.at(field)
        !value.isMissingNode && !value.isNull && (!value.isValueNode || value.asText() !in allowed)
      }?.key
}

enum class CredentialMaterialType {
  STRING,
  JSON_STRING,
  OBJECT,
  ARRAY,
  INTEGER,
  NUMBER,
  BOOLEAN,
}
