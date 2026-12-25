/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.models.credentials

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
  /** The authority's credential kind, such as `username_password` or `oauth`. */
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
  /** Fields filled from the account's non-secret details, mapped to the name of the detail. */
  val detailFields: Map<String, String> = emptyMap(),
  /**
   * The Cherragon-built image that can renew tokens. Required for [CredentialDeliveryMode.RENEWABLE_TOKEN],
   * and used only for sources that use this profile. Every other source keeps its own image.
   */
  val image: String? = null,
)
