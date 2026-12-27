/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workload.api.domain

import com.fasterxml.jackson.databind.JsonNode
import io.swagger.v3.oas.annotations.media.Schema
import java.time.OffsetDateTime
import java.util.UUID

/** Where to collect credentials, and the temporary access opened for each. */
data class WorkloadCredentialsOpenResponse(
  @Schema(required = true)
  var authorityUrl: String = "",
  /** PEM certificates to trust at the authority. Null means the usual public ones. */
  var caCertificate: String? = null,
  @Schema(required = true)
  var allowHttp: Boolean = false,
  @Schema(required = true)
  var attempts: List<WorkloadCredentialAttempt> = emptyList(),
)

data class WorkloadCredentialAttempt(
  @Schema(required = true)
  var attemptId: UUID = UUID(0, 0),
  @Schema(required = true)
  var bindingId: UUID = UUID(0, 0),
  @Schema(required = true)
  var profileId: String = "",
  @Schema(required = true)
  var mode: WorkloadCredentialMode = WorkloadCredentialMode.MATERIAL,
  @Schema(required = true)
  var tenantId: UUID = UUID(0, 0),
  @Schema(required = true)
  var accountWorkspaceId: UUID = UUID(0, 0),
  @Schema(required = true)
  var expiresAt: OffsetDateTime = OffsetDateTime.MIN,
  /** The latest the job can still be running. */
  @Schema(required = true)
  var jobEndsBy: OffsetDateTime = OffsetDateTime.MIN,
  /** Platform-approved JSON representation by connector configuration pointer. */
  var materialFieldTypes: Map<String, String> = emptyMap(),
  var scope: JsonNode? = null,
  var expectedMaterial: Map<String, JsonNode> = emptyMap(),
  /** Platform-approved Account resolve representation, never chosen by the connector. */
  var materialValueFormat: WorkloadCredentialValueFormat = WorkloadCredentialValueFormat.NATIVE,
)

enum class WorkloadCredentialValueFormat {
  NATIVE,
  JSON_OBJECT,
}

enum class WorkloadCredentialMode {
  MATERIAL,
  RENEWABLE_TOKEN,
  FIXED_TOKEN,
}
