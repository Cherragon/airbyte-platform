/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workload.api.domain

import io.swagger.v3.oas.annotations.media.Schema
import java.util.UUID

/** Asks for temporary access to the connected accounts that a workload's source uses. */
data class WorkloadCredentialsOpenRequest(
  @Schema(required = true)
  var workloadId: String = "",
  @Schema(required = true)
  var credentials: List<WorkloadCredentialRequest> = emptyList(),
  /** SHA-256 of the original manifest copied by the preceding trusted init container. */
  var manifestSha256: String? = null,
)

data class WorkloadCredentialRequest(
  @Schema(required = true)
  var bindingId: UUID = UUID(0, 0),
  @Schema(required = true)
  var profileId: String = "",
  /** Lower-case hexadecimal SHA-256 digest of the secret the workload will present to the authority. */
  @Schema(required = true)
  var authenticationDigest: String = "",
)
