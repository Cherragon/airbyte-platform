/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.models.credentials

import com.fasterxml.jackson.databind.JsonNode
import java.time.OffsetDateTime
import java.util.UUID

/** How a connector receives a credential held by the external authority. */
enum class CredentialDeliveryMode {
  /** The secret itself is written into the connector's own fields. */
  MATERIAL,

  /** The connector asks the authority for an access token, and again whenever it expires. */
  RENEWABLE_TOKEN,

  /** One access token that outlives the job is written into the connector's token field. */
  FIXED_TOKEN,
}

/** The tenant and workspace of the owner’s specific connection; not a grant. */
data class CredentialScope(
  val tenantId: UUID,
  val workspaceId: UUID,
)

/** A caller's choice to run a source with a connected account. */
data class CredentialBindingRequest(
  val bindingId: UUID,
  val profileId: String,
)

/** The parts of a job that decide whether it may use a credential. Read from the stored job only. */
data class CredentialJob(
  val workloadId: String,
  val operationId: UUID,
  val workspaceId: UUID,
  val operation: CredentialOperation,
  val inputPayload: String,
  val observedManifestSha256: String? = null,
)

enum class CredentialOperation(
  val wireValue: String,
) {
  CHECK("check"),
  DISCOVER("discover"),
  READ("read"),
}

/** Asks for temporary access. The digest is of a secret that only the requesting job knows. */
data class CredentialAttemptRequest(
  val bindingId: UUID,
  val profileId: String,
  val authenticationDigest: String,
)

/** Temporary access for one job to one credential. */
data class OpenedCredentialAttempt(
  val attemptId: UUID,
  val bindingId: UUID,
  val profileId: String,
  val mode: CredentialDeliveryMode,
  val account: CredentialScope,
  val expiresAt: OffsetDateTime,
  /** The latest the job can still be running. A token that is not renewed must last until then. */
  val jobEndsBy: OffsetDateTime,
  val materialFieldTypes: Map<String, CredentialMaterialType> = emptyMap(),
  val scope: JsonNode? = null,
  val expectedMaterial: Map<String, JsonNode> = emptyMap(),
  val materialValueFormat: CredentialMaterialValueFormat = CredentialMaterialValueFormat.NATIVE,
)

/** Requested representation at Account's private material resolve endpoint. */
enum class CredentialMaterialValueFormat {
  NATIVE,
  JSON_OBJECT,
}

/** Where jobs reach the authority, and which certificate authority to trust there. */
data class CredentialAuthorityEndpoint(
  val url: String,
  val caCertificate: String?,
  val allowHttp: Boolean,
)
