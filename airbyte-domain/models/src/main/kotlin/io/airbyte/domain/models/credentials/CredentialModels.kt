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

/** The tenant and workspace that an Airbyte workspace acts as at the credential authority. */
data class AccountWorkspace(
  val tenantId: UUID,
  val workspaceId: UUID,
)

/** This Airbyte, as the authority knows it. */
data class CredentialInstallation(
  val id: UUID,
  /** Replaced to make the authority forget all access given to this installation so far. */
  val deploymentEpoch: UUID,
)

/** A caller's choice to run a source with a connected account. */
data class CredentialBindingRequest(
  val bindingId: UUID,
  /** What the account is attached to at the authority. */
  val resourceId: UUID,
  val profileId: String,
)

/** The parts of a job that decide whether it may use a credential. Read from the stored job only. */
data class CredentialJob(
  val workloadId: String,
  val operationId: UUID,
  val workspaceId: UUID,
  val operation: CredentialOperation,
  val inputPayload: String,
)

enum class CredentialOperation(
  val wireValue: String,
) {
  CHECK("check"),
  DISCOVER("discover"),
  READ("read"),
}

/** Names one attempt at the authority. Fixed before the authority first hears of it, and needed to end it. */
data class CredentialAttemptIdentity(
  val attemptId: UUID,
  val installation: CredentialInstallation,
  val account: AccountWorkspace,
  /** What the account is attached to. The authority refuses the attempt if it is not. */
  val resourceId: UUID,
  val operation: CredentialOperation,
  val operationId: UUID,
)

/** A request for temporary access. Repeating it gives the same access, so every field stays as it was. */
data class CredentialAttemptOpening(
  val identity: CredentialAttemptIdentity,
  val bindingId: UUID,
  /** Lower-case hexadecimal SHA-256 digest of the 32 bytes that only the job knows. */
  val authenticationDigest: String,
  val expiresAt: OffsetDateTime,
)

enum class CredentialAttemptStatus(
  val value: String,
) {
  ADMITTED("admitted"),
  SETTLED("settled"),
  CANCELED("canceled"),
  EXPIRED("expired"),
}

/** What the authority has recorded about an attempt. Only an admitted one gives access. */
data class CredentialAttemptReceipt(
  val attemptId: UUID,
  val status: CredentialAttemptStatus,
  /** Grows with every change to the attempt. */
  val generation: Long,
  val expiresAt: OffsetDateTime?,
)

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
  val account: AccountWorkspace,
  val expiresAt: OffsetDateTime,
  /** The latest the job can still be running. A token that is not renewed must last until then. */
  val jobEndsBy: OffsetDateTime,
  val materialFieldTypes: Map<String, CredentialMaterialType> = emptyMap(),
  val scope: JsonNode? = null,
)

/** Where jobs reach the authority, and which certificate authority to trust there. */
data class CredentialAuthorityEndpoint(
  val url: String,
  val caCertificate: String?,
  val allowHttp: Boolean,
)
