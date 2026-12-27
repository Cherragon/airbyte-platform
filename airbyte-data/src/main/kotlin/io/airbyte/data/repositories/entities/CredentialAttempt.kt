/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.data.repositories.entities

import io.micronaut.data.annotation.DateCreated
import io.micronaut.data.annotation.DateUpdated
import io.micronaut.data.annotation.Id
import io.micronaut.data.annotation.MappedEntity
import java.time.OffsetDateTime
import java.util.UUID

@MappedEntity("credential_attempt")
data class CredentialAttempt(
  @field:Id
  var id: UUID,
  var workloadId: String,
  var workspaceId: UUID,
  var accountTenantId: UUID,
  var accountWorkspaceId: UUID,
  var bindingId: UUID,
  var profileId: String,
  var operation: String,
  var status: String,
  /** As requested. The authority refuses an attempt that it cannot keep open for this long. */
  var expiresAt: OffsetDateTime,
  /** The rest of the request. All of these are null in a row from before they were kept, and set in every other. */
  var operationId: UUID? = null,
  var resourceId: UUID? = null,
  var installationId: UUID? = null,
  var deploymentEpoch: UUID? = null,
  var authorityVersion: String? = null,
  var authenticationDigest: String? = null,
  /** What the authority last said it has recorded, or null if it has not answered. */
  var receiptStatus: String? = null,
  var receiptGeneration: Long? = null,
  var receiptExpiresAt: OffsetDateTime? = null,
  @DateCreated
  var createdAt: OffsetDateTime? = null,
  @DateUpdated
  var updatedAt: OffsetDateTime? = null,
)
