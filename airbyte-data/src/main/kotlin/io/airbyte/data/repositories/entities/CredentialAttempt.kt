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
  var expiresAt: OffsetDateTime,
  @DateCreated
  var createdAt: OffsetDateTime? = null,
  @DateUpdated
  var updatedAt: OffsetDateTime? = null,
)
