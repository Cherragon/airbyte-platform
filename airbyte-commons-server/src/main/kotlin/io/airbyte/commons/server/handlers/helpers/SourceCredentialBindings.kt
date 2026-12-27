/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.commons.server.handlers.helpers

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.api.problems.model.generated.ProblemMessageData
import io.airbyte.api.problems.throwable.generated.ServiceUnavailableProblem
import io.airbyte.api.problems.throwable.generated.UnprocessableEntityProblem
import io.airbyte.api.server.generated.models.SourceCredentialBinding
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.data.services.SourceService
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialBindingRequest
import io.airbyte.domain.services.credentials.CredentialBindingService
import jakarta.inject.Singleton
import java.util.UUID

/** Converts between the API's connected accounts and the references kept in a source's config. */
@Singleton
class SourceCredentialBindings(
  private val credentialBindingService: CredentialBindingService,
  private val sourceService: SourceService,
) {
  /** See [CredentialBindingService.applyBindings]. */
  fun apply(
    workspaceId: UUID,
    sourceDefinitionId: UUID,
    persisted: JsonNode?,
    incoming: JsonNode,
    bindings: List<SourceCredentialBinding>?,
  ): JsonNode =
    try {
      credentialBindingService.applyBindings(
        workspaceId = WorkspaceId(workspaceId),
        sourceDefinitionId = sourceDefinitionId,
        isCustomConnector = !bindings.isNullOrEmpty() && sourceService.getStandardSourceDefinition(sourceDefinitionId).custom,
        persisted = persisted,
        incoming = incoming,
        bindings = bindings.orEmpty().map { CredentialBindingRequest(it.bindingId, it.resourceId, it.profile) },
      )
    } catch (e: CredentialBindingRejectedException) {
      throw UnprocessableEntityProblem(ProblemMessageData().message(e.message))
    } catch (e: CredentialAuthorityRefusedException) {
      throw UnprocessableEntityProblem(ProblemMessageData().message(e.message))
    } catch (e: CredentialAuthorityUnavailableException) {
      throw ServiceUnavailableProblem(e.message, null)
    }

  /** The connected accounts a saved config uses, or null if it uses none. */
  fun describe(configuration: JsonNode?): List<SourceCredentialBinding> =
    AccountCredentialReferences
      .find(configuration)
      .values
      .map { SourceCredentialBinding(bindingId = it.bindingId, resourceId = it.resourceId, profile = it.profileId) }
      .distinct()
}
