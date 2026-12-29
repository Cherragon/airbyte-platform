/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.server.auth

import io.airbyte.api.problems.throwable.generated.ForbiddenProblem
import io.airbyte.api.server.generated.models.ConnectionCreate
import io.airbyte.api.server.generated.models.ConnectionStatus
import io.airbyte.api.server.generated.models.ConnectionUpdate
import io.airbyte.api.server.generated.models.PartialDestinationUpdate
import io.airbyte.domain.models.auth.WorkspaceAndOrganization
import io.airbyte.domain.services.auth.AuthorizationDataService
import io.airbyte.domain.services.auth.SavedConnectionReferences
import io.micronaut.security.authentication.Authentication
import io.mockk.every
import io.mockk.mockk
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.Optional
import java.util.UUID

class ManagedResourceOperationRulesTest {
  private val data = mockk<AuthorizationDataService>(relaxed = true)
  private val permissions = mockk<OperationPermissions>(relaxed = true)
  private val editor = Authentication.build("editor")
  private val source = UUID.randomUUID()
  private val destination = UUID.randomUUID()
  private val connection = UUID.randomUUID()

  init {
    val owner = WorkspaceAndOrganization(UUID.randomUUID(), UUID.randomUUID())
    every { data.savedSourceWorkspaceAndOrganization(source) } returns owner
    every { data.savedDestinationWorkspaceAndOrganization(destination) } returns owner
    every { data.savedConnectionOwners(connection) } returns (owner to owner)
    every { data.savedConnectionReferences(connection) } returns
      SavedConnectionReferences(source, destination, Optional.empty(), Optional.empty(), emptyList())
    every { permissions.requireManagedSourceProvisioner(editor) } throws ForbiddenProblem()
  }

  @Test
  fun `editors cannot create or patch a managed connection through either API`() {
    val config = ConnectionMutationRule(data, permissions)
    val create = config.readInput(arrayOf(ConnectionCreate(sourceId = source, destinationId = destination, status = ConnectionStatus.INACTIVE)))
    val update = config.readInput(arrayOf(ConnectionUpdate(connectionId = connection)))
    val publicCreate = PublicConnectionCreateRule(data, permissions)
    val publicPatch = PublicConnectionPatchRule(data, permissions)
    val publicCreateInput = PublicConnectionCreateInput(source, destination)
    val publicPatchInput = PublicResourceInput(connection)

    every { data.isManagedSource(source) } returns true
    assertThrows<ForbiddenProblem> { config.authorize(editor, create) }
    assertThrows<ForbiddenProblem> { config.authorize(editor, update) }
    assertThrows<ForbiddenProblem> { publicCreate.authorize(editor, publicCreateInput) }
    assertThrows<ForbiddenProblem> { publicPatch.authorize(editor, publicPatchInput) }

    every { data.isManagedSource(source) } returns false
    config.authorize(editor, create)
    config.authorize(editor, update)
    publicCreate.authorize(editor, publicCreateInput)
  }

  @Test
  fun `editors cannot redirect a managed destination through either API`() {
    val config = DestinationWriteRule(data, permissions)
    val patch = config.readInput(arrayOf(PartialDestinationUpdate(destinationId = destination)))
    val public = PublicDestinationWriteRule(data, permissions)
    val publicPatch = PublicResourceInput(destination)
    every { data.isManagedDestination(destination) } returns true
    assertThrows<ForbiddenProblem> { config.authorize(editor, patch) }
    assertThrows<ForbiddenProblem> { public.authorize(editor, publicPatch) }
    every { data.isManagedDestination(destination) } returns false
    config.authorize(editor, patch)
    public.authorize(editor, publicPatch)
  }
}
