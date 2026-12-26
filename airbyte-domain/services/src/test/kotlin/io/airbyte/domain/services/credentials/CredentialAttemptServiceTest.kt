/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.commons.json.Jsons
import io.airbyte.config.SourceConnection
import io.airbyte.data.repositories.CredentialAttemptRepository
import io.airbyte.data.repositories.entities.CredentialAttempt
import io.airbyte.data.services.ActorDefinitionService
import io.airbyte.domain.models.credentials.CredentialAttemptRequest
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialOperation
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import io.mockk.verifyOrder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Duration
import java.time.OffsetDateTime
import java.util.Optional
import java.util.UUID

class CredentialAttemptServiceTest {
  private val mappings: AccountWorkspaceMappingService = mockk { every { find(any()) } returns ACCOUNT }
  private val authority: CredentialAuthority = mockk(relaxed = true) { every { end(any(), any(), any()) } returns true }
  private val repository: CredentialAttemptRepository =
    mockk(relaxed = true) {
      every { save(any<CredentialAttempt>()) } answers { firstArg() }
      every { findById(any()) } returns Optional.empty()
      every { requestEnd(any(), any()) } returns 1L
      every { isOpen(any()) } returns true
    }
  private val catalogue = catalogue()
  private val definitions =
    mockk<ActorDefinitionService> {
      every { getActorDefinitionVersion(credentialVersion(POSTGRES).versionId) } returns credentialVersion(POSTGRES)
      every { getActorDefinitionVersion(credentialVersion(GMAIL).versionId) } returns credentialVersion(GMAIL)
    }
  private val sources = mockk<io.airbyte.data.services.SourceService>()
  private val service = CredentialAttemptService(ENABLED, catalogue, mappings, authority, repository, definitions, sources)

  private val digest = "a".repeat(64)
  private val loginRequest = CredentialAttemptRequest(BINDING, "postgres.login", digest)
  private val gmailRequest = CredentialAttemptRequest(BINDING, "gmail.oauth", digest)

  @Test
  fun `a login can only be collected shortly after the job starts`() {
    val saved = slot<CredentialAttempt>()
    every { repository.save(capture(saved)) } answers { firstArg() }
    val job = sync()

    val attempt = service.open(job, listOf(loginRequest)).single()

    assertEquals(CredentialDeliveryMode.MATERIAL, attempt.mode)
    assertLastsAbout(Duration.ofMinutes(15), attempt.expiresAt)
    assertEquals(listOf("workload", "open", "read"), listOf(saved.captured.workloadId, saved.captured.status, saved.captured.operation))
    verifyOrder {
      repository.save(any())
      authority.open(ACCOUNT, BINDING, attempt.attemptId, CredentialOperation.READ, job.operationId, digest, attempt.expiresAt)
    }
  }

  @Test
  fun `a renewable login lasts as long as the job can`() {
    assertLastsAbout(Duration.ofHours(73), service.open(gmail(CredentialOperation.READ), listOf(gmailRequest)).single().expiresAt)
    assertLastsAbout(Duration.ofHours(2), service.open(gmail(CredentialOperation.DISCOVER), listOf(gmailRequest)).single().expiresAt)
  }

  @Test
  fun `a renewable login is refused when the job does not run on the shared image`() {
    assertRejected(gmail(CredentialOperation.READ, runtimeImage = null), gmailRequest)
  }

  @Test
  fun `a job gets only what its own stored source refers to`() {
    assertRejected(sync(), loginRequest.copy(bindingId = UUID.randomUUID()))
    assertRejected(sync(), gmailRequest)
    assertRejected(sync(destination = true), loginRequest)
    assertRejected(sync(custom = "true"), loginRequest)
    assertRejected(sync(custom = "null"), loginRequest)
    assertRejected(sync(definition = GMAIL), loginRequest)
    assertRejected(sync(), loginRequest.copy(authenticationDigest = "not a digest"))
    assertThrows<CredentialBindingRejectedException> { service.open(sync(), emptyList()) }
    assertThrows<CredentialBindingRejectedException> { service.open(sync(), listOf(loginRequest, loginRequest)) }
    assertRejected(sync().let { it.copy(inputPayload = it.inputPayload.replace("\"password\":{", "\"unapproved\":{")) }, loginRequest)
    verify(exactly = 0) { authority.open(any(), any(), any(), any(), any(), any(), any()) }
  }

  @Test
  fun `changed persisted configuration or revision refuses grant even with the same reference`() {
    val job = sync()
    val original = sources.getSourceConnection(SOURCE)
    original.setAdditionalProperty("configurationRevision", UUID.randomUUID().toString())
    assertRejected(job, loginRequest)
    val fresh = sync()
    val persisted = sources.getSourceConnection(SOURCE)
    (persisted.configuration as com.fasterxml.jackson.databind.node.ObjectNode).put("database", "changed")
    assertRejected(fresh, loginRequest)
    every { sources.getSourceConnection(SOURCE) } throws
      io.airbyte.data.ConfigNotFoundException(io.airbyte.config.ConfigNotFoundType.SOURCE_CONNECTION, SOURCE)
    assertRejected(fresh, loginRequest)
    verify(exactly = 0) { authority.open(any(), any(), any(), any(), any(), any(), any()) }
  }

  @Test
  fun `a check of a destination is refused`() {
    val job = gmail(CredentialOperation.CHECK)

    service.open(job, listOf(gmailRequest))

    assertRejected(job.copy(inputPayload = job.inputPayload.replace("\"source\"", "\"destination\"")), gmailRequest)
  }

  @Test
  fun `a grant that ends while opening is not returned`() {
    every { repository.isOpen(any()) } returns false
    assertRejected(sync(), loginRequest)
    verify(exactly = 1) { authority.open(any(), any(), any(), any(), any(), any(), any()) }
  }

  @Test
  fun `changed account destination or revoked scope is rejected before grant`() {
    val job = sync()
    every { authority.describe(ACCOUNT, BINDING) } returns
      POSTGRES_ACCOUNT.copy(
        details =
          POSTGRES_ACCOUNT.details + (
            "host" to
              com.fasterxml.jackson.databind.node
                .TextNode("other-host")
          ),
      )
    assertRejected(job, loginRequest)
    verify(exactly = 0) { authority.open(any(), any(), any(), any(), any(), any(), any()) }
  }

  @Test
  fun `a restarted job loses the access it opened before`() {
    val earlier = attempt()
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(earlier)

    service.open(sync(), listOf(loginRequest))

    verify { authority.end(ACCOUNT, earlier.id, true) }
    verify { repository.end(earlier.id, "canceled", "cancel_pending") }
  }

  @Test
  fun `asking again after a lost answer sends the same request`() {
    val saved = slot<CredentialAttempt>()
    every { repository.save(capture(saved)) } answers { firstArg() }
    every { authority.open(any(), any(), any(), any(), any(), any(), any()) } throws CredentialAuthorityUnavailableException("down")
    val job = sync()
    assertThrows<CredentialAuthorityUnavailableException> { service.open(job, listOf(loginRequest)) }

    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(saved.captured)
    every { authority.open(any(), any(), any(), any(), any(), any(), any()) } returns Unit
    val attempt = service.open(job, listOf(loginRequest)).single()

    assertEquals(saved.captured.id, attempt.attemptId)
    assertEquals(saved.captured.expiresAt, attempt.expiresAt)
    verify(exactly = 1) { repository.save(any()) }
    verify(exactly = 2) {
      authority.open(ACCOUNT, BINDING, attempt.attemptId, CredentialOperation.READ, job.operationId, digest, attempt.expiresAt)
    }
    verify(exactly = 0) { authority.end(any(), any(), any()) }

    assertNotEquals(attempt.attemptId, service.open(job, listOf(loginRequest.copy(authenticationDigest = "b".repeat(64)))).single().attemptId)
  }

  @Test
  fun `an attempt that may still be opening is ended again later`() {
    val opening = attempt().apply { createdAt = OffsetDateTime.now().minusSeconds(20) }
    val neverOpened = attempt().apply { createdAt = OffsetDateTime.now().minusMinutes(10) }
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(opening, neverOpened)
    every { authority.end(any(), any(), any()) } returns false

    service.endForWorkload("workload", canceled = true)

    verify(exactly = 0) { repository.end(opening.id, any(), any()) }
    verify { repository.deferRetry(opening.id) }
    verify(exactly = 0) { repository.end(neverOpened.id, any(), any()) }
    verify { repository.deferRetry(neverOpened.id) }
  }

  @Test
  fun `an unresolved cancellation is retried with its original terminal intent`() {
    val pending = attempt().apply { status = "cancel_pending" }
    every { repository.findOpenForFinishedWorkloads(any()) } returns listOf(pending)

    service.endLeftOver()

    verify { authority.end(ACCOUNT, pending.id, true) }
    verify { repository.end(pending.id, "canceled", "cancel_pending") }
  }

  @Test
  fun `turning the feature off stops new access and still ends what is open`() {
    val config = ENABLED.copy(enabled = false)
    val switchedOff = CredentialAttemptService(config, catalogue(config), mappings, authority, repository, definitions, sources)
    val finished = attempt()
    val leftOver = attempt()
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(finished)
    every { repository.findOpenForFinishedWorkloads(any()) } returns listOf(leftOver)

    assertThrows<CredentialBindingRejectedException> { switchedOff.open(sync(), listOf(loginRequest)) }
    switchedOff.endForWorkload("workload", canceled = false)
    switchedOff.endLeftOver()

    verify { repository.end(finished.id, "settled", "settle_pending") }
    verify { repository.end(leftOver.id, "settled", "settle_pending") }
  }

  @Test
  fun `one attempt that cannot be ended does not stop the others or fail the job`() {
    val stuck = attempt()
    val fine = attempt()
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(stuck, fine)
    every { authority.end(ACCOUNT, stuck.id, false) } throws CredentialAuthorityUnavailableException("down")

    service.endForWorkload("workload", canceled = false)

    verify(exactly = 0) { repository.end(stuck.id, any(), any()) }
    verify { repository.deferRetry(stuck.id) }
    verify { repository.end(fine.id, "settled", "settle_pending") }
  }

  @Test
  fun `a database error while ending access does not fail the job`() {
    every { repository.findByWorkloadIdAndStatus(any(), any()) } throws IllegalStateException("down")

    service.endForWorkload("workload", canceled = true)
  }

  private fun assertRejected(
    job: CredentialJob,
    request: CredentialAttemptRequest,
  ) = assertThrows<CredentialBindingRejectedException> { service.open(job, listOf(request)) }

  private fun assertLastsAbout(
    expected: Duration,
    expiresAt: OffsetDateTime,
  ) {
    val difference = Duration.between(OffsetDateTime.now().plus(expected), expiresAt).abs()
    assertTrue(difference < Duration.ofMinutes(1), "Expected about $expected, but it expires at $expiresAt")
  }

  private fun sync(
    destination: Boolean = false,
    custom: String = "false",
    definition: UUID = POSTGRES,
  ): CredentialJob {
    val config =
      json(
        """{"host":"db","port":5432,"username":{"_secret":"account:$BINDING/postgres.login#username"},"password": {"_secret": "account:$BINDING/postgres.login#password"}}""",
      )
    every { authority.describe(ACCOUNT, BINDING) } returns POSTGRES_ACCOUNT
    val launcher = launcher(config, POSTGRES, null, custom)
    return job(
      CredentialOperation.READ,
      """{"sourceConfiguration": ${if (destination) "{}" else config}, "destinationConfiguration": $config,
      "connectionContext": {"sourceDefinitionId":"$definition","sourceId":"$SOURCE","workspaceId":"$WORKSPACE"},"sourceLauncherConfig":$launcher}""",
    )
  }

  private fun gmail(
    operation: CredentialOperation,
    runtimeImage: String? = RUNTIME_IMAGE,
  ): CredentialJob {
    val token = """{"_secret":"account:$BINDING/gmail.oauth#value"}"""
    val config =
      json("""{"credentials":{"auth_type":"Client","client_id":$token,"client_secret":$token,"client_refresh_token":$token}}""")
    every { authority.describe(ACCOUNT, BINDING) } returns GMAIL_ACCOUNT
    val launcher = launcher(config, GMAIL, runtimeImage, "false", operation)
    val actor = """"actorContext":{"actorDefinitionId":"$GMAIL","actorId":"$SOURCE","workspaceId":"$WORKSPACE"}"""
    val connection = """{"sourceDefinitionId":"$GMAIL","sourceId":"$SOURCE","workspaceId":"$WORKSPACE"}"""
    val input =
      when (operation) {
        CredentialOperation.READ ->
          """{"sourceConfiguration":$config,"connectionContext":$connection,"sourceLauncherConfig":$launcher}"""
        CredentialOperation.DISCOVER ->
          """{"discoverCatalogInput":{"connectionConfiguration":$config,$actor},"launcherConfig":$launcher}"""
        CredentialOperation.CHECK ->
          """{"checkConnectionInput":{"actorType":"source","connectionConfiguration":$config,$actor},"launcherConfig":$launcher}"""
      }
    return job(operation, input)
  }

  private fun launcher(
    configuration: com.fasterxml.jackson.databind.JsonNode,
    definition: UUID,
    runtimeImage: String?,
    custom: String,
    operation: CredentialOperation = CredentialOperation.READ,
  ): String {
    val version = credentialVersion(definition)
    val source =
      SourceConnection()
        .withSourceId(SOURCE)
        .withWorkspaceId(WORKSPACE)
        .withSourceDefinitionId(definition)
        .withConfiguration(configuration)
        .also {
          it.setAdditionalProperty("configurationRevision", UUID.randomUUID().toString())
        }
    every { sources.getSourceConnection(SOURCE) } returns source
    val selection =
      catalogue.jobSelection(
        source,
        version,
        "${version.dockerRepository}:${version.dockerImageTag}",
        pinSourceConfiguration = operation == CredentialOperation.READ,
      )!!
    return Jsons.serialize(
      mapOf(
        "dockerImage" to selection.path("pinnedSourceImage").textValue(),
        "isCustomConnector" to json(custom),
        "workspaceId" to WORKSPACE,
        "credentialRuntimeImage" to runtimeImage,
        CredentialProfileCatalogue.JOB_SELECTION to selection,
      ),
    )
  }

  private fun job(
    operation: CredentialOperation,
    payload: String,
  ) = CredentialJob("workload", UUID.randomUUID(), WORKSPACE, operation, payload)

  private fun attempt() =
    CredentialAttempt(
      id = UUID.randomUUID(),
      workloadId = "workload",
      workspaceId = UUID.randomUUID(),
      accountTenantId = ACCOUNT.tenantId,
      accountWorkspaceId = ACCOUNT.workspaceId,
      bindingId = BINDING,
      profileId = "postgres.login",
      operation = "read",
      status = "open",
      expiresAt = OffsetDateTime.now().plusHours(1),
    )
}
