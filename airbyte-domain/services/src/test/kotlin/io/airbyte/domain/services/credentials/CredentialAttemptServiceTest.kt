/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.commons.json.Jsons
import io.airbyte.config.SourceConnection
import io.airbyte.data.repositories.CredentialAttemptRepository
import io.airbyte.data.repositories.entities.CredentialAttempt
import io.airbyte.data.services.ActorDefinitionService
import io.airbyte.domain.models.credentials.CredentialAttemptIdentity
import io.airbyte.domain.models.credentials.CredentialAttemptOpening
import io.airbyte.domain.models.credentials.CredentialAttemptReceipt
import io.airbyte.domain.models.credentials.CredentialAttemptRequest
import io.airbyte.domain.models.credentials.CredentialAttemptStatus
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialDeliveryMode
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialRefusal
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
import java.sql.SQLException
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.Optional
import java.util.UUID

class CredentialAttemptServiceTest {
  private val mappings: AccountWorkspaceMappingService = mockk { every { find(any()) } returns ACCOUNT }
  private val authority: CredentialAuthority =
    mockk {
      every { open(any()) } answers { admitted(firstArg()) }
      every { end(any(), any()) } answers {
        ended(firstArg(), if (secondArg()) CredentialAttemptStatus.CANCELED else CredentialAttemptStatus.SETTLED)
      }
    }
  private val repository: CredentialAttemptRepository =
    mockk(relaxed = true) {
      every { save(any<CredentialAttempt>()) } answers { firstArg() }
      every { findById(any()) } returns Optional.empty()
      every { requestEnd(any(), any()) } returns 1L
      every { recordAdmission(any(), any(), any()) } returns 1L
      every { recordEnd(any(), any(), any()) } returns 1L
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
  fun `a delegated workload consumes the owners batch without creating local account attempts`() {
    val config = ENABLED.copy(adapter = "delegated", installationId = "", deploymentEpoch = "")
    val delegated = mockk<DelegatedCredentialAdmission>()
    val delegatedService = CredentialAttemptService(config, catalogue(config), mappings, authority, repository, definitions, sources, delegated)
    val connection = UUID.randomUUID()
    val correlation = CredentialAdmissionContext(
      ACCOUNT,
      connection,
      POSTGRES,
      mapOf("login" to BINDING),
      mapOf("postgres.login" to mapOf("username" to json("\"reader\""))),
    )
    val configuration = json(
      """{"host":"db","port":5432,"username":{"_secret":"account:$BINDING/postgres.login#username"},
      "password":{"_secret":"account:$BINDING/postgres.login#password"}}""",
    ).deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>().also {
      it.set<com.fasterxml.jackson.databind.JsonNode>(
        io.airbyte.config.secrets.AccountCredentialReferences.ADMISSION_CONTEXT,
        correlation.toNode(),
      )
    }
    val launcher = launcher(configuration, POSTGRES, null, "false")
    val job = job(
      CredentialOperation.READ,
      """{"sourceConfiguration":$configuration,
      "connectionContext":{"sourceDefinitionId":"$POSTGRES","sourceId":"$SOURCE","workspaceId":"$WORKSPACE"},"sourceLauncherConfig":$launcher}""",
    )
    val expiry = OffsetDateTime.now().plusMinutes(10)
    val attemptId = UUID.randomUUID()
    every { delegated.admit(job, correlation, mapOf("login" to digest), any()) } returns
      DelegatedCredentialAdmission.Receipt(expiry, mapOf("login" to attemptId))

    val opened = delegatedService.open(job, listOf(loginRequest)).single()
    assertEquals(attemptId, opened.attemptId)
    assertEquals(expiry, opened.expiresAt)
    assertEquals(expiry, opened.jobEndsBy)
    assertEquals(mapOf("username" to json("\"reader\"")), opened.expectedMaterial)
    delegatedService.endForWorkload(job.workloadId, canceled = false)
    delegatedService.endLeftOver()
    verify(exactly = 0) { authority.describe(any(), any()) }
    verify(exactly = 0) { authority.open(any()) }
    verify(exactly = 0) { authority.end(any(), any()) }
    verify(exactly = 0) { mappings.find(any()) }
    verify { repository wasNot Called }
  }

  @Test
  fun `a login can only be collected shortly after the job starts`() {
    val saved = slot<CredentialAttempt>()
    every { repository.save(capture(saved)) } answers { firstArg() }
    val job = sync()

    val attempt = service.open(job, listOf(loginRequest)).single()

    assertEquals(CredentialDeliveryMode.MATERIAL, attempt.mode)
    assertLastsAbout(Duration.ofMinutes(15), attempt.expiresAt)
    assertEquals(listOf("workload", "open", "read"), listOf(saved.captured.workloadId, saved.captured.status, saved.captured.operation))
    val identity =
      CredentialAttemptIdentity(attempt.attemptId, INSTALLATION, ACCOUNT, ACCOUNT.workspaceId, CredentialOperation.READ, job.operationId)
    verifyOrder {
      repository.save(any())
      authority.open(CredentialAttemptOpening(identity, BINDING, digest, "version-1", attempt.expiresAt))
      repository.recordAdmission(attempt.attemptId, 1, attempt.expiresAt)
    }
    assertLastsAbout(Duration.ofDays(3), attempt.jobEndsBy)
  }

  @Test
  fun `the whole request is kept, except for the secret, so that it can be repeated and ended`() {
    val saved = slot<CredentialAttempt>()
    every { repository.save(capture(saved)) } answers { firstArg() }
    val job = sync()

    service.open(job, listOf(loginRequest))

    val row = saved.captured
    assertEquals(
      listOf(job.operationId, ACCOUNT.workspaceId, INSTALLATION.id, INSTALLATION.deploymentEpoch, "version-1", digest),
      listOf(row.operationId, row.resourceId, row.installationId, row.deploymentEpoch, row.authorityVersion, row.authenticationDigest),
    )
  }

  @Test
  fun `a renewable login lasts as long as the job can`() {
    assertLastsAbout(Duration.ofMinutes(72 * 60 + 30), service.open(gmail(CredentialOperation.READ), listOf(gmailRequest)).single().expiresAt)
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
    verify(exactly = 0) { authority.open(any()) }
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
    verify(exactly = 0) { authority.open(any()) }
  }

  @Test
  fun `a check of a destination is refused`() {
    val job = gmail(CredentialOperation.CHECK)

    service.open(job, listOf(gmailRequest))

    assertRejected(job.copy(inputPayload = job.inputPayload.replace("\"source\"", "\"destination\"")), gmailRequest)
  }

  @Test
  fun `a grant that ends while opening is not returned`() {
    every { repository.recordAdmission(any(), any(), any()) } returns 0L
    assertRejected(sync(), loginRequest)
    verify(exactly = 1) { authority.open(any()) }
  }

  @Test
  fun `a job starts only with exactly the access that was asked for, and otherwise gives it back`() {
    val answers: List<(CredentialAttemptOpening) -> CredentialAttemptReceipt> =
      listOf(
        { admitted(it).copy(attemptId = UUID.randomUUID()) },
        { admitted(it).copy(generation = -1) },
        { admitted(it).copy(expiresAt = null) },
        { admitted(it).copy(expiresAt = it.expiresAt.minusHours(1)) },
        { admitted(it).copy(expiresAt = it.expiresAt.plusHours(1)) },
      )
    answers.forEach { answer ->
      val opened = attempt()
      every { repository.findByWorkloadIdAndStatus("workload", "open") } returnsMany listOf(emptyList(), listOf(opened))
      every { authority.open(any()) } answers { answer(firstArg()) }

      assertRejected(sync(), loginRequest)

      verify { authority.end(match { it.attemptId == opened.id }, true) }
    }
    verify(exactly = 0) { repository.recordAdmission(any(), any(), any()) }
  }

  @Test
  fun `an expiry in another time zone is the same expiry`() {
    every { authority.open(any()) } answers {
      admitted(firstArg()).let { it.copy(expiresAt = it.expiresAt!!.withOffsetSameInstant(ZoneOffset.ofHours(5))) }
    }

    service.open(sync(), listOf(loginRequest))
  }

  @Test
  fun `an attempt that the authority has already ended is recorded as such and not used`() {
    every { authority.open(any()) } answers { ended(firstArg<CredentialAttemptOpening>().identity, CredentialAttemptStatus.CANCELED) }

    assertRejected(sync(), loginRequest)

    verify { repository.recordEnd(any(), "canceled", 2) }
    verify(exactly = 0) { repository.recordAdmission(any(), any(), any()) }
  }

  @Test
  fun `a refusal gives back what the job was already given`() {
    val given = attempt()
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returnsMany listOf(emptyList(), listOf(given))
    every { authority.open(any()) } throws CredentialAuthorityRefusedException(CredentialRefusal.CHANGED)

    assertThrows<CredentialAuthorityRefusedException> { service.open(sync(), listOf(loginRequest)) }

    verify { authority.end(match { it.attemptId == given.id }, true) }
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
    verify(exactly = 0) { authority.open(any()) }
  }

  @Test
  fun `a restarted job loses the access it opened before`() {
    val earlier = attempt()
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(earlier)

    service.open(sync(), listOf(loginRequest))

    verify { authority.end(match { it.attemptId == earlier.id }, true) }
    verify { repository.recordEnd(earlier.id, "canceled", 2) }
  }

  @Test
  fun `asking again after a lost answer sends the same request`() {
    val saved = slot<CredentialAttempt>()
    every { repository.save(capture(saved)) } answers { firstArg() }
    every { authority.open(any()) } throws CredentialAuthorityUnavailableException("down")
    val job = sync()
    assertThrows<CredentialAuthorityUnavailableException> { service.open(job, listOf(loginRequest)) }

    val stored = saved.captured.copy(createdAt = OffsetDateTime.now(), updatedAt = OffsetDateTime.now())
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(stored)
    val openings = mutableListOf<CredentialAttemptOpening>()
    every { authority.open(capture(openings)) } answers { admitted(firstArg()) }
    val attempt = service.open(job, listOf(loginRequest)).single()
    // The answer can be lost after it was recorded, too.
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns
      listOf(stored.copy(receiptStatus = "admitted", receiptGeneration = 1, receiptExpiresAt = stored.expiresAt))
    service.open(job, listOf(loginRequest))

    assertEquals(stored.id, attempt.attemptId)
    assertEquals(stored.expiresAt, attempt.expiresAt)
    assertEquals(1, openings.toSet().size)
    verify(exactly = 1) { repository.save(any()) }
    verify(exactly = 3) { authority.open(any()) }
    verify(exactly = 0) { authority.end(any(), any()) }

    assertNotEquals(attempt.attemptId, service.open(job, listOf(loginRequest.copy(authenticationDigest = "b".repeat(64)))).single().attemptId)
  }

  @Test
  fun `asking again is refused if anything about the request has changed`() {
    val saved = slot<CredentialAttempt>()
    every { repository.save(capture(saved)) } answers { firstArg() }
    val job = sync()
    service.open(job, listOf(loginRequest))
    val stored = saved.captured
    listOf(
      stored.copy(authorityVersion = "version-0"),
      stored.copy(deploymentEpoch = UUID.randomUUID()),
      stored.copy(accountTenantId = UUID.randomUUID()),
      stored.copy(operationId = UUID.randomUUID()),
      stored.copy(operationId = null, resourceId = null, installationId = null, deploymentEpoch = null, authorityVersion = null),
      stored.copy(expiresAt = OffsetDateTime.now().minusMinutes(1)),
    ).forEach {
      every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(it)
      assertRejected(job, loginRequest)
    }
    verify(exactly = 1) { authority.open(any()) }
  }

  @Test
  fun `the same request sent twice at once opens one attempt`() {
    val saved = slot<CredentialAttempt>()
    every { repository.save(capture(saved)) } throws RuntimeException(SQLException("duplicate", "23505"))
    every { repository.findById(any()) } answers { Optional.empty() } andThenAnswer { Optional.of(saved.captured) }

    val attempt = service.open(sync(), listOf(loginRequest)).single()

    assertEquals(saved.captured.id, attempt.attemptId)
    verify(exactly = 1) { authority.open(any()) }
  }

  @Test
  fun `access is kept until the authority says that it has ended`() {
    val attempts = List(4) { attempt() }
    val legacy = attempt().apply { operationId = null }
    val (stillOpen, someoneElses, refused, ended) = attempts
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns attempts + legacy
    every { authority.end(match { it.attemptId == stillOpen.id }, any()) } answers { ended(firstArg(), CredentialAttemptStatus.ADMITTED) }
    every { authority.end(match { it.attemptId == someoneElses.id }, any()) } answers
      { ended(firstArg(), CredentialAttemptStatus.CANCELED).copy(attemptId = UUID.randomUUID()) }
    every { authority.end(match { it.attemptId == refused.id }, any()) } throws CredentialAuthorityRefusedException(CredentialRefusal.DENIED)
    // It may have ended in another way than was asked for.
    every { authority.end(match { it.attemptId == ended.id }, any()) } answers { ended(firstArg(), CredentialAttemptStatus.EXPIRED) }

    service.endForWorkload("workload", canceled = true)

    listOf(stillOpen, someoneElses, refused, legacy).forEach {
      verify { repository.deferRetry(it.id) }
      verify(exactly = 0) { repository.recordEnd(it.id, any(), any()) }
    }
    verify { repository.recordEnd(ended.id, "expired", 2) }
    verify(exactly = 0) { authority.end(match { it.attemptId == legacy.id }, any()) }
  }

  @Test
  fun `access is ended as it was opened, whatever the settings are now`() {
    val finished = attempt()
    val moved = ENABLED.copy(deploymentEpoch = UUID.randomUUID().toString())
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(finished)
    every { mappings.find(any()) } returns null

    CredentialAttemptService(moved, catalogue(moved), mappings, authority, repository, definitions, sources).endForWorkload("workload", false)

    verify {
      authority.end(
        CredentialAttemptIdentity(finished.id, INSTALLATION, ACCOUNT, ACCOUNT.workspaceId, CredentialOperation.READ, finished.operationId!!),
        false,
      )
    }
  }

  @Test
  fun `an unresolved cancellation is retried with its original terminal intent`() {
    val pending = attempt().apply { status = "cancel_pending" }
    every { repository.findOpenForFinishedWorkloads(any()) } returns listOf(pending)

    service.endLeftOver()

    verify { authority.end(match { it.attemptId == pending.id }, true) }
    verify { repository.recordEnd(pending.id, "canceled", 2) }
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

    verify { repository.recordEnd(finished.id, "settled", 2) }
    verify { repository.recordEnd(leftOver.id, "settled", 2) }
  }

  @Test
  fun `one attempt that cannot be ended does not stop the others or fail the job`() {
    val stuck = attempt()
    val fine = attempt()
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(stuck, fine)
    every { authority.end(match { it.attemptId == stuck.id }, false) } throws CredentialAuthorityUnavailableException("down")

    service.endForWorkload("workload", canceled = false)

    verify(exactly = 0) { repository.recordEnd(stuck.id, any(), any()) }
    verify { repository.deferRetry(stuck.id) }
    verify { repository.recordEnd(fine.id, "settled", 2) }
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
      operationId = UUID.randomUUID(),
      resourceId = ACCOUNT.workspaceId,
      installationId = INSTALLATION.id,
      deploymentEpoch = INSTALLATION.deploymentEpoch,
      authorityVersion = "version-1",
      authenticationDigest = digest,
    )

  private fun admitted(opening: CredentialAttemptOpening) =
    CredentialAttemptReceipt(opening.identity.attemptId, CredentialAttemptStatus.ADMITTED, 1, opening.expiresAt)

  private fun ended(
    identity: CredentialAttemptIdentity,
    status: CredentialAttemptStatus,
  ) = CredentialAttemptReceipt(identity.attemptId, status, 2, null)
}
