/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import io.airbyte.data.repositories.CredentialAttemptRepository
import io.airbyte.data.repositories.entities.CredentialAttempt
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
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID

private const val GMAIL_IMAGE = "cherragon/source-gmail:managed-local"

class CredentialAttemptServiceTest {
  private val mappings: AccountWorkspaceMappingService = mockk { every { find(any()) } returns ACCOUNT }
  private val authority: CredentialAuthority = mockk(relaxed = true)
  private val repository: CredentialAttemptRepository =
    mockk(relaxed = true) { every { save(any<CredentialAttempt>()) } answers { firstArg() } }
  private val service = CredentialAttemptService(ENABLED, CredentialProfileCatalogue(ENABLED), mappings, authority, repository)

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
  fun `a renewable login is refused on an image that cannot renew`() {
    assertRejected(gmail(CredentialOperation.READ, image = "airbyte/source-gmail:1.0.2"), gmailRequest)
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
    verify(exactly = 0) { authority.open(any(), any(), any(), any(), any(), any(), any()) }
  }

  @Test
  fun `a check of a destination is refused`() {
    val job = gmail(CredentialOperation.CHECK)

    service.open(job, listOf(gmailRequest))

    assertRejected(job.copy(inputPayload = job.inputPayload.replace("\"source\"", "\"destination\"")), gmailRequest)
  }

  @Test
  fun `a restarted job loses the access it opened before`() {
    val earlier = attempt()
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(earlier)

    service.open(sync(), listOf(loginRequest))

    verify { authority.end(ACCOUNT, earlier.id, true) }
    verify { repository.end(earlier.id, "canceled") }
  }

  @Test
  fun `one attempt that cannot be ended does not stop the others or fail the job`() {
    val stuck = attempt()
    val fine = attempt()
    every { repository.findByWorkloadIdAndStatus("workload", "open") } returns listOf(stuck, fine)
    every { authority.end(ACCOUNT, stuck.id, false) } throws CredentialAuthorityUnavailableException("down")

    service.endForWorkload("workload", canceled = false)

    verify(exactly = 0) { repository.end(stuck.id, any()) }
    verify { repository.deferRetry(stuck.id) }
    verify { repository.end(fine.id, "settled") }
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
    val config = """{"password": {"_secret": "account:$BINDING/postgres.login#password"}}"""
    return job(
      CredentialOperation.READ,
      """{"sourceConfiguration": ${if (destination) "{}" else config}, "destinationConfiguration": $config,
         "connectionContext": {"sourceDefinitionId": "$definition"},
         "sourceLauncherConfig": {"dockerImage": "airbyte/source-postgres:3", "isCustomConnector": $custom}}""",
    )
  }

  private fun gmail(
    operation: CredentialOperation,
    image: String = GMAIL_IMAGE,
  ): CredentialJob {
    val config = """{"credentials": {"client_id": {"_secret": "account:$BINDING/gmail.oauth#value"}}}"""
    val launcher = """{"dockerImage": "$image", "isCustomConnector": false}"""
    val context = """{"actorDefinitionId": "$GMAIL"}"""
    return job(
      operation,
      when (operation) {
        CredentialOperation.READ ->
          """{"sourceConfiguration": $config, "connectionContext": {"sourceDefinitionId": "$GMAIL"}, "sourceLauncherConfig": $launcher}"""
        CredentialOperation.DISCOVER ->
          """{"discoverCatalogInput": {"connectionConfiguration": $config, "actorContext": $context}, "launcherConfig": $launcher}"""
        CredentialOperation.CHECK ->
          """{"checkConnectionInput": {"actorType": "source", "connectionConfiguration": $config, "actorContext": $context},
             "launcherConfig": $launcher}"""
      },
    )
  }

  private fun job(
    operation: CredentialOperation,
    payload: String,
  ) = CredentialJob("workload", UUID.randomUUID(), UUID.randomUUID(), operation, payload)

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
