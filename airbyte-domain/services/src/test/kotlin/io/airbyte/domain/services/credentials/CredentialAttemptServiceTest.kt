/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.SourceConnection
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.data.services.ActorDefinitionService
import io.airbyte.domain.models.credentials.CredentialAttemptRequest
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialMaterialValueFormat
import io.airbyte.domain.models.credentials.CredentialOperation
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.OffsetDateTime
import java.util.UUID

class CredentialAttemptServiceTest {
  private val catalogue = catalogue()
  private val delegated = mockk<DelegatedCredentialAdmission>()
  private val definitions =
    mockk<ActorDefinitionService> {
      every { getActorDefinitionVersion(credentialVersion(POSTGRES).versionId) } returns credentialVersion(POSTGRES)
      every { getActorDefinitionVersion(credentialVersion(GMAIL).versionId) } returns credentialVersion(GMAIL)
    }
  private val sources = mockk<io.airbyte.data.services.SourceService>()
  private val service = CredentialAttemptService(ENABLED, catalogue, definitions, sources, delegated)
  private val digest = "a".repeat(64)
  private val loginRequest = CredentialAttemptRequest(BINDING, "postgres.login", digest)
  private val gmailRequest = CredentialAttemptRequest(BINDING, "gmail.oauth", digest)
  private val attemptId = UUID(11, 11)
  private val expiry = OffsetDateTime.now().plusMinutes(10)

  init {
    every { delegated.admit(any(), any(), any(), any()) } returns
      DelegatedCredentialAdmission.Receipt(expiry, mapOf("login" to attemptId))
  }

  @Test
  fun `material collection uses the owners receipt and expected public identity`() {
    val job = sync()
    val opened = service.open(job, listOf(loginRequest)).single()
    assertEquals(attemptId, opened.attemptId)
    assertEquals(expiry, opened.expiresAt)
    assertEquals(ACCOUNT, opened.account)
    assertEquals(mapOf("username" to json("\"reader\"")), opened.expectedMaterial)
    assertNull(opened.scope)
    assertEquals(CredentialMaterialValueFormat.NATIVE, opened.materialValueFormat)
    verify { delegated.admit(job, match { it.connectionId == UUID(9, 9) }, mapOf("login" to digest), any()) }
  }

  @Test
  fun `the evidence for an original image names every field and leaves the runtime null`() {
    val evidence = slot<JsonNode>()
    every { delegated.admit(any(), any(), any(), capture(evidence)) } returns
      DelegatedCredentialAdmission.Receipt(expiry, mapOf("login" to attemptId))

    service.open(sync(), listOf(loginRequest))

    val sent = json(Jsons.serialize(evidence.captured))
    val version = credentialVersion(POSTGRES)
    assertEquals(
      setOf(
        "version",
        "source_id",
        "definition_version_id",
        "source_image",
        "runtime_image",
        "runtime_release_id",
        "runtime_version",
        "spec_sha256",
        "manifest_sha256",
        "profile_revisions",
        "approvals",
        "authenticators",
      ),
      sent.fieldNames().asSequence().toSet(),
    )
    assertEquals(1, sent.path("version").intValue())
    assertEquals(SOURCE.toString(), sent.path("source_id").textValue())
    assertEquals(version.versionId.toString(), sent.path("definition_version_id").textValue())
    assertEquals("docker.io/airbyte/source-postgres:3@sha256:${"b".repeat(64)}", sent.path("source_image").textValue())
    assertEquals(SPEC_HASH, sent.path("spec_sha256").textValue())
    assertEquals(json("""{"postgres.login":"pg-3"}"""), sent.path("approvals"))
    for (key in listOf("runtime_image", "runtime_release_id", "runtime_version", "manifest_sha256", "authenticators")) {
      assertTrue(sent.get(key).isNull, key)
    }
  }

  @Test
  fun `all renewable operations use the persisted source and exact digest with a delegated receipt`() {
    CredentialOperation.entries.forEach { operation ->
      val job = gmail(operation)
      val opened = service.open(job, listOf(gmailRequest)).single()
      assertEquals(CredentialMaterialValueFormat.NATIVE, opened.materialValueFormat)
      val scope = checkNotNull(opened.scope)
      assertEquals("delegated_token", scope.path("mode").asText())
      assertEquals(job.operationId.toString(), scope.path("admission").path("operation_id").asText())
      assertEquals(attemptId.toString(), scope.path("admission").path("attempt_id").asText())
      assertEquals(SOURCE.toString(), scope.path("source_id").asText())
      verify { delegated.admit(job, any(), mapOf("login" to digest), match { it.path("manifest_sha256").asText() == "d".repeat(64) }) }
    }
  }

  @Test
  fun `a copied manifest mismatch cannot be admitted`() {
    assertRejected(gmail(CredentialOperation.READ).copy(observedManifestSha256 = "e".repeat(64)), gmailRequest)
    verify(exactly = 0) { delegated.admit(any(), any(), any(), any()) }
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
    verify(exactly = 0) { delegated.admit(any(), any(), any(), any()) }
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
    verify(exactly = 0) { delegated.admit(any(), any(), any(), any()) }
  }

  @Test
  fun `a check of a destination is refused`() {
    val job = gmail(CredentialOperation.CHECK)

    service.open(job, listOf(gmailRequest))

    assertRejected(job.copy(inputPayload = job.inputPayload.replace("\"source\"", "\"destination\"")), gmailRequest)
  }

  private fun assertRejected(
    job: CredentialJob,
    request: CredentialAttemptRequest,
  ) = assertThrows<CredentialBindingRejectedException> { service.open(job, listOf(request)) }

  private fun withContext(
    config: JsonNode,
    definition: UUID,
  ): JsonNode =
    config.deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>().also {
      it.set<JsonNode>(
        AccountCredentialReferences.ADMISSION_CONTEXT,
        CredentialAdmissionContext(
          ACCOUNT,
          UUID(9, 9),
          definition,
          mapOf("login" to BINDING),
          if (definition == POSTGRES) mapOf("postgres.login" to mapOf("username" to json("\"reader\""))) else emptyMap(),
        ).toNode(),
      )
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
    val correlated = withContext(config, POSTGRES)
    val launcher = launcher(correlated, POSTGRES, null, custom)
    return job(
      CredentialOperation.READ,
      """{"sourceConfiguration": ${if (destination) "{}" else correlated}, "destinationConfiguration": $correlated,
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
    val correlated = withContext(config, GMAIL)
    val launcher = launcher(correlated, GMAIL, runtimeImage, "false")
    val actor = """"actorContext":{"actorDefinitionId":"$GMAIL","actorId":"$SOURCE","workspaceId":"$WORKSPACE"}"""
    val connection = """{"sourceDefinitionId":"$GMAIL","sourceId":"$SOURCE","workspaceId":"$WORKSPACE"}"""
    val input =
      when (operation) {
        CredentialOperation.READ ->
          """{"sourceConfiguration":$correlated,"connectionContext":$connection,"sourceLauncherConfig":$launcher}"""
        CredentialOperation.DISCOVER ->
          """{"discoverCatalogInput":{"connectionConfiguration":$correlated,$actor},"launcherConfig":$launcher}"""
        CredentialOperation.CHECK ->
          """{"checkConnectionInput":{"actorType":"source","connectionConfiguration":$correlated,$actor},"launcherConfig":$launcher}"""
      }
    return job(operation, input)
  }

  private fun launcher(
    configuration: JsonNode,
    definition: UUID,
    runtimeImage: String?,
    custom: String,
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
        pinSourceConfiguration = true,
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
  ) = CredentialJob("workload", UUID.randomUUID(), WORKSPACE, operation, payload, if (payload.contains("gmail.oauth")) "d".repeat(64) else null)
}
