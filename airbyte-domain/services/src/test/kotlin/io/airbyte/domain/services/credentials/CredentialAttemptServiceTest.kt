/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.SourceConnection
import io.airbyte.config.StandardSync
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.config.secrets.SecretCoordinate
import io.airbyte.config.secrets.SecretReferenceConfig
import io.airbyte.data.services.ActorDefinitionService
import io.airbyte.data.services.ConnectionService
import io.airbyte.domain.models.credentials.CredentialAttemptRequest
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.models.credentials.CredentialJob
import io.airbyte.domain.models.credentials.CredentialMaterialValueFormat
import io.airbyte.domain.models.credentials.CredentialOperation
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID

class CredentialAttemptServiceTest {
  private val nativeReferences = mutableMapOf<String, SecretReferenceConfig>()
  private val catalogue = catalogue(nativeReferences = { nativeReferences.toMap() })
  private val lifecycle = mockk<WorkloadCredentialAttemptLifecycle>()
  private val connections = mockk<ConnectionService>()
  private val connectionId = UUID(7, 7)
  private val destinationId = UUID(6, 6)
  private val definitions =
    mockk<ActorDefinitionService> {
      every { getActorDefinitionVersion(credentialVersion(POSTGRES).versionId) } returns credentialVersion(POSTGRES)
      every { getActorDefinitionVersion(credentialVersion(GMAIL).versionId) } returns credentialVersion(GMAIL)
    }
  private val sources = mockk<io.airbyte.data.services.SourceService>()
  private val service = CredentialAttemptService(ENABLED, catalogue, definitions, sources, connections, lifecycle)
  private val digest = "a".repeat(64)
  private val loginRequest = CredentialAttemptRequest(BINDING, "postgres.login", digest)
  private val gmailRequest = CredentialAttemptRequest(BINDING, "gmail.oauth", digest)
  private val attemptId = UUID(11, 11)
  private val expiry = Instant.now().plusSeconds(600).toEpochMilli()

  init {
    every { connections.getStandardSync(connectionId) } returns
      StandardSync().withSourceId(SOURCE).withDestinationId(destinationId).withStatus(StandardSync.Status.ACTIVE)
    every { lifecycle.open(any(), any(), any()) } answers {
      val intent = thirdArg<CredentialAttemptIntent>()
      intent.copy(
        expiresAt = expiry,
        attempts = intent.attempts.map { it.copy(identity = it.identity.copy(attemptId = attemptId)) },
      )
    }
  }

  @Test
  fun `native validation and sync operations get distinct bounded leases`() {
    assertEquals(java.time.Duration.ofMinutes(10), service.leaseFor(CredentialOperation.CHECK))
    assertEquals(java.time.Duration.ofMinutes(10), service.leaseFor(CredentialOperation.DISCOVER))
    assertEquals(java.time.Duration.ofHours(72), service.leaseFor(CredentialOperation.READ))
    val limited =
      CredentialAttemptService(
        ENABLED.copy(accountAttemptLease = java.time.Duration.ofHours(48), accountSyncTimeoutDays = 4, accountCheckTimeoutSeconds = 900),
        catalogue,
        definitions,
        sources,
        connections,
        lifecycle,
      )
    assertEquals(java.time.Duration.ofHours(48), limited.leaseFor(CredentialOperation.READ))
    assertEquals(java.time.Duration.ofMinutes(15), limited.leaseFor(CredentialOperation.CHECK))
  }

  @Test
  fun `unverified older source cannot establish access`() {
    val error = assertThrows<CredentialBindingRejectedException> { service.open(sync(trusted = false), listOf(loginRequest), null) }
    assertEquals("The legacy managed source and native connection must be verified for Account cutover.", error.message)
    verify(exactly = 0) { lifecycle.open(any(), any(), any()) }
  }

  @Test
  fun `legacy adoption admits only the verified source configuration and native relationship`(
    @TempDir dir: Path,
  ) {
    val storage = UUID.randomUUID()
    val reference = UUID.randomUUID()
    val path = "$.ordinary_secret"
    val coordinate = SecretCoordinate.fromFullCoordinate("airbyte_workspace_fixture_v1")
    nativeReferences[path] = SecretReferenceConfig(coordinate, storage, reference)
    val job = sync(trusted = false, ordinarySecret = reference)
    val saved = sources.getSourceConnection(SOURCE)
    val snapshot = dir.resolve("adoptions.json")
    val digest =
      LegacyManagedSourceAdoptions.exportDigest(
        LegacyManagedSourceAdoptions.SourceExport(
          saved.configuration,
          mapOf(path to LegacyManagedSourceAdoptions.NativeReference(coordinate.fullCoordinate, storage, reference)),
        ),
      )
    java.nio.file.Files.writeString(
      snapshot,
      Jsons.serialize(listOf(LegacyManagedSourceAdoptions.Entry(SOURCE, WORKSPACE, digest, connectionId, destinationId))),
    )
    val adopted =
      CredentialAttemptService(ENABLED.copy(legacyAdoptionsFile = snapshot.toString()), catalogue, definitions, sources, connections, lifecycle)
    assertEquals(attemptId, adopted.open(job, listOf(loginRequest), null).single().attemptId)

    val wrongDestination = UUID.randomUUID()
    val changed = job.copy(inputPayload = job.inputPayload.replace(destinationId.toString(), wrongDestination.toString()))
    every { connections.getStandardSync(connectionId) } returns
      StandardSync().withSourceId(SOURCE).withDestinationId(wrongDestination).withStatus(StandardSync.Status.ACTIVE)
    assertThrows<CredentialBindingRejectedException> { adopted.open(changed, listOf(loginRequest), null) }

    every { connections.getStandardSync(connectionId) } returns
      StandardSync().withSourceId(SOURCE).withDestinationId(destinationId).withStatus(StandardSync.Status.ACTIVE)
    nativeReferences[path] = SecretReferenceConfig(SecretCoordinate.fromFullCoordinate("changed-native-coordinate"), storage, reference)
    val newlyQueued = sync(trusted = false, ordinarySecret = reference)
    assertThrows<CredentialBindingRejectedException> { adopted.open(newlyQueued, listOf(loginRequest), null) }
    verify(exactly = 1) { lifecycle.open(any(), any(), any()) }
  }

  @Test
  fun `material collection keeps its original image and approved public identity`() {
    val job = sync()
    val opened = service.open(job, listOf(loginRequest), null).single()
    assertEquals(attemptId, opened.attemptId)
    assertEquals(Instant.ofEpochMilli(expiry).atOffset(ZoneOffset.UTC), opened.expiresAt)
    assertEquals(ACCOUNT, opened.account)
    assertEquals(mapOf("username" to json(""" "reader" """)), opened.expectedMaterial)
    assertNull(opened.scope)
    assertEquals(CredentialMaterialValueFormat.NATIVE, opened.materialValueFormat)
    verify {
      lifecycle.open(
        job.workloadId,
        null,
        match {
          val attempt = it.attempts.single()
          attempt.identity.resourceId == UUID(9, 9) && attempt.identity.operationId == job.operationId &&
            attempt.authenticationDigest == digest && attempt.bindingId == BINDING
        },
      )
    }
  }

  @Test
  fun `static credentials use Account on persisted native CHECK and DISCOVER`() {
    for (operation in listOf(CredentialOperation.CHECK, CredentialOperation.DISCOVER)) {
      val job = sync(operation = operation)
      assertEquals(ACCOUNT, service.open(job, listOf(loginRequest), null).single().account)
      verify {
        lifecycle.open(
          job.workloadId,
          null,
          match {
            it.attempts
              .single()
              .identity.operationId == job.operationId
          },
        )
      }
    }
    verify(exactly = 0) { connections.getStandardSync(any()) }
  }

  @Test
  fun `all renewable operations use persisted source identity and Account attempts`() {
    CredentialOperation.entries.forEach { operation ->
      val job = gmail(operation)
      val opened = service.open(job, listOf(gmailRequest), null).single()
      assertEquals(CredentialMaterialValueFormat.NATIVE, opened.materialValueFormat)
      val scope = checkNotNull(opened.scope)
      assertEquals("delegated_token", scope.path("mode").asText())
      assertEquals(job.operationId.toString(), scope.path("admission").path("operation_id").asText())
      assertEquals(attemptId.toString(), scope.path("admission").path("attempt_id").asText())
      assertEquals(SOURCE.toString(), scope.path("source_id").asText())
      verify {
        lifecycle.open(
          job.workloadId,
          null,
          match {
            it.attempts
              .single()
              .identity.operationId == job.operationId && it.attempts
              .single()
              .identity.operation == operation
          },
        )
      }
    }
  }

  @Test
  fun `inactive connection blocks native reads but provisional source checks and discovery continue`() {
    every { connections.getStandardSync(connectionId) } returns
      StandardSync().withSourceId(SOURCE).withDestinationId(destinationId).withStatus(StandardSync.Status.INACTIVE)
    assertRejected(sync(), loginRequest)
    verify(exactly = 0) { lifecycle.open(any(), any(), any()) }

    service.open(gmail(CredentialOperation.CHECK), listOf(gmailRequest), null)
    service.open(gmail(CredentialOperation.DISCOVER), listOf(gmailRequest), null)
  }

  @Test
  fun `a copied manifest mismatch cannot be admitted`() {
    assertRejected(gmail(CredentialOperation.READ).copy(observedManifestSha256 = "e".repeat(64)), gmailRequest)
    verify(exactly = 0) { lifecycle.open(any(), any(), any()) }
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
    assertThrows<CredentialBindingRejectedException> { service.open(sync(), emptyList(), null) }
    assertThrows<CredentialBindingRejectedException> { service.open(sync(), listOf(loginRequest, loginRequest), null) }
    assertRejected(sync().let { it.copy(inputPayload = it.inputPayload.replace("\"password\":{", "\"unapproved\":{")) }, loginRequest)
    verify(exactly = 0) { lifecycle.open(any(), any(), any()) }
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
    verify(exactly = 0) { lifecycle.open(any(), any(), any()) }
  }

  @Test
  fun `a check of a destination is refused`() {
    val job = gmail(CredentialOperation.CHECK)

    service.open(job, listOf(gmailRequest), null)

    assertRejected(job.copy(inputPayload = job.inputPayload.replace("\"source\"", "\"destination\"")), gmailRequest)
  }

  private fun assertRejected(
    job: CredentialJob,
    request: CredentialAttemptRequest,
  ) = assertThrows<CredentialBindingRejectedException> { service.open(job, listOf(request), null) }

  private fun withContext(
    config: JsonNode,
    definition: UUID,
    trusted: Boolean = true,
  ): JsonNode =
    config.deepCopy<com.fasterxml.jackson.databind.node.ObjectNode>().also {
      it.set<JsonNode>(
        AccountCredentialReferences.ADMISSION_CONTEXT,
        CredentialSourceContext(
          ACCOUNT,
          UUID(9, 9),
          definition,
          mapOf("login" to BINDING),
          if (definition == POSTGRES) mapOf("postgres.login" to mapOf("username" to json("\"reader\""))) else emptyMap(),
          trustedProvisioning = trusted,
        ).toNode(),
      )
    }

  private fun sync(
    destination: Boolean = false,
    custom: String = "false",
    definition: UUID = POSTGRES,
    operation: CredentialOperation = CredentialOperation.READ,
    trusted: Boolean = true,
    ordinarySecret: UUID? = null,
  ): CredentialJob {
    val config =
      json(
        """{"host":"db","port":5432,"username":{"_secret":"account:$BINDING/postgres.login#username"},"password": {"_secret": "account:$BINDING/postgres.login#password"}}""",
      )
    ordinarySecret?.let {
      (config as com.fasterxml.jackson.databind.node.ObjectNode).set<JsonNode>("ordinary_secret", json("""{"_secret_reference_id":"$it"}"""))
    }
    val correlated = withContext(config, POSTGRES, trusted)
    val launcher = launcher(correlated, POSTGRES, null, custom)
    val inlined =
      catalogue.inlinedConfiguration(
        sources.getSourceConnection(SOURCE),
        json(launcher).path(CredentialProfileCatalogue.JOB_SELECTION),
      )
    val actor = """"actorContext":{"actorDefinitionId":"$definition","actorId":"$SOURCE","workspaceId":"$WORKSPACE"}"""
    val input =
      when (operation) {
        CredentialOperation.READ ->
          """{"sourceConfiguration": ${if (destination) "{}" else inlined}, "destinationConfiguration": $correlated,
        "connectionContext": ${nativeConnectionContext(definition)}, "sourceLauncherConfig": $launcher}"""
        CredentialOperation.DISCOVER ->
          """{"discoverCatalogInput":{"connectionConfiguration":$correlated,$actor},"launcherConfig":$launcher}"""
        CredentialOperation.CHECK ->
          """{"checkConnectionInput":{"actorType":"source","connectionConfiguration":$correlated,$actor},"launcherConfig":$launcher}"""
      }
    return job(operation, input)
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
    val connection = nativeConnectionContext(GMAIL)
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

  private fun nativeConnectionContext(definition: UUID): String =
    Jsons.serialize(
      mapOf(
        "connectionId" to connectionId,
        "destinationId" to destinationId,
        "sourceDefinitionId" to definition,
        "sourceId" to SOURCE,
        "workspaceId" to WORKSPACE,
      ),
    )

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
