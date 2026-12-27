/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.commons.server.handlers

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.api.server.generated.models.ConnectionIdRequestBody
import io.airbyte.api.server.generated.models.ConnectionState
import io.airbyte.api.server.generated.models.ConnectionStateType
import io.airbyte.api.server.generated.models.SaveAttemptSyncConfigRequestBody
import io.airbyte.api.server.generated.models.SyncInput
import io.airbyte.commons.constants.WorkerConstants
import io.airbyte.commons.json.Jsons.emptyObject
import io.airbyte.commons.json.Jsons.jsonNode
import io.airbyte.commons.server.converters.ApiPojoConverters
import io.airbyte.commons.server.handlers.helpers.CatalogConverter
import io.airbyte.commons.server.handlers.helpers.ContextBuilder
import io.airbyte.config.ActorDefinitionVersion
import io.airbyte.config.AttemptSyncConfig
import io.airbyte.config.ConfiguredAirbyteCatalog
import io.airbyte.config.ConfiguredAirbyteStream
import io.airbyte.config.ConnectionContext
import io.airbyte.config.DestinationConnection
import io.airbyte.config.Job
import io.airbyte.config.JobConfig
import io.airbyte.config.JobResetConnectionConfig
import io.airbyte.config.JobStatus
import io.airbyte.config.JobSyncConfig
import io.airbyte.config.RefreshConfig
import io.airbyte.config.SourceConnection
import io.airbyte.config.StandardDestinationDefinition
import io.airbyte.config.StandardSourceDefinition
import io.airbyte.config.StandardSync
import io.airbyte.config.StandardSyncInput
import io.airbyte.config.State
import io.airbyte.config.helpers.FieldGenerator
import io.airbyte.config.persistence.ActorDefinitionVersionHelper
import io.airbyte.config.persistence.ConfigInjector
import io.airbyte.config.secrets.ConfigWithSecretReferences
import io.airbyte.config.secrets.SecretCoordinate.AirbyteManagedSecretCoordinate
import io.airbyte.config.secrets.SecretReferenceConfig
import io.airbyte.config.secrets.toInlined
import io.airbyte.data.services.ConnectionService
import io.airbyte.data.services.DestinationService
import io.airbyte.data.services.ScopedConfigurationService
import io.airbyte.data.services.SourceService
import io.airbyte.domain.models.ActorId
import io.airbyte.domain.models.WorkspaceId
import io.airbyte.domain.models.credentials.CredentialBindingRejectedException
import io.airbyte.domain.services.credentials.CredentialProfileCatalogue
import io.airbyte.domain.services.secrets.SecretReferenceService
import io.airbyte.featureflag.TestClient
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.airbyte.persistence.job.JobPersistence
import io.airbyte.persistence.job.factory.OAuthConfigSupplier
import io.airbyte.persistence.job.models.IntegrationLauncherConfig
import io.airbyte.persistence.job.models.JobRunConfig
import io.airbyte.workers.models.JobInput
import io.mockk.every
import io.mockk.mockk
import io.mockk.spyk
import io.mockk.verify
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.util.UUID

/**
 * Test the JobInputHandler.
 */
internal class JobInputHandlerTest {
  private lateinit var attemptHandler: AttemptHandler
  private lateinit var stateHandler: StateHandler
  private lateinit var jobInputHandler: JobInputHandler
  private lateinit var contextBuilder: ContextBuilder
  private lateinit var sourceService: SourceService
  private lateinit var destinationService: DestinationService
  private lateinit var connectionService: ConnectionService
  private lateinit var scopedConfigurationService: ScopedConfigurationService
  private lateinit var secretReferenceService: SecretReferenceService
  private lateinit var jobPersistence: JobPersistence
  private lateinit var configInjector: ConfigInjector
  private val credentialProfiles = spyk(CredentialProfileCatalogue(AirbyteCredentialAuthorityConfig()))
  private lateinit var oAuthConfigSupplier: OAuthConfigSupplier

  private lateinit var actorDefinitionVersionHelper: ActorDefinitionVersionHelper

  private val apiPojoConverters = ApiPojoConverters(CatalogConverter(FieldGenerator(), mutableListOf()))

  @BeforeEach
  fun init() {
    jobPersistence = mockk()
    configInjector = mockk()
    oAuthConfigSupplier = mockk()
    attemptHandler = mockk()
    stateHandler = mockk()
    actorDefinitionVersionHelper = mockk()
    contextBuilder = mockk()
    sourceService = mockk()
    destinationService = mockk()
    connectionService = mockk()
    scopedConfigurationService = mockk()
    secretReferenceService = mockk()
    every { scopedConfigurationService.getScopedConfigurations(any(), any()) } returns emptyList()
    every { attemptHandler.saveSyncConfig(any()) } returns mockk()

    jobInputHandler =
      JobInputHandler(
        jobPersistence,
        TestClient(mapOf()),
        oAuthConfigSupplier,
        configInjector,
        attemptHandler,
        stateHandler,
        actorDefinitionVersionHelper,
        contextBuilder,
        connectionService,
        sourceService,
        destinationService,
        apiPojoConverters,
        scopedConfigurationService,
        secretReferenceService,
        credentialProfiles,
      )

    every { configInjector.injectConfig(any(), any()) } answers { firstArg() }

    every { secretReferenceService.getConfigWithSecretReferences(any(), any(), any()) } answers {
      ConfigWithSecretReferences(secondArg(), emptyMap())
    }

    val destinationConnection =
      DestinationConnection()
        .withDestinationId(DESTINATION_ID)
        .withWorkspaceId(WORKSPACE_ID)
        .withDestinationDefinitionId(DESTINATION_DEFINITION_ID)
        .withConfiguration(DESTINATION_CONFIGURATION)

    every { destinationService.getDestinationConnection(DESTINATION_ID) } returns destinationConnection
    val destinationDefinition =
      mockk<StandardDestinationDefinition> {
        every { resourceRequirements } returns null
        every { name } returns "Destination"
      }
    every { destinationService.getStandardDestinationDefinition(DESTINATION_DEFINITION_ID) } returns destinationDefinition
    every { actorDefinitionVersionHelper.getDestinationVersion(destinationDefinition, WORKSPACE_ID, DESTINATION_ID) } returns
      mockk<ActorDefinitionVersion> {
        every { allowedHosts } returns null
      }

    val sourceDefinition =
      mockk<StandardSourceDefinition> {
        every { resourceRequirements } returns null
        every { name } returns "Source"
      }
    every { sourceService.getStandardSourceDefinition(any()) } returns sourceDefinition
    every { actorDefinitionVersionHelper.getSourceVersion(any<StandardSourceDefinition>(), any(), any()) } returns ActorDefinitionVersion()

    every {
      oAuthConfigSupplier.injectDestinationOAuthParameters(
        DESTINATION_DEFINITION_ID,
        DESTINATION_ID,
        WORKSPACE_ID,
        DESTINATION_CONFIGURATION,
      )
    } returns DESTINATION_CONFIG_WITH_OAUTH

    val standardSync =
      StandardSync()
        .withSourceId(SOURCE_ID)
        .withDestinationId(DESTINATION_ID)
    every { connectionService.getStandardSync(CONNECTION_ID) } returns standardSync

    every { contextBuilder.fromConnectionId(any()) } returns ConnectionContext()
  }

  @Test
  fun testGetSyncWorkflowInput() {
    val syncInput = SyncInput(jobId = JOB_ID, attemptNumber = ATTEMPT_NUMBER)

    val sourceDefinitionId = UUID.randomUUID()
    val sourceConnection =
      SourceConnection()
        .withSourceId(SOURCE_ID)
        .withSourceDefinitionId(sourceDefinitionId)
        .withWorkspaceId(WORKSPACE_ID)
        .withConfiguration(SOURCE_CONFIGURATION)
    every { sourceService.getSourceConnection(SOURCE_ID) } returns sourceConnection
    every {
      oAuthConfigSupplier.injectSourceOAuthParameters(
        sourceDefinitionId,
        SOURCE_ID,
        WORKSPACE_ID,
        SOURCE_CONFIGURATION,
      )
    } returns SOURCE_CONFIG_WITH_OAUTH
    every { configInjector.injectConfig(SOURCE_CONFIG_WITH_OAUTH, sourceDefinitionId) } returns SOURCE_CONFIG_WITH_OAUTH_AND_INJECTED_CONFIG
    every {
      secretReferenceService.getConfigWithSecretReferences(
        ActorId(SOURCE_ID),
        SOURCE_CONFIG_WITH_OAUTH_AND_INJECTED_CONFIG,
        WorkspaceId(WORKSPACE_ID),
      )
    } returns SOURCE_CONFIG_WITH_REFS
    every {
      secretReferenceService.getConfigWithSecretReferences(
        ActorId(DESTINATION_ID),
        DESTINATION_CONFIG_WITH_OAUTH,
        WorkspaceId(WORKSPACE_ID),
      )
    } returns DESTINATION_CONFIG_WITH_REFS

    every { sourceService.getStandardSourceDefinition(sourceDefinitionId) } returns
      mockk<StandardSourceDefinition> {
        every { resourceRequirements } returns null
        every { name } returns "Source"
      }

    every {
      actorDefinitionVersionHelper.getSourceVersion(
        any<StandardSourceDefinition>(),
        any<UUID>(),
        any<UUID>(),
      )
    } returns ActorDefinitionVersion()

    every { stateHandler.getState(ConnectionIdRequestBody(connectionId = CONNECTION_ID)) } returns
      ConnectionState(
        stateType = ConnectionStateType.LEGACY,
        state = STATE.state,
        connectionId = CONNECTION_ID,
      )

    val jobSyncConfig: JobSyncConfig =
      JobSyncConfig()
        .withWorkspaceId(WORKSPACE_ID)
        .withDestinationDockerImage("destinationDockerImage")
        .withSourceDockerImage("sourceDockerImage")
        .withConfiguredAirbyteCatalog(
          mockk<ConfiguredAirbyteCatalog> {
            every { streams } returns emptyList()
          },
        )

    val jobConfig =
      JobConfig()
        .withConfigType(JobConfig.ConfigType.SYNC)
        .withSync(jobSyncConfig)

    val job =
      Job(
        JOB_ID,
        JobConfig.ConfigType.RESET_CONNECTION,
        CONNECTION_ID.toString(),
        jobConfig,
        mutableListOf(),
        JobStatus.PENDING,
        1001L,
        1000L,
        1002L,
        true,
      )
    every { jobPersistence.getJob(JOB_ID) } returns job

    val expectedStandardSyncInput =
      StandardSyncInput()
        .withConnectionId(CONNECTION_ID)
        .withWorkspaceId(jobSyncConfig.workspaceId)
        .withSourceId(SOURCE_ID)
        .withDestinationId(DESTINATION_ID)
        .withSourceConfiguration(INLINED_SOURCE_CONFIG_WITH_REFS)
        .withDestinationConfiguration(INLINED_DESTINATION_CONFIG_WITH_REFS)
        .withIsReset(false)
        .withUseAsyncReplicate(true)
        .withUseAsyncActivities(true)
        .withIncludesFiles(false)
        .withConnectionContext(ConnectionContext())

    val expectedJobRunConfig =
      JobRunConfig()
        .withJobId(JOB_ID.toString())
        .withAttemptId(ATTEMPT_NUMBER.toLong())

    val expectedSourceLauncherConfig =
      IntegrationLauncherConfig()
        .withJobId(JOB_ID.toString())
        .withAttemptId(ATTEMPT_NUMBER.toLong())
        .withConnectionId(CONNECTION_ID)
        .withWorkspaceId(WORKSPACE_ID)
        .withDockerImage(jobSyncConfig.sourceDockerImage)
        .withConnectorDefinitionName("Source")

    val expectedDestinationLauncherConfig =
      IntegrationLauncherConfig()
        .withJobId(JOB_ID.toString())
        .withAttemptId(ATTEMPT_NUMBER.toLong())
        .withConnectionId(CONNECTION_ID)
        .withWorkspaceId(jobSyncConfig.workspaceId)
        .withDockerImage(jobSyncConfig.destinationDockerImage)
        .withConnectorDefinitionName("Destination")
        .withAdditionalEnvironmentVariables(mutableMapOf<String?, String?>())

    val expectedJobInput =
      JobInput(
        expectedJobRunConfig,
        expectedSourceLauncherConfig,
        expectedDestinationLauncherConfig,
        expectedStandardSyncInput,
      )

    val generatedJobInput = jobInputHandler.getJobInput(syncInput)
    Assertions.assertEquals(expectedJobInput, generatedJobInput)

    val expectedAttemptSyncConfig =
      AttemptSyncConfig()
        .withSourceConfiguration(INLINED_SOURCE_CONFIG_WITH_REFS)
        .withDestinationConfiguration(INLINED_DESTINATION_CONFIG_WITH_REFS)
        .withState(STATE)

    verify { oAuthConfigSupplier.injectSourceOAuthParameters(sourceDefinitionId, SOURCE_ID, WORKSPACE_ID, SOURCE_CONFIGURATION) }
    verify {
      oAuthConfigSupplier.injectDestinationOAuthParameters(
        DESTINATION_DEFINITION_ID,
        DESTINATION_ID,
        WORKSPACE_ID,
        DESTINATION_CONFIGURATION,
      )
    }
    verify { secretReferenceService.getConfigWithSecretReferences(ActorId(DESTINATION_ID), DESTINATION_CONFIG_WITH_OAUTH, WorkspaceId(WORKSPACE_ID)) }
    verify {
      secretReferenceService.getConfigWithSecretReferences(
        ActorId(SOURCE_ID),
        SOURCE_CONFIG_WITH_OAUTH_AND_INJECTED_CONFIG,
        WorkspaceId(WORKSPACE_ID),
      )
    }

    verify {
      attemptHandler.saveSyncConfig(
        SaveAttemptSyncConfigRequestBody(
          jobId = JOB_ID,
          attemptNumber = ATTEMPT_NUMBER,
          syncConfig = apiPojoConverters.attemptSyncConfigToApi(expectedAttemptSyncConfig, CONNECTION_ID)!!,
        ),
      )
    }
  }

  @Test
  fun testGetResetSyncWorkflowInput() {
    val syncInput = SyncInput(jobId = JOB_ID, attemptNumber = ATTEMPT_NUMBER)

    every { stateHandler.getState(ConnectionIdRequestBody(connectionId = CONNECTION_ID)) } returns
      ConnectionState(
        stateType = ConnectionStateType.LEGACY,
        state = STATE.state,
        connectionId = CONNECTION_ID,
      )

    val jobResetConfig =
      JobResetConnectionConfig()
        .withWorkspaceId(WORKSPACE_ID)
        .withDestinationDockerImage("destinationDockerImage")
        .withConfiguredAirbyteCatalog(
          mockk<ConfiguredAirbyteCatalog> {
            every { streams } returns emptyList()
          },
        )

    val jobConfig =
      JobConfig()
        .withConfigType(JobConfig.ConfigType.RESET_CONNECTION)
        .withResetConnection(jobResetConfig)

    val job =
      Job(
        JOB_ID,
        JobConfig.ConfigType.RESET_CONNECTION,
        CONNECTION_ID.toString(),
        jobConfig,
        mutableListOf(),
        JobStatus.PENDING,
        1001L,
        1000L,
        1002L,
        true,
      )
    every { jobPersistence.getJob(JOB_ID) } returns job

    val expectedStandardSyncInput =
      StandardSyncInput()
        .withConnectionId(CONNECTION_ID)
        .withWorkspaceId(jobResetConfig.workspaceId)
        .withSourceId(SOURCE_ID)
        .withDestinationId(DESTINATION_ID)
        .withSourceConfiguration(emptyObject())
        .withDestinationConfiguration(DESTINATION_CONFIG_WITH_OAUTH)
        .withWebhookOperationConfigs(jobResetConfig.webhookOperationConfigs)
        .withIsReset(true)
        .withUseAsyncReplicate(true)
        .withUseAsyncActivities(true)
        .withIncludesFiles(false)
        .withConnectionContext(ConnectionContext())

    val expectedJobRunConfig =
      JobRunConfig()
        .withJobId(JOB_ID.toString())
        .withAttemptId(ATTEMPT_NUMBER.toLong())

    val expectedSourceLauncherConfig =
      IntegrationLauncherConfig()
        .withJobId(JOB_ID.toString())
        .withAttemptId(ATTEMPT_NUMBER.toLong())
        .withConnectionId(CONNECTION_ID)
        .withWorkspaceId(jobResetConfig.workspaceId)
        .withDockerImage(WorkerConstants.RESET_JOB_SOURCE_DOCKER_IMAGE_STUB)

    val expectedDestinationLauncherConfig =
      IntegrationLauncherConfig()
        .withJobId(JOB_ID.toString())
        .withAttemptId(ATTEMPT_NUMBER.toLong())
        .withConnectionId(CONNECTION_ID)
        .withWorkspaceId(jobResetConfig.workspaceId)
        .withDockerImage(jobResetConfig.destinationDockerImage)
        .withConnectorDefinitionName("Destination")
        .withAdditionalEnvironmentVariables(mutableMapOf<String?, String?>())

    val expectedJobInput =
      JobInput(
        expectedJobRunConfig,
        expectedSourceLauncherConfig,
        expectedDestinationLauncherConfig,
        expectedStandardSyncInput,
      )

    val generatedJobInput = jobInputHandler.getJobInput(syncInput)
    Assertions.assertEquals(expectedJobInput, generatedJobInput)

    val expectedAttemptSyncConfig =
      AttemptSyncConfig()
        .withSourceConfiguration(emptyObject())
        .withDestinationConfiguration(DESTINATION_CONFIG_WITH_OAUTH)
        .withState(STATE)

    verify {
      oAuthConfigSupplier.injectDestinationOAuthParameters(
        DESTINATION_DEFINITION_ID,
        DESTINATION_ID,
        WORKSPACE_ID,
        DESTINATION_CONFIGURATION,
      )
    }

    verify {
      attemptHandler.saveSyncConfig(
        SaveAttemptSyncConfigRequestBody(
          jobId = JOB_ID,
          attemptNumber = ATTEMPT_NUMBER,
          syncConfig = apiPojoConverters.attemptSyncConfigToApi(expectedAttemptSyncConfig, CONNECTION_ID)!!,
        ),
      )
    }
  }

  @Test
  fun testIncludesFilesIsTrueIfConnectorsSupportFilesAndFileIsConfigured() {
    val streamWithFilesEnabled =
      mockk<ConfiguredAirbyteStream> {
        every { includeFiles } returns true
      }

    val sourceAdv =
      mockk<ActorDefinitionVersion> {
        every { allowedHosts } returns null
      }
    val destinationAdv =
      mockk<ActorDefinitionVersion> {
        every { allowedHosts } returns null
      }
    val jobSyncConfig =
      JobSyncConfig()
        .withConfiguredAirbyteCatalog(
          ConfiguredAirbyteCatalog().withStreams(
            listOf(
              mockk<ConfiguredAirbyteStream> {
                every { includeFiles } returns false
              },
              streamWithFilesEnabled,
            ),
          ),
        )
    Assertions.assertTrue(jobInputHandler.shouldIncludeFiles(jobSyncConfig, sourceAdv, destinationAdv))
  }

  @Test
  fun testIncludesFilesIsFalseIfConnectorsSupportFilesAndFileIsNotConfigured() {
    val sourceAdv =
      mockk<ActorDefinitionVersion> {
        every { allowedHosts } returns null
      }
    val destinationAdv =
      mockk<ActorDefinitionVersion> {
        every { allowedHosts } returns null
      }
    val jobSyncConfig =
      JobSyncConfig()
        .withConfiguredAirbyteCatalog(
          ConfiguredAirbyteCatalog().withStreams(
            listOf(
              mockk<ConfiguredAirbyteStream> {
                every { includeFiles } returns false
              },
              mockk<ConfiguredAirbyteStream> {
                every { includeFiles } returns false
              },
            ),
          ),
        )
    Assertions.assertFalse(jobInputHandler.shouldIncludeFiles(jobSyncConfig, sourceAdv, destinationAdv))
  }

  @ParameterizedTest
  @EnumSource(JobConfig.ConfigType::class, names = ["SYNC", "REFRESH"])
  fun `a managed job runs exactly what it was queued with`(type: JobConfig.ConfigType) {
    val source = queueManagedJob(type)
    every { credentialProfiles.verifyJobSelection(SELECTION, source, any(), any(), true) } returns SELECTION
    every { credentialProfiles.inlinedConfiguration(source, SELECTION) } returns SOURCE_CONFIGURATION

    val input = jobInputHandler.getJobInput(SyncInput(jobId = JOB_ID, attemptNumber = ATTEMPT_NUMBER)) as JobInput

    val launcher = input.sourceLauncherConfig!!
    Assertions.assertEquals(PINNED_IMAGE, launcher.dockerImage)
    Assertions.assertEquals(RUNTIME_IMAGE, launcher.credentialRuntimeImage)
    Assertions.assertEquals(SELECTION, launcher.additionalProperties[CredentialProfileCatalogue.JOB_SELECTION])
    Assertions.assertEquals(SOURCE_CONFIGURATION, input.syncInput!!.sourceConfiguration)
    verify(exactly = 0) { oAuthConfigSupplier.injectSourceOAuthParameters(any(), any(), any(), any()) }
  }

  @ParameterizedTest
  @EnumSource(JobConfig.ConfigType::class, names = ["SYNC", "REFRESH"])
  fun `a managed job does not start when its source changed after it was queued`(type: JobConfig.ConfigType) {
    val source = queueManagedJob(type)
    every { credentialProfiles.verifyJobSelection(SELECTION, source, any(), any(), true) } throws
      CredentialBindingRejectedException("Start a new sync.")

    // Other failures are wrapped as retryable. This one must stay recognizable, because trying again cannot help.
    val failure =
      assertThrows<CredentialBindingRejectedException> { jobInputHandler.getJobInput(SyncInput(jobId = JOB_ID, attemptNumber = ATTEMPT_NUMBER)) }
    Assertions.assertEquals("Start a new sync.", failure.message)
    verify(exactly = 0) { attemptHandler.saveSyncConfig(any()) }
  }

  private fun queueManagedJob(type: JobConfig.ConfigType): SourceConnection {
    val source =
      SourceConnection()
        .withSourceId(SOURCE_ID)
        .withSourceDefinitionId(UUID.randomUUID())
        .withWorkspaceId(WORKSPACE_ID)
        .withConfiguration(SOURCE_CONFIGURATION)
    every { sourceService.getSourceConnection(SOURCE_ID) } returns source
    every { stateHandler.getState(ConnectionIdRequestBody(connectionId = CONNECTION_ID)) } returns
      ConnectionState(stateType = ConnectionStateType.NOT_SET, connectionId = CONNECTION_ID)
    every { oAuthConfigSupplier.injectSourceOAuthParameters(any(), any(), any(), any()) } returns SOURCE_CONFIGURATION

    val config = JobConfig().withConfigType(type)
    val catalog = ConfiguredAirbyteCatalog().withStreams(emptyList())
    if (type == JobConfig.ConfigType.SYNC) {
      config.sync = JobSyncConfig().withWorkspaceId(WORKSPACE_ID).withSourceDockerImage("example/source:1").withConfiguredAirbyteCatalog(catalog)
      config.sync.setAdditionalProperty(CredentialProfileCatalogue.JOB_SELECTION, SELECTION)
    } else {
      config.refresh = RefreshConfig().withWorkspaceId(WORKSPACE_ID).withSourceDockerImage("example/source:1").withConfiguredAirbyteCatalog(catalog)
      config.refresh.setAdditionalProperty(CredentialProfileCatalogue.JOB_SELECTION, SELECTION)
    }
    every { jobPersistence.getJob(JOB_ID) } returns
      Job(JOB_ID, type, CONNECTION_ID.toString(), config, mutableListOf(), JobStatus.PENDING, 1001L, 1000L, 1002L, true)
    return source
  }

  companion object {
    private const val RUNTIME_IMAGE = "registry.example/runtime:7.53.0@sha256:aaaa"
    private const val PINNED_IMAGE = "docker.io/example/source:1@sha256:bbbb"
    private val SELECTION = jsonNode(mapOf("pinnedSourceImage" to PINNED_IMAGE, "runtimeImage" to RUNTIME_IMAGE))
    private val SECRET_REF_ID: UUID = UUID.randomUUID()
    private val SOURCE_CONFIGURATION =
      jsonNode(
        mapOf(
          "source_key" to "source_value",
          "source_secret" to mapOf("_secret_reference_id" to SECRET_REF_ID),
        ),
      )
    private val SOURCE_CONFIG_WITH_OAUTH =
      jsonNode(
        mapOf(
          "source_key" to "source_value",
          "source_secret" to mapOf("_secret_reference_id" to SECRET_REF_ID),
          "oauth" to "oauth_value",
        ),
      )
    private val SOURCE_CONFIG_WITH_OAUTH_AND_INJECTED_CONFIG =
      jsonNode(
        mapOf(
          "source_key" to "source_value",
          "source_secret" to mapOf("_secret_reference_id" to SECRET_REF_ID),
          "oauth" to "oauth_value",
          "injected" to "value",
        ),
      )
    private val SOURCE_CONFIG_WITH_REFS =
      ConfigWithSecretReferences(
        SOURCE_CONFIG_WITH_OAUTH_AND_INJECTED_CONFIG,
        mapOf("$.source_secret" to SecretReferenceConfig(AirbyteManagedSecretCoordinate(), null, null)),
      )

    private val INLINED_SOURCE_CONFIG_WITH_REFS: JsonNode = SOURCE_CONFIG_WITH_REFS.toInlined().value
    private val DESTINATION_CONFIGURATION =
      jsonNode(
        mapOf(
          "destination_key" to "destination_value",
          "destination_secret" to mapOf("_secret_reference_id" to SECRET_REF_ID),
        ),
      )
    private val DESTINATION_CONFIG_WITH_OAUTH =
      jsonNode(
        mapOf(
          "destination_key" to "destination_value",
          "destination_secret" to mapOf("_secret_reference_id" to SECRET_REF_ID),
          "oauth" to "oauth_value",
        ),
      )
    private val DESTINATION_CONFIG_WITH_REFS =
      ConfigWithSecretReferences(
        DESTINATION_CONFIG_WITH_OAUTH,
        mapOf("$.destination_secret" to SecretReferenceConfig(AirbyteManagedSecretCoordinate(), null, null)),
      )
    private val INLINED_DESTINATION_CONFIG_WITH_REFS: JsonNode = DESTINATION_CONFIG_WITH_REFS.toInlined().value
    private val STATE: State = State().withState(jsonNode(mapOf("state_key" to "state_value")))

    private val WORKSPACE_ID: UUID = UUID.randomUUID()
    private const val JOB_ID: Long = 1
    private const val ATTEMPT_NUMBER = 1
    private val SOURCE_ID: UUID = UUID.randomUUID()
    private val DESTINATION_DEFINITION_ID: UUID = UUID.randomUUID()
    private val DESTINATION_ID: UUID = UUID.randomUUID()
    private val CONNECTION_ID: UUID = UUID.randomUUID()
  }
}
