/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package config

import io.airbyte.micronaut.runtime.AirbyteConnectorConfig
import io.airbyte.micronaut.runtime.AirbyteStorageConfig
import io.airbyte.micronaut.runtime.StorageEnvironmentVariableProvider
import io.airbyte.workers.pod.Metadata.AWS_ACCESS_KEY_ID
import io.airbyte.workers.pod.Metadata.AWS_SECRET_ACCESS_KEY
import io.airbyte.workload.launcher.config.EnvVarConfigBeanFactory
import io.airbyte.workload.launcher.config.OrchestratorEnvVarFactory
import io.airbyte.workload.launcher.constants.EnvVarConstants.AWS_ASSUME_ROLE_ACCESS_KEY_ID_ENV_VAR
import io.airbyte.workload.launcher.constants.EnvVarConstants.AWS_ASSUME_ROLE_SECRET_ACCESS_KEY_ENV_VAR
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

class EnvVarConfigBeanFactoryTest {
  companion object {
    const val AWS_ASSUMED_ROLE_ACCESS_KEY = "accessKey"
    const val AWS_ASSUMED_ROLE_SECRET_KEY = "secretKey"
    const val AWS_ASSUMED_ROLE_SECRET_NAME = "secretName"
  }

  @Test
  fun `orchestrator aws assumed role secret creation`() {
    val factory = EnvVarConfigBeanFactory()
    val airbyteConnectorConfig =
      AirbyteConnectorConfig(
        source =
          AirbyteConnectorConfig.AirbyteSourceConnectorConfig(
            credentials =
              AirbyteConnectorConfig.AirbyteSourceConnectorConfig.AirbyteSourceConnectorCredentialsConfig(
                aws =
                  AirbyteConnectorConfig.AirbyteSourceConnectorConfig.AirbyteSourceConnectorCredentialsConfig
                    .AirbyteSourceConnectorAwsCredentialsConfig(
                      assumedRole =
                        AirbyteConnectorConfig.AirbyteSourceConnectorConfig.AirbyteSourceConnectorCredentialsConfig
                          .AirbyteSourceConnectorAwsCredentialsConfig
                          .AirbyteSourceConnectorAwsAssumedRoleConfig(
                            accessKey = AWS_ASSUMED_ROLE_ACCESS_KEY,
                            secretKey = AWS_ASSUMED_ROLE_SECRET_KEY,
                            secretName = AWS_ASSUMED_ROLE_SECRET_NAME,
                          ),
                    ),
              ),
          ),
      )
    val envMap =
      factory.awsAssumedRoleSecretEnv(airbyteConnectorConfig)

    assertEquals(2, envMap.size)
    val awsAccessKey = envMap[AWS_ASSUME_ROLE_ACCESS_KEY_ID_ENV_VAR]
    val awsAccessKeySecretRef = awsAccessKey!!.secretKeyRef
    assertEquals(AWS_ASSUMED_ROLE_SECRET_NAME, awsAccessKeySecretRef.name)
    assertEquals(AWS_ASSUMED_ROLE_ACCESS_KEY, awsAccessKeySecretRef.key)

    val awsSecretKey = envMap[AWS_ASSUME_ROLE_SECRET_ACCESS_KEY_ENV_VAR]
    val awsSecretKeyRef = awsSecretKey!!.secretKeyRef
    assertEquals(AWS_ASSUMED_ROLE_SECRET_NAME, awsSecretKeyRef.name)
    assertEquals(AWS_ASSUMED_ROLE_SECRET_KEY, awsSecretKeyRef.key)
  }

  @Test
  fun `orchestrator aws assumed role secret creation with blank names`() {
    val factory = EnvVarConfigBeanFactory()
    val airbyteConnectorConfig =
      AirbyteConnectorConfig(
        source =
          AirbyteConnectorConfig.AirbyteSourceConnectorConfig(
            credentials =
              AirbyteConnectorConfig.AirbyteSourceConnectorConfig.AirbyteSourceConnectorCredentialsConfig(
                aws =
                  AirbyteConnectorConfig.AirbyteSourceConnectorConfig.AirbyteSourceConnectorCredentialsConfig
                    .AirbyteSourceConnectorAwsCredentialsConfig(
                      assumedRole =
                        AirbyteConnectorConfig.AirbyteSourceConnectorConfig.AirbyteSourceConnectorCredentialsConfig
                          .AirbyteSourceConnectorAwsCredentialsConfig
                          .AirbyteSourceConnectorAwsAssumedRoleConfig(
                            accessKey = AWS_ASSUMED_ROLE_ACCESS_KEY,
                            secretKey = AWS_ASSUMED_ROLE_SECRET_KEY,
                          ),
                    ),
              ),
          ),
      )
    val envMap =
      factory.awsAssumedRoleSecretEnv(airbyteConnectorConfig)
    assertEquals(0, envMap.size)
  }

  @Test
  fun `connector aws assumed role secret creation`() {
    val factory = EnvVarConfigBeanFactory()
    val airbyteConnectorConfig =
      AirbyteConnectorConfig(
        source =
          AirbyteConnectorConfig.AirbyteSourceConnectorConfig(
            credentials =
              AirbyteConnectorConfig.AirbyteSourceConnectorConfig.AirbyteSourceConnectorCredentialsConfig(
                aws =
                  AirbyteConnectorConfig.AirbyteSourceConnectorConfig
                    .AirbyteSourceConnectorCredentialsConfig
                    .AirbyteSourceConnectorAwsCredentialsConfig(
                      assumedRole =
                        AirbyteConnectorConfig.AirbyteSourceConnectorConfig.AirbyteSourceConnectorCredentialsConfig
                          .AirbyteSourceConnectorAwsCredentialsConfig
                          .AirbyteSourceConnectorAwsAssumedRoleConfig(
                            accessKey = AWS_ASSUMED_ROLE_ACCESS_KEY,
                            secretKey = AWS_ASSUMED_ROLE_SECRET_KEY,
                            secretName = AWS_ASSUMED_ROLE_SECRET_NAME,
                          ),
                    ),
              ),
          ),
      )
    val envList =
      factory.connectorAwsAssumedRoleSecretEnv(airbyteConnectorConfig)

    val awsAccessKey = envList.find { it.name == AWS_ACCESS_KEY_ID }
    val awsAccessKeySecretRef = awsAccessKey!!.valueFrom.secretKeyRef
    assertEquals(AWS_ASSUMED_ROLE_SECRET_NAME, awsAccessKeySecretRef.name)
    assertEquals(AWS_ASSUMED_ROLE_ACCESS_KEY, awsAccessKeySecretRef.key)

    val awsSecretKey = envList.find { it.name == AWS_SECRET_ACCESS_KEY }
    val awsSecretKeyRef = awsSecretKey!!.valueFrom.secretKeyRef
    assertEquals(AWS_ASSUMED_ROLE_SECRET_NAME, awsSecretKeyRef.name)
    assertEquals(AWS_ASSUMED_ROLE_SECRET_KEY, awsSecretKeyRef.key)
  }

  @Test
  fun `shared workload storage references replace platform credentials in sidecar and orchestrator`() {
    val factory = EnvVarConfigBeanFactory()
    val storage =
      StorageEnvironmentVariableProvider(
        storageConfig =
          AirbyteStorageConfig.S3StorageConfig(
            accessKey = "platform-access",
            secretAccessKey = "platform-secret",
            region = "us-east-1",
            endpoint = "http://localstack:4566",
            pathStyleAccess = true,
          ),
        buckets = AirbyteStorageConfig.AirbyteStorageBucketConfig(),
      )
    val refs = factory.workloadStorageSecretsEnvMap("job-storage")
    val sidecar =
      factory.sideCarEnvVars(
        storageEnvironmentVariableProvider = storage,
        workloadStorageSecretsEnvMap = refs,
        apiClientEnvMap = emptyMap(),
        loggingEnvMap = emptyMap(),
        micronautEnvMap = emptyMap(),
        workloadApiEnvMap = emptyMap(),
        trackingClientEnvMap = emptyMap(),
        airbyteMetadataEnvMap = emptyMap(),
        dataplaneCredentialsSecretsEnvMap = emptyMap(),
      )
    val orchestrator =
      OrchestratorEnvVarFactory(
        storageEnvironmentVariableProvider = storage,
        workloadApiEnvMap = emptyMap(),
        loggingEnvMap = emptyMap(),
        metricsEnvMap = emptyMap(),
        micronautEnvMap = emptyMap(),
        apiClientEnvMap = emptyMap(),
        secretsEnvMap = factory.orchestratorSecretsEnvMap(emptyMap(), refs),
        airbyteMetadataEnvMap = emptyMap(),
        ffEnvVars = emptyMap(),
        dataplaneCredentialsSecretsEnvMap = emptyMap(),
        airbyteConnectorConfig = AirbyteConnectorConfig(),
      ).orchestratorEnvVars()
    for (env in listOf(sidecar, orchestrator)) {
      for (key in listOf(AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)) {
        val entry = env.single { it.name == key }
        assertNull(entry.value)
        assertEquals("job-storage", entry.valueFrom.secretKeyRef.name)
        assertEquals(key, entry.valueFrom.secretKeyRef.key)
      }
      assertEquals("http://localstack:4566", env.single { it.name == "AIRBYTE_S3_ENDPOINT" }.value)
      assertEquals("true", env.single { it.name == "AIRBYTE_S3_PATH_STYLE_ACCESS" }.value)
    }
    assertEquals(emptyMap<String, Any>(), factory.workloadStorageSecretsEnvMap(""))
  }
}
