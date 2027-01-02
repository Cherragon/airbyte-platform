/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.commons.storage

import com.sun.net.httpserver.HttpServer
import io.airbyte.commons.envvar.EnvVar
import io.airbyte.micronaut.runtime.AirbyteStorageConfig
import io.airbyte.micronaut.runtime.StorageEnvironmentVariableProvider
import io.airbyte.micronaut.runtime.StorageType
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import software.amazon.awssdk.regions.Region
import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.io.path.writeText

internal class S3StorageConfigTest {
  @Test
  internal fun customEndpointRejectsCredentials() {
    val config =
      AirbyteStorageConfig.S3StorageConfig(
        region = "us-east-1",
        endpoint = "https://user:secret@storage.example",
        pathStyleAccess = true,
      )
    assertThrows(IllegalArgumentException::class.java) { config.s3Client() }
  }

  /**
   * EKS Pod Identity gives a Pod a credential URL and a token file, and the agent returns temporary credentials.
   * S3 refuses those unless the request also carries their session token.
   */
  @Test
  internal fun blankKeysUseTemporaryContainerCredentials(
    @TempDir directory: Path,
  ) {
    val agentTokens = CopyOnWriteArrayList<String?>()
    val s3Requests = CopyOnWriteArrayList<Pair<String?, String?>>()
    val server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0)
    server.createContext("/v1/credentials") { exchange ->
      agentTokens.add(exchange.requestHeaders.getFirst("Authorization"))
      val body =
        """{"AccessKeyId":"ASIATEMPORARY","SecretAccessKey":"temporary-secret","Token":"session-token","Expiration":"2999-01-01T00:00:00Z"}"""
          .toByteArray()
      exchange.sendResponseHeaders(200, body.size.toLong())
      exchange.responseBody.use { it.write(body) }
    }
    server.createContext("/log") { exchange ->
      s3Requests.add(exchange.requestHeaders.getFirst("X-Amz-Security-Token") to exchange.requestHeaders.getFirst("Authorization"))
      exchange.requestBody.use { it.readAllBytes() }
      exchange.sendResponseHeaders(200, -1)
      exchange.close()
    }
    server.start()
    val origin = "http://127.0.0.1:${server.address.port}"
    val token = directory.resolve("eks-pod-identity-token").also { it.writeText("service-account-token") }
    val settings =
      mapOf(
        "aws.containerCredentialsFullUri" to "$origin/v1/credentials",
        "aws.containerAuthorizationTokenFile" to token.toString(),
        // Keep a developer's own profile out of the provider chain.
        "aws.sharedCredentialsFile" to directory.resolve("no-credentials").toString(),
        "aws.configFile" to directory.resolve("no-config").toString(),
      )
    val previous = settings.keys.associateWith { System.getProperty(it) }
    try {
      settings.forEach { (key, value) -> System.setProperty(key, value) }
      AirbyteStorageConfig
        .S3StorageConfig(accessKey = "", secretAccessKey = "", region = "eu-west-2", endpoint = origin, pathStyleAccess = true)
        .s3Client()
        .use { client -> client.headBucket { it.bucket("log") } }
    } finally {
      previous.forEach { (key, value) -> if (value == null) System.clearProperty(key) else System.setProperty(key, value) }
      server.stop(0)
    }

    assertEquals(listOf("service-account-token"), agentTokens)
    val (sessionToken, authorization) = s3Requests.single()
    assertEquals("session-token", sessionToken)
    assertTrue(authorization.orEmpty().contains("Credential=ASIATEMPORARY/"))
    assertTrue(authorization.orEmpty().contains("x-amz-security-token"))
  }

  @Test
  internal fun testToEnvVarMap() {
    val accessKey = "access-key"
    val secretAccessKey = "secret-access-key"
    val region = Region.US_EAST_1.toString()
    val bucketConfig =
      AirbyteStorageConfig.AirbyteStorageBucketConfig(
        state = "state",
        workloadOutput = "workload-output",
        log = "log",
        activityPayload = "activity-payload",
        // Audit logging is null by default
        auditLogging = "",
        profilerOutput = "",
        replicationDump = "",
      )
    val s3StorageConfig =
      AirbyteStorageConfig.S3StorageConfig(
        accessKey = accessKey,
        secretAccessKey = secretAccessKey,
        region = region,
        endpoint = "http://localstack:4566",
        pathStyleAccess = true,
      )
    val storageEnvironmentVariableProvider =
      StorageEnvironmentVariableProvider(
        buckets = bucketConfig,
        storageConfig = s3StorageConfig,
      )
    val envVarMap = storageEnvironmentVariableProvider.toEnvVarMap()
    assertEquals(12, envVarMap.size)
    assertEquals("http://localstack:4566", envVarMap[EnvVar.AIRBYTE_S3_ENDPOINT.name])
    assertEquals("true", envVarMap[EnvVar.AIRBYTE_S3_PATH_STYLE_ACCESS.name])
    assertEquals(bucketConfig.log, envVarMap[EnvVar.STORAGE_BUCKET_LOG.name])
    assertEquals(bucketConfig.workloadOutput, envVarMap[EnvVar.STORAGE_BUCKET_WORKLOAD_OUTPUT.name])
    assertEquals(bucketConfig.activityPayload, envVarMap[EnvVar.STORAGE_BUCKET_ACTIVITY_PAYLOAD.name])
    assertEquals(bucketConfig.state, envVarMap[EnvVar.STORAGE_BUCKET_STATE.name])
    assertEquals(bucketConfig.auditLogging, envVarMap[EnvVar.STORAGE_BUCKET_AUDIT_LOGGING.name])
    assertEquals(bucketConfig.replicationDump, envVarMap[EnvVar.STORAGE_BUCKET_REPLICATION_DUMP.name])
    assertEquals(StorageType.S3.name, envVarMap[EnvVar.STORAGE_TYPE.name])
    assertEquals(accessKey, envVarMap[EnvVar.AWS_ACCESS_KEY_ID.name])
    assertEquals(secretAccessKey, envVarMap[EnvVar.AWS_SECRET_ACCESS_KEY.name])
    assertEquals(region, envVarMap[EnvVar.AWS_DEFAULT_REGION.name])
  }

  @Test
  internal fun testToEnvVarMapWithAuditLogging() {
    val accessKey = "access-key"
    val secretAccessKey = "secret-access-key"
    val region = Region.US_EAST_1.toString()
    val bucketConfig =
      AirbyteStorageConfig.AirbyteStorageBucketConfig(
        state = "state",
        workloadOutput = "workload-output",
        log = "log",
        activityPayload = "activity-payload",
        auditLogging = "audit-logging",
        profilerOutput = "",
        replicationDump = "",
      )
    val s3StorageConfig =
      AirbyteStorageConfig.S3StorageConfig(
        accessKey = accessKey,
        secretAccessKey = secretAccessKey,
        region = region,
      )
    val storageEnvironmentVariableProvider =
      StorageEnvironmentVariableProvider(
        buckets = bucketConfig,
        storageConfig = s3StorageConfig,
      )
    val envVarMap = storageEnvironmentVariableProvider.toEnvVarMap()
    assertEquals(10, envVarMap.size)
    assertEquals(bucketConfig.log, envVarMap[EnvVar.STORAGE_BUCKET_LOG.name])
    assertEquals(bucketConfig.workloadOutput, envVarMap[EnvVar.STORAGE_BUCKET_WORKLOAD_OUTPUT.name])
    assertEquals(bucketConfig.activityPayload, envVarMap[EnvVar.STORAGE_BUCKET_ACTIVITY_PAYLOAD.name])
    assertEquals(bucketConfig.state, envVarMap[EnvVar.STORAGE_BUCKET_STATE.name])
    assertEquals(bucketConfig.auditLogging, envVarMap[EnvVar.STORAGE_BUCKET_AUDIT_LOGGING.name])
    assertEquals(bucketConfig.replicationDump, envVarMap[EnvVar.STORAGE_BUCKET_REPLICATION_DUMP.name])
    assertEquals(StorageType.S3.name, envVarMap[EnvVar.STORAGE_TYPE.name])
    assertEquals(accessKey, envVarMap[EnvVar.AWS_ACCESS_KEY_ID.name])
    assertEquals(secretAccessKey, envVarMap[EnvVar.AWS_SECRET_ACCESS_KEY.name])
    assertEquals(region, envVarMap[EnvVar.AWS_DEFAULT_REGION.name])
  }

  @Test
  internal fun testToEnvVarMapBlankCredentials() {
    val region = Region.US_EAST_1.toString()
    val bucketConfig =
      AirbyteStorageConfig.AirbyteStorageBucketConfig(
        state = "state",
        workloadOutput = "workload-output",
        log = "log",
        activityPayload = "activity-payload",
        auditLogging = "audit-logging",
        profilerOutput = "",
        replicationDump = "",
      )
    val s3StorageConfig =
      AirbyteStorageConfig.S3StorageConfig(
        accessKey = "",
        secretAccessKey = "",
        region = region,
      )
    val storageEnvironmentVariableProvider =
      StorageEnvironmentVariableProvider(
        buckets = bucketConfig,
        storageConfig = s3StorageConfig,
      )
    val envVarMap = storageEnvironmentVariableProvider.toEnvVarMap()
    assertEquals(10, envVarMap.size)
    assertEquals(bucketConfig.log, envVarMap[EnvVar.STORAGE_BUCKET_LOG.name])
    assertEquals(bucketConfig.workloadOutput, envVarMap[EnvVar.STORAGE_BUCKET_WORKLOAD_OUTPUT.name])
    assertEquals(bucketConfig.activityPayload, envVarMap[EnvVar.STORAGE_BUCKET_ACTIVITY_PAYLOAD.name])
    assertEquals(bucketConfig.state, envVarMap[EnvVar.STORAGE_BUCKET_STATE.name])
    assertEquals(bucketConfig.auditLogging, envVarMap[EnvVar.STORAGE_BUCKET_AUDIT_LOGGING.name])
    assertEquals(bucketConfig.replicationDump, envVarMap[EnvVar.STORAGE_BUCKET_REPLICATION_DUMP.name])
    assertEquals(StorageType.S3.name, envVarMap[EnvVar.STORAGE_TYPE.name])
    assertEquals("", envVarMap[EnvVar.AWS_ACCESS_KEY_ID.name])
    assertEquals("", envVarMap[EnvVar.AWS_SECRET_ACCESS_KEY.name])
    assertEquals(region, envVarMap[EnvVar.AWS_DEFAULT_REGION.name])
  }

  @Test
  internal fun testToString() {
    val accessKey = "access-key"
    val secretAccessKey = "secret-access-key"
    val region = Region.US_EAST_1.toString()
    val s3StorageConfig =
      AirbyteStorageConfig.S3StorageConfig(
        accessKey = accessKey,
        secretAccessKey = secretAccessKey,
        region = region,
      )
    val toString = s3StorageConfig.toString()
    assertEquals("S3StorageConfig(accessKey=*******, secretAccessKey=*******, region=$region)", toString)
  }
}
