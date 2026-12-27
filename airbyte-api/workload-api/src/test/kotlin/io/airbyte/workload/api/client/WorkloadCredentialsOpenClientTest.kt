/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workload.api.client

import io.airbyte.api.client.ApiException
import io.airbyte.commons.jackson.MoreMappers
import io.airbyte.metrics.MetricClient
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenRequest
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import okhttp3.OkHttpClient
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import retrofit2.Retrofit
import retrofit2.converter.jackson.JacksonConverterFactory
import retrofit2.create
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class WorkloadCredentialsOpenClientTest {
  private lateinit var server: MockWebServer
  private lateinit var meterRegistry: SimpleMeterRegistry
  private lateinit var client: WorkloadApiClient

  @BeforeEach
  fun setUp() {
    server = MockWebServer()
    server.start()
    meterRegistry = SimpleMeterRegistry()
    val api =
      Retrofit
        .Builder()
        .client(OkHttpClient.Builder().retryOnConnectionFailure(false).build())
        .baseUrl(server.url("/api/v1/workload/"))
        .addConverterFactory(JacksonConverterFactory.create(MoreMappers.initMapper()))
        .build()
        .create<WorkloadApi>()
    client =
      WorkloadApiClient(
        metricClient = MetricClient(meterRegistry),
        api = api,
        retryConfig = RetryPolicyConfig(delay = 1.milliseconds, maxRetries = 1, jitterFactor = 0.0),
        credentialsOpenRetryConfig =
          RetryPolicyConfig(delay = 1.milliseconds, maxBackoff = 4.milliseconds, maxRetries = 7, jitterFactor = 0.0),
      )
  }

  @AfterEach
  fun tearDown() {
    server.shutdown()
    meterRegistry.close()
  }

  @Test
  fun `an outage is retried`() {
    repeat(7) { server.enqueue(MockResponse().setResponseCode(503)) }
    server.enqueue(jsonResponse(200, """{"authorityUrl": "https://authority", "allowHttp": false, "attempts": []}"""))

    assertEquals("https://authority", client.workloadCredentialsOpen(request).authorityUrl)
    assertEquals(8, server.requestCount)
  }

  @Test
  fun `the pauses cover a restart of two minutes`() {
    val pauses = generateSequence(CREDENTIALS_OPEN_RETRIES.delay) { minOf(it * 2, CREDENTIALS_OPEN_RETRIES.maxBackoff!!) }
    assertEquals(120.seconds, pauses.take(CREDENTIALS_OPEN_RETRIES.maxRetries).reduce { total, pause -> total + pause })
  }

  @Test
  fun `a refusal says why and is not retried`() {
    server.enqueue(jsonResponse(422, """{"status": 422, "title": "unprocessable-entity", "data": {"message": "Reconnect the account."}}"""))

    val error = assertThrows<ApiException> { client.workloadCredentialsOpen(request) }

    assertEquals(422, error.statusCode)
    assertEquals("Reconnect the account.", error.message)
    assertEquals(1, server.requestCount)
  }

  @Test
  fun `an error without a message still fails as one`() {
    server.enqueue(MockResponse().setResponseCode(409).setBody("not json"))

    assertEquals(409, assertThrows<ApiException> { client.workloadCredentialsOpen(request) }.statusCode)
  }

  private val request = WorkloadCredentialsOpenRequest("workload", emptyList())

  private fun jsonResponse(
    status: Int,
    body: String,
  ): MockResponse =
    MockResponse()
      .setResponseCode(status)
      .setHeader("Content-Type", "application/json")
      .setBody(body)
}
