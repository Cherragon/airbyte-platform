/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.initContainer.hydration

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.node.TextNode
import io.airbyte.api.client.ApiException
import io.airbyte.commons.json.Jsons
import io.airbyte.config.secrets.AccountCredentialReference
import io.airbyte.initContainer.system.FileClient
import io.airbyte.micronaut.runtime.AirbyteContextConfig
import io.airbyte.workers.hydration.AccountCredentialException
import io.airbyte.workers.hydration.AccountRefusedException
import io.airbyte.workload.api.client.WorkloadApiClient
import io.airbyte.workload.api.domain.WorkloadCredentialAttempt
import io.airbyte.workload.api.domain.WorkloadCredentialMode
import io.airbyte.workload.api.domain.WorkloadCredentialValueFormat
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenRequest
import io.airbyte.workload.api.domain.WorkloadCredentialsOpenResponse
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.slf4j.LoggerFactory
import java.security.MessageDigest
import java.time.OffsetDateTime
import java.util.Base64
import java.util.HexFormat
import java.util.UUID

class WorkloadCredentialHydratorTest {
  private val workloadApi: WorkloadApiClient = mockk()
  private val authority: CredentialAuthorityDataClient = mockk()
  private val files = mutableMapOf<String, String>()
  private val fileClient: FileClient =
    mockk {
      every { managedManifestSha256() } returns null
      every { writeInputFile(any(), any(), any()) } answers { files["${thirdArg<String>()}/${firstArg<String>()}"] = secondArg() }
    }
  private val request = slot<WorkloadCredentialsOpenRequest>()
  private val bindingId = UUID.randomUUID()

  /** The same values are in tools/credential-fixture/test_fixture.py. */
  @Test
  fun `the digest is of the secret's bytes, not of its text`() {
    val secret = LaunchSecret(ByteArray(32) { it.toByte() })

    assertEquals("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8", secret.value)
    assertEquals("630dcd2966c4336691125448bbb25b4ff412a49c732db2c8abc1b8581bd710dd", secret.digest)
    assertEquals("ea866a757e4c38babfa8127cbe9a409d3e1f93a00ff1488ff735fcf917afffd0", sha256(secret.value.toByteArray()))
    assertFalse(secret.value in secret.toString())
    assertThrows<IllegalArgumentException> { LaunchSecret(ByteArray(31)) }
  }

  @Test
  fun `a login is collected once and split into its parts`() {
    opens(WorkloadCredentialMode.MATERIAL)
    val secret = slot<String>()
    every { authority.resolve(any(), any(), capture(secret)) } returns
      mapOf("username" to TextNode.valueOf("reader"), "password" to TextNode.valueOf("hunter2"))

    val values = hydrator().valuesFor(references("postgres.login", "/username" to "username", "/password" to "password"))

    assertEquals(mapOf("/username" to "reader", "/password" to "hunter2"), values.map { it.key.toString() to it.value.asText() }.toMap())
    verify(exactly = 1) { authority.resolve(any(), any(), any()) }
    val sent = request.captured.credentials.single()
    assertEquals(digestOf(secret.captured), sent.authenticationDigest)
    assertTrue(secret.captured.matches(Regex("[A-Za-z0-9_-]{43}")))
    assertTrue(files.isEmpty())
  }

  @Test
  fun `neither a credential nor a launch secret is logged or put in an error`() {
    val root = LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME) as Logger
    val level = root.level
    val logged = ListAppender<ILoggingEvent>().apply { start() }
    root.level = Level.DEBUG
    root.addAppender(logged)
    val launchSecrets = mutableListOf<String>()
    val errors =
      try {
        opens(WorkloadCredentialMode.MATERIAL, materialFieldTypes = mapOf("/key" to "OBJECT"))
        // The same value once as approved and once in a form that is refused.
        every { authority.resolve(any(), any(), capture(launchSecrets)) } returnsMany
          listOf(mapOf("value" to Jsons.jsonNode(mapOf("private_key" to "hunter2"))), mapOf("value" to TextNode.valueOf("hunter2")))
        hydrator().valuesFor(references("fixture.service_account", "/key" to "value"))
        listOf(assertThrows<AccountCredentialException> { hydrator().valuesFor(references("fixture.service_account", "/key" to "value")) })
      } finally {
        root.detachAppender(logged)
        root.level = level
      }

    // The mocks log the calls they get, which the real client does not.
    val lines = logged.list.filterNot { it.loggerName.startsWith("io.mockk") }.map { "${it.loggerName}: ${it.formattedMessage}" }
    val text = (lines + errors.map { it.stackTraceToString() }).joinToString("\n")
    assertTrue("Opened access to 1 connected account(s)." in text)
    assertEquals(2, launchSecrets.size)
    (launchSecrets + "hunter2").forEach { secret -> assertEquals(emptyList<String>(), text.lines().filter { secret in it }) }
  }

  @Test
  fun `public username must agree with material before it can reach the source`() {
    val original = opens(WorkloadCredentialMode.MATERIAL)
    val attempt =
      original.attempts.single().copy(
        profileId = "postgres.login",
        expectedMaterial = mapOf("username" to TextNode.valueOf("reader")),
      )
    every { workloadApi.workloadCredentialsOpen(any()) } returns original.copy(attempts = listOf(attempt))
    every { authority.resolve(any(), any(), any()) } returns
      mapOf("username" to TextNode.valueOf("wrong-user"), "password" to TextNode.valueOf("password"))

    assertThrows<AccountCredentialException> {
      hydrator().valuesFor(references("postgres.login", "/username" to "username", "/password" to "password"))
    }
    assertTrue(files.isEmpty())
  }

  @Test
  fun `a renewable login gives the connector a file and placeholders`() {
    val opened = opens(WorkloadCredentialMode.RENEWABLE_TOKEN, caCertificate = "PEM")

    val values = hydrator().valuesFor(references("gmail.oauth", "/credentials/client_id" to "value"))

    assertEquals(TextNode.valueOf(MANAGED_CREDENTIAL_PLACEHOLDER), values.values.single())
    assertEquals("PEM", files["/managed-credentials/managedCredentialsCa.pem"])
    val file = Jsons.deserialize(files.getValue("/managed-credentials/managedCredentials.json"))
    val oauth = file.path("oauth")
    assertEquals(2, file.path("version").asInt())
    assertEquals("READ", file.path("scope").path("operation").asText())
    assertEquals("https://authority/v1/credentials/token", oauth.path("token_url").asText())
    assertEquals(
      opened.attempts
        .single()
        .attemptId
        .toString(),
      oauth.path("client_id").asText(),
    )
    assertEquals("/managed-credentials/managedCredentialsCa.pem", oauth.path("ca_file").asText())
    assertEquals(
      request.captured.credentials
        .single()
        .authenticationDigest,
      digestOf(oauth.path("client_secret").asText()),
    )
    assertFalse(oauth.has("allow_http"))
  }

  @Test
  fun `the connector may use an unencrypted address only when Airbyte allows it`() {
    opens(WorkloadCredentialMode.RENEWABLE_TOKEN, authorityUrl = "http://authority", allowHttp = true)

    hydrator().valuesFor(references("gmail.oauth", "/credentials/client_id" to "value"))

    val oauth = Jsons.deserialize(files.getValue("/managed-credentials/managedCredentials.json")).path("oauth")
    assertEquals("http://authority/v1/credentials/token", oauth.path("token_url").asText())
    assertEquals(true, oauth.path("allow_http").booleanValue())
  }

  @Test
  fun `a structured credential is overlaid in the exact approved format`() {
    val value = Jsons.deserialize("""{"type":"service_account","project_id":"fixture"}""")
    opens(
      WorkloadCredentialMode.MATERIAL,
      materialFieldTypes = mapOf("/object" to "OBJECT", "/serialized" to "JSON_STRING"),
      materialValueFormat = WorkloadCredentialValueFormat.JSON_OBJECT,
    )
    every { authority.resolve(any(), any(), any()) } returns mapOf("value" to value)
    val result = hydrator().valuesFor(references("fixture.service_account", "/object" to "value", "/serialized" to "value"))
    assertEquals(value, result.getValue(JsonPointer.compile("/object")))
    assertEquals(value, Jsons.deserialize(result.getValue(JsonPointer.compile("/serialized")).asText()))
    verify(exactly = 1) { authority.resolve(any(), match { it.materialValueFormat == WorkloadCredentialValueFormat.JSON_OBJECT }, any()) }

    assertThrows<AccountCredentialException> {
      hydrator().valuesFor(references("fixture.service_account", "/unauthorized" to "value"))
    }
    // A pointer absent from the receipt must fail before Account is called again.
    verify(exactly = 1) { authority.resolve(any(), any(), any()) }
    opens(WorkloadCredentialMode.MATERIAL, materialFieldTypes = mapOf("/object" to "STRING"))
    assertThrows<AccountCredentialException> {
      hydrator().valuesFor(references("fixture.service_account", "/object" to "value"))
    }
    assertTrue(files.isEmpty())
  }

  @Test
  fun `JSON string material keeps the native request and the original JSON text`() {
    val value = TextNode.valueOf("""{"type": "service_account", "private_key":"line1\nline2"}""")
    opens(WorkloadCredentialMode.MATERIAL, materialFieldTypes = mapOf("/json" to "JSON_STRING"))
    every { authority.resolve(any(), any(), any()) } returns mapOf("value" to value)
    assertEquals(value, hydrator().valuesFor(references("fixture.service_account", "/json" to "value")).values.single())
    verify(exactly = 1) { authority.resolve(any(), match { it.materialValueFormat == WorkloadCredentialValueFormat.NATIVE }, any()) }
    assertTrue(files.isEmpty())
  }

  @Test
  fun `an object projection cannot be attached to a token or a text-only receipt`() {
    for (mode in listOf(WorkloadCredentialMode.MATERIAL, WorkloadCredentialMode.RENEWABLE_TOKEN)) {
      opens(mode, materialFieldTypes = mapOf("/value" to "STRING"), materialValueFormat = WorkloadCredentialValueFormat.JSON_OBJECT)
      assertThrows<AccountCredentialException> { hydrator().valuesFor(references("fixture.invalid", "/value" to "value")) }
    }
    verify(exactly = 0) { authority.resolve(any(), any(), any()) }
    assertTrue(files.isEmpty())
  }

  @Test
  fun `a missing part is an error, not an empty field`() {
    opens(WorkloadCredentialMode.MATERIAL)
    every { authority.resolve(any(), any(), any()) } returns mapOf("password" to TextNode.valueOf("hunter2"))

    val error =
      assertThrows<AccountCredentialException> { hydrator().valuesFor(references("postgres.login", "/username" to "username")) }

    assertFalse(error.message!!.contains("hunter2"))
  }

  @Test
  fun `only a refusal of the account is reported as one`() {
    val references = references("postgres.login", "/username" to "username")
    every { workloadApi.workloadCredentialsOpen(any()) } throws ApiException(422, "url", "Reconnect the account.")
    assertEquals("Reconnect the account.", assertThrows<AccountRefusedException> { hydrator().valuesFor(references) }.message)

    for (status in listOf(409, 503)) {
      every { workloadApi.workloadCredentialsOpen(any()) } throws ApiException(status, "url", "Not the account")
      assertEquals("Not the account", assertThrows<ApiException> { hydrator().valuesFor(references) }.message)
    }
  }

  private fun hydrator() = WorkloadCredentialHydrator(workloadApi, authority, fileClient, AirbyteContextConfig(workloadId = "workload"))

  private fun references(
    profileId: String,
    vararg fields: Pair<String, String>,
  ) = fields.associate { (pointer, part) -> JsonPointer.compile(pointer) to AccountCredentialReference(bindingId, profileId, part) }

  private fun opens(
    mode: WorkloadCredentialMode,
    caCertificate: String? = null,
    materialFieldTypes: Map<String, String> = mapOf("/username" to "STRING", "/password" to "STRING"),
    authorityUrl: String = "https://authority",
    allowHttp: Boolean = false,
    materialValueFormat: WorkloadCredentialValueFormat = WorkloadCredentialValueFormat.NATIVE,
  ): WorkloadCredentialsOpenResponse {
    val attemptId = UUID.randomUUID()
    val now = OffsetDateTime.now()

    fun responseFor(profileId: String) =
      WorkloadCredentialsOpenResponse(
        authorityUrl = authorityUrl,
        caCertificate = caCertificate,
        allowHttp = allowHttp,
        attempts =
          listOf(
            WorkloadCredentialAttempt(
              attemptId = attemptId,
              bindingId = bindingId,
              profileId = profileId,
              mode = mode,
              tenantId = UUID(1, 1),
              accountWorkspaceId = UUID(2, 2),
              expiresAt = now.plusHours(1),
              scope =
                if (mode == WorkloadCredentialMode.RENEWABLE_TOKEN) {
                  Jsons.jsonNode(
                    mapOf(
                      "operation" to "READ",
                      "workload_id" to "workload",
                      "airbyte_workspace_id" to UUID(3, 3).toString(),
                      "source_id" to UUID(4, 4).toString(),
                      "definition_id" to UUID(5, 5).toString(),
                      "definition_version_id" to UUID(6, 6).toString(),
                      "runtime_release_id" to "cdk-753",
                      "runtime_version" to "7.53.0",
                      "manifest_sha256" to "a".repeat(64),
                      "credential_ref" to bindingId.toString(),
                      "authenticators" to mapOf("/streams/0/retriever/requester/authenticator" to "OAuthAuthenticator"),
                      "mode" to "delegated_token",
                      "admission" to
                        mapOf(
                          "operation_id" to UUID(7, 7).toString(),
                          "connection_id" to UUID(8, 8).toString(),
                          "attempt_id" to attemptId.toString(),
                          "tenant_id" to UUID(1, 1).toString(),
                          "workspace_id" to UUID(2, 2).toString(),
                        ),
                    ),
                  )
                } else {
                  null
                },
              materialFieldTypes = if (mode == WorkloadCredentialMode.MATERIAL) materialFieldTypes else emptyMap(),
              materialValueFormat = materialValueFormat,
            ),
          ),
      )
    every { workloadApi.workloadCredentialsOpen(capture(request)) } answers {
      responseFor(
        request.captured.credentials
          .single()
          .profileId,
      )
    }
    return responseFor("")
  }

  /** As the authority does it: over the bytes that the secret encodes. */
  private fun digestOf(secret: String) = sha256(Base64.getUrlDecoder().decode(secret))

  private fun sha256(bytes: ByteArray) = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
}
