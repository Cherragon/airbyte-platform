/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.IntNode
import com.fasterxml.jackson.databind.node.TextNode
import io.airbyte.commons.json.Jsons
import io.airbyte.config.ActorDefinitionVersion
import io.airbyte.data.services.DeclarativeManifestImageVersionService
import io.airbyte.data.services.ManagedRuntimeInventory
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.domain.models.credentials.CredentialInstallation
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.airbyte.protocol.models.v0.ConnectorSpecification
import io.mockk.every
import io.mockk.mockk
import java.util.UUID

internal val POSTGRES = UUID.fromString("decd338e-5647-4c0b-adf4-da0e75f5a750")
internal val GMAIL = UUID.fromString("f7833dac-fc18-4feb-a2a9-94b22001edc6")
internal val BINDING = UUID.fromString("0b9f5a52-6c0e-4a39-9a53-0c1f4b7f1a01")
internal val ACCOUNT = AccountWorkspace(tenantId = UUID(1, 1), workspaceId = UUID(2, 2))
internal val INSTALLATION = CredentialInstallation(id = UUID(7, 7), deploymentEpoch = UUID(8, 8))
internal val RUNTIME_IMAGE = "registry.example/runtime:7.53.0@sha256:${"a".repeat(64)}"
internal val SPEC_HASH = ManagedRuntimeInventory.digest(Jsons.jsonNode(ConnectorSpecification()))
internal val SOURCE = UUID(3, 3)
internal val WORKSPACE = UUID(4, 4)

internal fun credentialVersion(definition: UUID): ActorDefinitionVersion =
  ActorDefinitionVersion()
    .withActorDefinitionId(definition)
    .withVersionId(if (definition == POSTGRES) UUID(5, 5) else UUID(6, 6))
    .withDockerRepository(if (definition == POSTGRES) "airbyte/source-postgres" else "airbyte/source-gmail")
    .withDockerImageTag(if (definition == POSTGRES) "3" else "1")
    .withSpec(ConnectorSpecification())

internal fun catalogue(config: AirbyteCredentialAuthorityConfig = ENABLED) =
  CredentialProfileCatalogue(
    config,
    ManagedRuntimeInventory(config, mockk<DeclarativeManifestImageVersionService>(relaxed = true)),
    mockk<io.airbyte.domain.services.secrets.SecretReferenceService> {
      every { getConfigWithSecretReferences(any(), any(), any()) } answers {
        io.airbyte.config.secrets
          .ConfigWithSecretReferences(secondArg(), emptyMap())
      }
    },
  )

private val profileHashes =
  CredentialProfileCatalogue
    .parse(
      checkNotNull(CredentialProfileCatalogue::class.java.getResource(CredentialProfileCatalogue.BUNDLED_CATALOGUE)).readText(),
    ).associate { it.id to ManagedRuntimeInventory.digest(Jsons.jsonNode(it)) }

internal val ENABLED =
  AirbyteCredentialAuthorityConfig(
    enabled = true,
    adapter = HttpCredentialAuthority.ADAPTER,
    installationId = INSTALLATION.id.toString(),
    deploymentEpoch = INSTALLATION.deploymentEpoch.toString(),
    controlUrl = "https://authority/control/v1",
    controlToken = "token",
    dataUrl = "https://authority",
    runtimeInventory =
      """
      {"releases":[{"releaseId":"runtime-753","repository":"registry.example/runtime","major":7,"version":"7.53.0","digest":"sha256:${"a".repeat(
        64,
      )}"}],
      "connectors":[
        {"approvalId":"pg-3","definitionId":"$POSTGRES","sourceImage":"airbyte/source-postgres:3","sourceDigest":"sha256:${"b".repeat(
        64,
      )}","specSha256":"$SPEC_HASH","profileId":"postgres.login","profileSha256":"${profileHashes.getValue("postgres.login")}"},
        {"approvalId":"gmail-1","definitionId":"$GMAIL","sourceImage":"airbyte/source-gmail:1","sourceDigest":"sha256:${"c".repeat(
        64,
      )}","specSha256":"$SPEC_HASH","profileId":"gmail.oauth","profileSha256":"${profileHashes.getValue(
        "gmail.oauth",
      )}","runtimeReleaseId":"runtime-753","manifestSha256":"${"d".repeat(
        64,
      )}","authenticators":{"/streams/0/retriever/requester/authenticator":"OAuthAuthenticator"}},
        {"approvalId":"gmail-0","definitionId":"$GMAIL","sourceImage":"airbyte/source-gmail:0","sourceDigest":"sha256:${"c".repeat(
        64,
      )}","specSha256":"$SPEC_HASH","profileId":"gmail.token.top-level","profileSha256":"${profileHashes.getValue(
        "gmail.token.top-level",
      )}","runtimeReleaseId":"runtime-753","manifestSha256":"${"d".repeat(
        64,
      )}","authenticators":{"/streams/0/retriever/requester/authenticator":"OAuthAuthenticator"}}
      ]}
      """.trimIndent(),
  )

internal val POSTGRES_ACCOUNT =
  CredentialBindingDescription(
    bindingId = BINDING,
    name = "Warehouse",
    provider = "postgres",
    kind = "username_password",
    active = true,
    issuesTokens = false,
    scopes = emptySet(),
    details = mapOf("host" to TextNode("db"), "port" to IntNode(5432)),
    parts = setOf("username", "password"),
    authorityVersion = "version-1",
  )

internal val GMAIL_ACCOUNT =
  POSTGRES_ACCOUNT.copy(
    name = "Inbox",
    provider = "google",
    kind = "oauth",
    issuesTokens = true,
    scopes = setOf("https://www.googleapis.com/auth/gmail.readonly", "openid"),
    parts = setOf("value"),
  )

internal fun json(text: String): JsonNode = Jsons.deserialize(text)
