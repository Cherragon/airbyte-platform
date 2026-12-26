/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.IntNode
import com.fasterxml.jackson.databind.node.TextNode
import io.airbyte.commons.json.Jsons
import io.airbyte.domain.models.credentials.AccountWorkspace
import io.airbyte.domain.models.credentials.CredentialBindingDescription
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import java.util.UUID

internal val POSTGRES = UUID.fromString("decd338e-5647-4c0b-adf4-da0e75f5a750")
internal val GMAIL = UUID.fromString("f7833dac-fc18-4feb-a2a9-94b22001edc6")
internal val BINDING = UUID.fromString("0b9f5a52-6c0e-4a39-9a53-0c1f4b7f1a01")
internal val ACCOUNT = AccountWorkspace(tenantId = UUID(1, 1), workspaceId = UUID(2, 2))
internal val RUNTIME_IMAGE = "example/runtime:7.53.0-1@sha256:${"a".repeat(64)}"
internal val ENABLED =
  AirbyteCredentialAuthorityConfig(
    enabled = true,
    controlUrl = "https://authority/control/v1",
    controlToken = "token",
    dataUrl = "https://authority",
    runtimeImage = RUNTIME_IMAGE,
  )

internal val POSTGRES_ACCOUNT =
  CredentialBindingDescription(
    bindingId = BINDING,
    name = "Warehouse",
    provider = "postgres",
    kind = "username_password",
    active = true,
    scopes = emptySet(),
    details = mapOf("host" to TextNode("db"), "port" to IntNode(5432)),
    parts = setOf("username", "password"),
  )

internal val GMAIL_ACCOUNT =
  POSTGRES_ACCOUNT.copy(
    name = "Inbox",
    provider = "google",
    kind = "oauth",
    scopes = setOf("https://www.googleapis.com/auth/gmail.readonly", "openid"),
    parts = setOf("value"),
  )

internal fun json(text: String): JsonNode = Jsons.deserialize(text)
