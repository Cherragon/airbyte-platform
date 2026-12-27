/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workers.hydration

import com.fasterxml.jackson.core.JsonPointer
import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.config.secrets.AccountCredentialReference

/** Provides the value of each field that refers to a connected account at the credential authority. */
fun interface AccountCredentialHydrator {
  fun valuesFor(references: Map<JsonPointer, AccountCredentialReference>): Map<JsonPointer, JsonNode>
}
