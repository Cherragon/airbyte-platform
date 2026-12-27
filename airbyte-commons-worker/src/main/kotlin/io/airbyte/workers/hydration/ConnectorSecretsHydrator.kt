/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.workers.hydration

import com.fasterxml.jackson.databind.JsonNode
import io.airbyte.api.client.AirbyteApiClient
import io.airbyte.api.client.model.generated.ScopeType
import io.airbyte.api.client.model.generated.SecretPersistenceConfig
import io.airbyte.api.client.model.generated.SecretPersistenceConfigGetRequestBody
import io.airbyte.api.client.model.generated.SecretStorageIdRequestBody
import io.airbyte.config.secrets.AccountCredentialReference
import io.airbyte.config.secrets.AccountCredentialReferences
import io.airbyte.config.secrets.ConfigWithSecretReferences
import io.airbyte.config.secrets.SecretsHelpers
import io.airbyte.config.secrets.SecretsRepositoryReader
import io.airbyte.config.secrets.persistence.RuntimeSecretPersistenceFactory
import io.airbyte.config.secrets.persistence.SecretPersistence
import io.airbyte.workers.helper.toConfigModel
import io.airbyte.workers.helper.toModel
import java.io.IOException
import java.util.UUID

/**
 * Performs secrets hydration of raw JSON connector configs.
 */
class ConnectorSecretsHydrator(
  private val secretsRepositoryReader: SecretsRepositoryReader,
  private val airbyteApiClient: AirbyteApiClient,
  private val useRuntimeSecretPersistence: Boolean,
  private val environmentSecretPersistence: SecretPersistence,
  private val runtimeSecretPersistenceFactory: RuntimeSecretPersistenceFactory,
  private val accountCredentialHydrator: AccountCredentialHydrator? = null,
) {
  fun getPersistenceByStorageId(secretStorageId: UUID): SecretPersistence {
    val secretStorageRead = airbyteApiClient.secretStorageApi.getSecretStorage(SecretStorageIdRequestBody(secretStorageId))
    // TODO: Check if the secret storage on the environment actually corresponds to the secret storage we're requesting.
    // https://github.com/airbytehq/airbyte-internal-issues/issues/13689
    return if (secretStorageRead.isConfiguredFromEnvironment) {
      environmentSecretPersistence
    } else {
      runtimeSecretPersistenceFactory.create(secretStorageRead.toConfigModel())
    }
  }

  // Closes a persistence that getPersistenceByStorageId built for one store. The environment one is shared, so it stays open.
  fun release(persistence: SecretPersistence) {
    if (persistence !== environmentSecretPersistence) {
      (persistence as? AutoCloseable)?.close()
    }
  }

  private fun getLegacyPersistenceByOrgId(organizationId: UUID): SecretPersistence {
    val secretPersistenceConfig: SecretPersistenceConfig
    try {
      secretPersistenceConfig =
        airbyteApiClient.secretPersistenceConfigApi.getSecretsPersistenceConfig(
          SecretPersistenceConfigGetRequestBody(ScopeType.ORGANIZATION, organizationId),
        )
    } catch (e: IOException) {
      throw RuntimeException(e)
    }

    return runtimeSecretPersistenceFactory.create(secretPersistenceConfig.toModel())
  }

  private fun getPersistenceMap(
    config: ConfigWithSecretReferences,
    context: SecretHydrationContext,
  ): Map<UUID?, SecretPersistence> {
    val secretStorageIds = SecretsHelpers.SecretReferenceHelpers.getSecretStorageIdsFromConfig(config)
    return secretStorageIds.associate { secretStorageId ->
      val persistence =
        when {
          secretStorageId != null -> getPersistenceByStorageId(secretStorageId)
          useRuntimeSecretPersistence -> getLegacyPersistenceByOrgId(context.organizationId)
          else -> environmentSecretPersistence
        }
      secretStorageId to persistence
    }
  }

  fun hydrateConfig(
    config: ConfigWithSecretReferences,
    context: SecretHydrationContext,
  ): JsonNode? {
    val accountCredentials = AccountCredentialReferences.find(config.originalConfig)
    if (accountCredentials.isEmpty()) return hydrateFromSecretStorage(config, context)

    check(context.isSource) { "Only sources can use connected accounts." }
    val hydrator = checkNotNull(accountCredentialHydrator) { "Connected accounts cannot be used here." }
    val otherSecrets =
      config.copy(
        referencedSecrets =
          config.referencedSecrets.filterValues { AccountCredentialReference.parse(it.secretCoordinate.fullCoordinate) == null },
      )
    return hydrateFromSecretStorage(otherSecrets, context)?.let {
      AccountCredentialReferences.withoutAdmissionContext(AccountCredentialReferences.replace(it, hydrator.valuesFor(accountCredentials)))
    }
  }

  private fun hydrateFromSecretStorage(
    config: ConfigWithSecretReferences,
    context: SecretHydrationContext,
  ): JsonNode? {
    val secretPersistenceMap = getPersistenceMap(config, context)
    return secretsRepositoryReader.hydrateConfig(config, secretPersistenceMap)
  }
}
