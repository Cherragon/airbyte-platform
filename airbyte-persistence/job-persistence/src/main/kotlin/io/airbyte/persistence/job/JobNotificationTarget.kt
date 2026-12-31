/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.persistence.job

import io.airbyte.notification.TerminalSyncKafka
import io.airbyte.notification.TerminalSyncWebhook
import io.micronaut.context.annotation.ConfigurationProperties
import jakarta.annotation.PostConstruct
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.HexFormat
import java.util.UUID

@ConfigurationProperties("airbyte.job-notifications")
class JobNotificationTarget {
  var enabled = false
  var workspaceId: UUID? = null
  var targetId: UUID? = null
  var webhookUrl = ""
  var webhookAuthorization = ""
  var kafkaBootstrapServers = ""
  var kafkaTopic = ""
  var kafkaSecurityProtocol = "PLAINTEXT"
  var kafkaSaslMechanism = ""
  var kafkaSaslJaasConfig = ""

  var endpoint: String? = null
    private set
  var kafka: TerminalSyncKafka.Target? = null
    private set
  var fingerprint: String? = null
    private set

  val authorization: String?
    get() = webhookAuthorization.ifEmpty { null }

  @PostConstruct
  fun validate() {
    if (!enabled) return
    require(workspaceId != null && targetId != null) { "Job notifications require workspace and target IDs" }
    val webhook = requireNotNull(TerminalSyncWebhook.validateEndpoint(webhookUrl)) { "Invalid job notification webhook" }
    require(TerminalSyncWebhook.isValidAuthorization(authorization)) { "Invalid job notification authorization" }
    val fallback =
      if (kafkaBootstrapServers.isNotEmpty() || kafkaTopic.isNotEmpty() ||
        kafkaSaslMechanism.isNotEmpty() || kafkaSaslJaasConfig.isNotEmpty() || kafkaSecurityProtocol != "PLAINTEXT"
      ) {
        TerminalSyncKafka
          .Target(
            kafkaBootstrapServers,
            kafkaTopic,
            kafkaSecurityProtocol,
            kafkaSaslMechanism.ifEmpty { null },
            kafkaSaslJaasConfig.ifEmpty { null },
          ).also { require(it.isValid()) { "Invalid job notification Kafka target" } }
      } else {
        null
      }
    val route = listOf(workspaceId, targetId, webhook, fallback?.bootstrapServers, fallback?.topic, fallback?.securityProtocol)
    fingerprint =
      HexFormat.of().formatHex(
        MessageDigest.getInstance("SHA-256").digest(route.joinToString("\u0000").toByteArray(StandardCharsets.UTF_8)),
      )
    endpoint = webhook
    kafka = fallback
  }
}
