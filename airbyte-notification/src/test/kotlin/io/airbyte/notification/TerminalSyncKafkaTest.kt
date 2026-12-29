/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.notification

import io.airbyte.notification.TerminalSyncKafka.Result
import io.airbyte.notification.TerminalSyncKafka.Target
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTimeout
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import java.net.InetAddress
import java.net.ServerSocket
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit

internal class TerminalSyncKafkaTest {
  @Test
  fun `validates configured broker endpoints and supported secure auth`() {
    assertTrue(Target("broker.test:9092,[::1]:9092", "receipts-v1").isValid())
    assertFalse(Target("broker.test:0", "receipts-v1").isValid())
    assertFalse(Target("https://broker.test:9092", "receipts-v1").isValid())
    assertFalse(Target("broker.test:9092", "..").isValid())
    val config = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"fake\" password=\"fixture-secret\";"
    val secured = Target("broker.test:9093", "receipts-v1", "SASL_SSL", "PLAIN", config)
    assertTrue(secured.isValid())
    assertFalse(secured.copy(securityProtocol = "PLAINTEXT").isValid())
    assertFalse(secured.copy(saslJaasConfig = null).isValid())
    assertFalse(secured.toString().contains("fixture-secret"))
    assertFalse(secured.toString().contains("broker.test"))
  }

  @Test
  fun `bounds delivery with no broker acknowledgement`() {
    ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")).use { socket ->
      val transport = TerminalSyncKafka()
      try {
        assertTimeout(Duration.ofSeconds(15)) {
          val result =
            transport.deliver(Target("127.0.0.1:${socket.localPort}", "receipts-v1"), UUID.randomUUID(), "{}")
          assertEquals(Result.TIMEOUT_UNKNOWN, result)
        }
      } finally {
        transport.close()
      }
    }
  }

  @Test
  @EnabledIfEnvironmentVariable(named = "AB_TERMINAL_SYNC_TEST_KAFKA_BOOTSTRAP", matches = ".+")
  fun `acknowledges broker writes with exact JSON and connection key`() {
    val broker = requireNotNull(System.getenv("AB_TERMINAL_SYNC_TEST_KAFKA_BOOTSTRAP"))
    val topic = "airbyte-terminal-sync-test-${UUID.randomUUID()}"
    val connectionId = UUID.randomUUID()
    val payload = requireNotNull(javaClass.getResource("/job-notification/terminal-sync-v1.json")).readText()
    val transport = TerminalSyncKafka()
    Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to broker)).use { admin ->
      try {
        admin.createTopics(listOf(NewTopic(topic, 2, 1))).all().get(10, TimeUnit.SECONDS)
        assertEquals(Result.ACKNOWLEDGED, transport.deliver(Target(broker, topic), connectionId, payload))
        assertEquals(Result.ACKNOWLEDGED, transport.deliver(Target(broker, topic), connectionId, payload))
        val config =
          mapOf(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker,
            ConsumerConfig.GROUP_ID_CONFIG to topic,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
          )
        KafkaConsumer<String, String>(config).use { consumer ->
          consumer.subscribe(listOf(topic))
          val deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos()
          val records =
            buildList {
              while (size < 2 && System.nanoTime() < deadline) {
                addAll(consumer.poll(Duration.ofMillis(500)))
              }
            }
          assertEquals(listOf(payload, payload), records.map { it.value() })
          assertEquals(listOf(connectionId.toString(), connectionId.toString()), records.map { it.key() })
          assertEquals(1, records.map { it.partition() }.toSet().size)
          assertEquals(listOf(0L, 1L), records.map { it.offset() })
        }
      } finally {
        transport.close()
        admin.deleteTopics(listOf(topic)).all().get(10, TimeUnit.SECONDS)
      }
    }
  }
}
