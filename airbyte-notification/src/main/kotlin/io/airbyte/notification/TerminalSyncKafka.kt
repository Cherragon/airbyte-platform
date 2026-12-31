/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.notification

import jakarta.annotation.PreDestroy
import jakarta.inject.Singleton
import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.config.SaslConfigs
import org.apache.kafka.common.config.SslConfigs
import org.apache.kafka.common.errors.AuthenticationException
import org.apache.kafka.common.errors.AuthorizationException
import org.apache.kafka.common.errors.BootstrapResolutionException
import org.apache.kafka.common.errors.InterruptException
import org.apache.kafka.common.errors.InvalidTopicException
import org.apache.kafka.common.errors.RecordTooLargeException
import org.apache.kafka.common.errors.SslAuthenticationException
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import org.apache.kafka.common.errors.TimeoutException as KafkaTimeoutException

/** Publishes the exact persisted terminal sync receipt using one lazily created producer. */
@Singleton
class TerminalSyncKafka {
  data class Target(
    val bootstrapServers: String,
    val topic: String,
    val securityProtocol: String = "PLAINTEXT",
    val saslMechanism: String? = null,
    val saslJaasConfig: String? = null,
  ) {
    fun isValid(): Boolean {
      if (topic == "." || topic == ".." || !TOPIC.matches(topic)) return false
      if (!bootstrapServers.split(',').all { validBroker(it.trim()) }) return false
      return when (securityProtocol) {
        "PLAINTEXT", "SSL" -> saslMechanism == null && saslJaasConfig == null
        "SASL_SSL" -> {
          val module =
            when (saslMechanism) {
              "PLAIN" -> "org.apache.kafka.common.security.plain.PlainLoginModule"
              "SCRAM-SHA-256", "SCRAM-SHA-512" -> "org.apache.kafka.common.security.scram.ScramLoginModule"
              else -> return false
            }
          saslJaasConfig?.trim()?.startsWith("$module required ") == true
        }
        else -> false
      }
    }

    override fun toString(): String = "TerminalSyncKafka.Target"

    private fun validBroker(address: String): Boolean {
      val port =
        BROKER
          .matchEntire(address)
          ?.groupValues
          ?.get(1)
          ?.toIntOrNull()
      return port != null && port in 1..65535
    }
  }

  enum class Result {
    ACKNOWLEDGED,
    REJECTED,
    UNREACHABLE,
    TIMEOUT_UNKNOWN,
    IO_UNKNOWN,
    INVALID_CONFIGURATION,
  }

  private var current: Pair<Target, KafkaProducer<String, String>>? = null
  private var retiring = false
  private var closed = false

  fun deliver(
    target: Target,
    connectionId: UUID,
    payload: String,
  ): Result {
    if (!target.isValid()) return Result.INVALID_CONFIGURATION

    val deadline = System.nanoTime() + SEND_BUDGET.toNanos()
    val producer =
      try {
        producerFor(target) ?: return Result.UNREACHABLE
      } catch (_: KafkaException) {
        return Result.INVALID_CONFIGURATION
      }

    if (deadline - System.nanoTime() <= 0) return Result.UNREACHABLE
    return try {
      val receipt = producer.send(ProducerRecord(target.topic, connectionId.toString(), payload))
      val remaining = (deadline - System.nanoTime()).coerceAtLeast(0)
      receipt.get(remaining, TimeUnit.NANOSECONDS)
      Result.ACKNOWLEDGED
    } catch (_: InterruptedException) {
      Thread.currentThread().interrupt()
      Result.IO_UNKNOWN
    } catch (_: TimeoutException) {
      Result.TIMEOUT_UNKNOWN
    } catch (e: ExecutionException) {
      classifyFailure(producer, e.cause)
    } catch (e: KafkaException) {
      classifyFailure(producer, e)
    } catch (_: IllegalStateException) {
      Result.IO_UNKNOWN
    }
  }

  private fun classifyFailure(
    producer: KafkaProducer<String, String>,
    failure: Throwable?,
  ): Result =
    when (failure) {
      is BootstrapResolutionException, is SslAuthenticationException -> {
        discard(producer)
        Result.UNREACHABLE
      }
      is AuthenticationException -> {
        discard(producer)
        Result.REJECTED
      }
      is AuthorizationException, is InvalidTopicException, is RecordTooLargeException -> Result.REJECTED
      is KafkaTimeoutException -> Result.TIMEOUT_UNKNOWN
      is InterruptException -> {
        Thread.currentThread().interrupt()
        Result.IO_UNKNOWN
      }
      else -> Result.IO_UNKNOWN
    }

  @Synchronized
  private fun producerFor(target: Target): KafkaProducer<String, String>? {
    if (closed || retiring) return null
    current?.let { (activeTarget, producer) ->
      return producer.takeIf { activeTarget == target }
    }

    val properties =
      mutableMapOf<String, Any>(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to target.bootstrapServers,
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
        ProducerConfig.CLIENT_ID_CONFIG to "airbyte-terminal-sync-notifications",
        ProducerConfig.ACKS_CONFIG to "all",
        ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
        ProducerConfig.LINGER_MS_CONFIG to 0,
        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG to 5_000,
        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG to 14_000,
        ProducerConfig.MAX_BLOCK_MS_CONFIG to 5_000L,
        CommonClientConfigs.BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG to 4_000L,
        CommonClientConfigs.ENABLE_METRICS_PUSH_CONFIG to false,
        CommonClientConfigs.SECURITY_PROTOCOL_CONFIG to target.securityProtocol,
        SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG to "https",
      )
    target.saslMechanism?.let { properties[SaslConfigs.SASL_MECHANISM] = it }
    target.saslJaasConfig?.let { properties[SaslConfigs.SASL_JAAS_CONFIG] = it }
    return KafkaProducer<String, String>(properties).also { current = target to it }
  }

  @Synchronized
  private fun discard(producer: KafkaProducer<String, String>) {
    if (current?.second !== producer || retiring) return
    retiring = true
    // Kafka joins its I/O thread even on a zero-timeout close. Do not put that join on the delivery deadline.
    Thread.startVirtualThread {
      try {
        producer.close(Duration.ZERO)
      } catch (_: KafkaException) {
        // The transport already returned a safe failure code.
      } finally {
        synchronized(this) {
          current = null
          retiring = false
        }
      }
    }
  }

  @PreDestroy
  @Synchronized
  fun close() {
    closed = true
    current?.second?.let(::discard)
  }

  companion object {
    private val TOPIC = Regex("[a-zA-Z0-9._-]{1,249}")
    private val BROKER = Regex("(?:[a-zA-Z0-9.-]+|\\[[a-fA-F0-9:.]+]):([0-9]{1,5})")
    private val SEND_BUDGET = Duration.ofSeconds(20)
  }
}
