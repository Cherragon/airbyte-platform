/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.notification

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpsConfigurator
import com.sun.net.httpserver.HttpsServer
import io.airbyte.notification.TerminalSyncWebhook.Result
import io.airbyte.notification.config.HttpClientFactory
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyStore
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

internal class TerminalSyncWebhookTest {
  @TempDir
  lateinit var directory: Path

  @Test
  fun `validates HTTPS target and authorization syntax`() {
    assertEquals("https://example.test/receipt", TerminalSyncWebhook.validateEndpoint("https://example.test/receipt"))
    assertNull(TerminalSyncWebhook.validateEndpoint("http://example.test/receipt"))
    assertNull(TerminalSyncWebhook.validateEndpoint("https://secret@example.test/receipt"))
    assertNull(TerminalSyncWebhook.validateEndpoint("https://@example.test/receipt"))
    assertNull(TerminalSyncWebhook.validateEndpoint("https://example.test/receipt#fragment"))
    assertNull(TerminalSyncWebhook.validateEndpoint("https://example.test\\evil.test/receipt"))
    val factory = HttpClientFactory()
    val pooledClient = factory.okHttpClient()
    val machineClient = factory.terminalSyncWebhookHttpClient(pooledClient)
    assertSame(pooledClient.connectionPool, machineClient.connectionPool)
    assertEquals(5_000, machineClient.connectTimeoutMillis)
    assertEquals(15_000, machineClient.callTimeoutMillis)
    val transport = TerminalSyncWebhook(machineClient)
    assertEquals(Result.INVALID_CONFIGURATION, transport.deliver("https://example.test", "Bearer fake\r\nExtra: value", "{}"))
  }

  @Test
  fun `uses verified TLS and sends the exact body and explicit auth once`() =
    withServer { server, transport ->
      val requests = AtomicInteger()
      server.createContext("/receipt") { exchange ->
        requests.incrementAndGet()
        exchange.use {
          assertEquals("POST", it.requestMethod)
          assertEquals("Bearer fixture-token", it.requestHeaders.getFirst("Authorization"))
          assertEquals("application/json; charset=utf-8", it.requestHeaders.getFirst("Content-Type"))
          assertEquals(payload, it.requestBody.readAllBytes().toString(Charsets.UTF_8))
          it.sendResponseHeaders(204, -1)
        }
      }
      val endpoint = "https://localhost:${server.address.port}/receipt"
      assertEquals(Result.ACKNOWLEDGED, transport.deliver(endpoint, "Bearer fixture-token", payload))
      assertEquals(Result.UNREACHABLE, transport.deliver("https://127.0.0.1:${server.address.port}/receipt", null, payload))
      val factory = HttpClientFactory()
      val untrusted = TerminalSyncWebhook(factory.terminalSyncWebhookHttpClient(factory.okHttpClient()))
      assertEquals(Result.UNREACHABLE, untrusted.deliver(endpoint, null, payload))
      assertEquals(1, requests.get())
    }

  @Test
  fun `rejects HTTP errors without redirects or Retry-After followups`() =
    withServer { server, transport ->
      val requests = AtomicInteger()
      server.createContext("/status-403") { exchange -> respond(exchange, 403, requests) }
      server.createContext("/status-503") { exchange ->
        exchange.responseHeaders.add("Retry-After", "0")
        respond(exchange, 503, requests)
      }
      server.createContext("/status-307") { exchange ->
        exchange.responseHeaders.add("Location", "https://127.0.0.1:${server.address.port}/status-403")
        respond(exchange, 307, requests)
      }
      for (status in listOf(403, 503, 307)) {
        assertEquals(Result.REJECTED, transport.deliver("https://localhost:${server.address.port}/status-$status", null, payload))
      }
      assertEquals(3, requests.get())
    }

  @Test
  fun `classifies lost HTTPS acknowledgement as unknown`() =
    withServer(callTimeout = Duration.ofSeconds(2)) { server, transport ->
      val entered = CountDownLatch(1)
      val unblock = CountDownLatch(1)
      server.createContext("/timeout") { exchange ->
        exchange.use {
          it.requestBody.readAllBytes()
          entered.countDown()
          unblock.await(10, TimeUnit.SECONDS)
        }
      }
      try {
        val result = transport.deliver("https://localhost:${server.address.port}/timeout", null, payload)
        assertEquals(Result.TIMEOUT_UNKNOWN, result)
        assertEquals(0L, entered.count)
      } finally {
        unblock.countDown()
      }
    }

  private fun respond(
    exchange: HttpExchange,
    status: Int,
    requests: AtomicInteger,
  ) {
    requests.incrementAndGet()
    exchange.use {
      it.requestBody.readAllBytes()
      it.sendResponseHeaders(status, -1)
    }
  }

  private fun withServer(
    callTimeout: Duration = Duration.ofSeconds(15),
    verify: (HttpsServer, TerminalSyncWebhook) -> Unit,
  ) {
    val password = "fixture-password"
    val storePath = directory.resolve("server.p12")
    val keytool =
      ProcessBuilder(
        Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
        "-genkeypair",
        "-alias",
        "server",
        "-keyalg",
        "EC",
        "-validity",
        "1",
        "-dname",
        "CN=localhost",
        "-ext",
        "SAN=dns:localhost",
        "-storetype",
        "PKCS12",
        "-keystore",
        storePath.toString(),
        "-storepass",
        password,
      ).redirectErrorStream(true).start()
    val finished = keytool.waitFor(20, TimeUnit.SECONDS)
    if (!finished) keytool.destroyForcibly()
    assertTrue(finished)
    assertEquals(0, keytool.exitValue(), keytool.inputStream.bufferedReader().readText())

    val store = KeyStore.getInstance("PKCS12")
    Files.newInputStream(storePath).use { store.load(it, password.toCharArray()) }
    val keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
    keyManagers.init(store, password.toCharArray())
    val trustManagers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
    trustManagers.init(store)
    val trust = trustManagers.trustManagers.filterIsInstance<X509TrustManager>().single()
    val serverTls = SSLContext.getInstance("TLS")
    serverTls.init(keyManagers.keyManagers, null, null)
    val clientTls = SSLContext.getInstance("TLS")
    clientTls.init(null, arrayOf(trust), null)

    val factory = HttpClientFactory()
    val base =
      factory
        .okHttpClient()
        .newBuilder()
        .sslSocketFactory(clientTls.socketFactory, trust)
        .build()
    val client =
      factory
        .terminalSyncWebhookHttpClient(base)
        .newBuilder()
        .callTimeout(callTimeout)
        .build()
    val server = HttpsServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    server.httpsConfigurator = HttpsConfigurator(serverTls)
    server.start()
    try {
      verify(server, TerminalSyncWebhook(client))
    } finally {
      server.stop(0)
    }
  }

  private val payload: String
    get() {
      val resource = javaClass.getResource("/job-notification/terminal-sync-v1.json")
      assertNotNull(resource)
      return requireNotNull(resource).readText()
    }
}
