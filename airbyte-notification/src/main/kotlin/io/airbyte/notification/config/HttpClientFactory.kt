/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.notification.config

import io.micronaut.context.annotation.Factory
import jakarta.inject.Named
import jakarta.inject.Singleton
import okhttp3.Authenticator
import okhttp3.OkHttpClient
import java.net.Proxy
import java.time.Duration

@Factory
class HttpClientFactory {
  @Singleton
  @Named("webhookHttpClient")
  fun okHttpClient(): OkHttpClient = OkHttpClient()

  @Singleton
  @Named("terminalSyncWebhookHttpClient")
  fun terminalSyncWebhookHttpClient(
    @Named("webhookHttpClient") client: OkHttpClient,
  ): OkHttpClient =
    client
      .newBuilder()
      .connectTimeout(Duration.ofSeconds(5))
      .callTimeout(Duration.ofSeconds(15))
      .followRedirects(false)
      .followSslRedirects(false)
      .retryOnConnectionFailure(false)
      .authenticator(Authenticator.NONE)
      .proxyAuthenticator(Authenticator.NONE)
      .proxy(Proxy.NO_PROXY)
      .build()
}
