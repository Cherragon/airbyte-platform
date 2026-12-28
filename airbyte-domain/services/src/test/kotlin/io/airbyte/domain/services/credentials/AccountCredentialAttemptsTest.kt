/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.google.protobuf.ByteString
import com.google.protobuf.DescriptorProtos.FileDescriptorProto
import com.google.protobuf.Descriptors.FileDescriptor
import com.google.protobuf.DynamicMessage
import com.google.protobuf.TextFormat
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialOperation
import io.grpc.Metadata
import io.grpc.MethodDescriptor
import io.grpc.ServerServiceDefinition
import io.grpc.Status
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.protobuf.ProtoUtils
import io.grpc.stub.ServerCalls
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.io.InputStreamReader
import java.net.InetSocketAddress
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

class AccountCredentialAttemptsTest {
  private val identity = AccountAttemptIdentity(ACCOUNT, UUID(1, 1), UUID(2, 2), UUID(3, 3), UUID(4, 4), CredentialOperation.READ)
  private val attempt = AccountAttempt(identity, BINDING, "ab".repeat(32))
  private val lease = 2_000_000_000_000L
  private val service =
    FileDescriptor
      .buildFrom(
        FileDescriptorProto
          .newBuilder()
          .also {
            InputStreamReader(checkNotNull(javaClass.getResourceAsStream("/account-credential-attempts.textproto"))).use { source ->
              TextFormat.merge(source, it)
            }
          }.build(),
        emptyArray(),
      ).services
      .single()

  @Test
  fun `uses exact native attempt identity digest and expiry and accepts generation zero`() {
    withAccount({ method, request ->
      val key = request.field("identity") as DynamicMessage
      assertEquals(ACCOUNT.tenantId.toString(), key.field("tenant_id"))
      assertEquals(ACCOUNT.workspaceId.toString(), key.field("workspace_id"))
      assertEquals(identity.resourceId.toString(), key.field("resource_id"))
      assertEquals(identity.deploymentEpoch.toString(), key.field("deployment_epoch"))
      assertEquals(identity.attemptId.toString(), key.field("attempt_id"))
      assertEquals(identity.operationId.toString(), key.field("operation_id"))
      assertEquals("CREDENTIAL_ATTEMPT_OPERATION_READ", key.field("operation").toString())
      when (method) {
        "EstablishCredentialUseAttempt" -> {
          assertEquals(BINDING.toString(), request.field("binding_id"))
          assertEquals(ByteString.copyFrom(ByteArray(32) { 0xab.toByte() }), request.field("authentication_digest"))
          assertEquals(lease, request.field("expires_at_unix_ms"))
          receipt(1)
        }
        else -> {
          assertEquals("CREDENTIAL_ATTEMPT_STATUS_CANCELED", request.field("status").toString())
          receipt(2)
        }
      }
    }) {
      it.establish(attempt, lease)
      it.settle(identity, AccountAttemptStatus.CANCELED)
    }
  }

  @Test
  fun `unavailable Account and wrong receipt do not expose an attempt`() {
    withAccount({ _, _ -> throw Status.UNAVAILABLE.asRuntimeException() }) {
      assertThrows<CredentialAuthorityUnavailableException> { it.establish(attempt, lease) }
    }
    withAccount({ _, _ -> receipt(1, attemptId = UUID(5, 5)) }) {
      assertThrows<CredentialAuthorityUnavailableException> { it.establish(attempt, lease) }
    }
    withAccount({ _, _ -> receipt(1, expiresAt = lease + 1) }) {
      assertThrows<CredentialAuthorityUnavailableException> { it.establish(attempt, lease) }
    }
    withAccount({ _, _ -> receipt(2) }) {
      assertThrows<CredentialAuthorityRefusedException> { it.establish(attempt, lease) }
    }
  }

  private fun withAccount(
    respond: (String, DynamicMessage) -> DynamicMessage,
    check: (AccountCredentialAttempts) -> Unit,
  ) {
    val auth = AtomicReference<String>()
    val definition = ServerServiceDefinition.builder(service.fullName)
    for (method in service.methods) {
      definition.addMethod(
        MethodDescriptor
          .newBuilder(
            ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(method.inputType)),
            ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(method.outputType)),
          ).setType(MethodDescriptor.MethodType.UNARY)
          .setFullMethodName(MethodDescriptor.generateFullMethodName(service.fullName, method.name))
          .build(),
        ServerCalls.asyncUnaryCall { request, observer ->
          try {
            observer.onNext(respond(method.name, request))
            observer.onCompleted()
          } catch (failure: Throwable) {
            observer.onError(failure)
          }
        },
      )
    }
    val server =
      NettyServerBuilder
        .forAddress(InetSocketAddress("127.0.0.1", 0))
        .addService(definition.build())
        .intercept(
          object : io.grpc.ServerInterceptor {
            override fun <ReqT : Any?, RespT : Any?> interceptCall(
              call: io.grpc.ServerCall<ReqT, RespT>,
              headers: Metadata,
              next: io.grpc.ServerCallHandler<ReqT, RespT>,
            ): io.grpc.ServerCall.Listener<ReqT> {
              auth.set(headers.get(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER)))
              return next.startCall(call, headers)
            }
          },
        ).build()
        .start()
    val client =
      AccountCredentialAttempts(
        ENABLED.copy(accountRpcUrl = "http://127.0.0.1:${server.port}", accountWorkloadToken = "airbyte-test-token", allowHttp = true),
      )
    try {
      check(client)
      assertEquals("Bearer airbyte-test-token", auth.get())
    } finally {
      client.close()
      server.shutdownNow()
    }
  }

  private fun DynamicMessage.field(name: String): Any = getField(descriptorForType.findFieldByName(name))

  private fun receipt(
    status: Int,
    attemptId: UUID = identity.attemptId,
    expiresAt: Long = lease,
  ): DynamicMessage {
    val type = service.findMethodByName("EstablishCredentialUseAttempt").outputType
    val statusField = type.findFieldByName("status")
    return DynamicMessage
      .newBuilder(type)
      .setField(type.findFieldByName("attempt_id"), attemptId.toString())
      .setField(statusField, statusField.enumType.findValueByNumber(status))
      .setField(type.findFieldByName("expires_at_unix_ms"), expiresAt)
      .build()
  }
}
