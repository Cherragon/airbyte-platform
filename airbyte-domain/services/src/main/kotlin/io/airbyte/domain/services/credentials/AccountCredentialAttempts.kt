/*
 * Copyright (c) 2020-2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.domain.services.credentials

import com.google.protobuf.ByteString
import com.google.protobuf.DescriptorProtos.FileDescriptorProto
import com.google.protobuf.Descriptors.Descriptor
import com.google.protobuf.Descriptors.EnumValueDescriptor
import com.google.protobuf.Descriptors.FieldDescriptor
import com.google.protobuf.Descriptors.FileDescriptor
import com.google.protobuf.DynamicMessage
import com.google.protobuf.TextFormat
import io.airbyte.domain.models.credentials.CredentialAuthorityRefusedException
import io.airbyte.domain.models.credentials.CredentialAuthorityUnavailableException
import io.airbyte.domain.models.credentials.CredentialOperation
import io.airbyte.domain.models.credentials.CredentialRefusal
import io.airbyte.domain.models.credentials.CredentialScope
import io.airbyte.micronaut.runtime.AirbyteCredentialAuthorityConfig
import io.grpc.CallOptions
import io.grpc.ClientInterceptors
import io.grpc.Deadline
import io.grpc.Metadata
import io.grpc.MethodDescriptor
import io.grpc.Status
import io.grpc.StatusRuntimeException
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.protobuf.ProtoUtils
import io.grpc.stub.ClientCalls
import io.grpc.stub.MetadataUtils
import jakarta.annotation.PreDestroy
import jakarta.inject.Singleton
import java.io.File
import java.io.IOException
import java.net.URI
import java.util.HexFormat
import java.util.UUID
import java.util.concurrent.TimeUnit

internal data class AccountAttemptIdentity(
  val scope: CredentialScope,
  val resourceId: UUID,
  val deploymentEpoch: UUID,
  val attemptId: UUID,
  val operationId: UUID,
  val operation: CredentialOperation,
)

internal data class AccountAttempt(
  val identity: AccountAttemptIdentity,
  val bindingId: UUID,
  val authenticationDigest: String,
)

internal enum class AccountAttemptStatus(
  val wire: Int,
) {
  ADMITTED(1),
  CANCELED(2),
  SETTLED(3),
  EXPIRED(4),
}

/** Account's private machine API. Workload containers never receive this client's identity. */
@Singleton
class AccountCredentialAttempts(
  private val config: AirbyteCredentialAuthorityConfig,
) {
  private val channelDelegate =
    lazy {
      val url = URI.create(config.accountRpcUrl)
      require(
        url.host != null && url.userInfo == null && url.query == null && url.fragment == null &&
          (url.path.isEmpty() || url.path == "/") &&
          (url.scheme == "https" || (config.allowHttp && url.scheme == "http" && url.host in setOf("127.0.0.1", "localhost", "[::1]"))),
      ) { "Configure a valid Airbyte Account RPC origin." }
      require(config.accountWorkloadToken.isNotBlank()) { "Configure the registered Airbyte Account workload token." }
      val port =
        if (url.port != -1) {
          url.port
        } else if (url.scheme == "https") {
          443
        } else {
          80
        }
      NettyChannelBuilder
        .forAddress(url.host, port)
        .maxInboundMessageSize(4096)
        .disableRetry()
        .apply {
          if (url.scheme == "http") {
            usePlaintext()
          } else {
            sslContext(
              GrpcSslContexts
                .forClient()
                .apply {
                  if (config.accountRpcCaFile.isNotBlank()) trustManager(File(config.accountRpcCaFile))
                }.build(),
            )
          }
        }.build()
    }

  private val authorizedChannel by lazy {
    val metadata = Metadata()
    metadata.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer ${config.accountWorkloadToken}")
    ClientInterceptors.intercept(channelDelegate.value, MetadataUtils.newAttachHeadersInterceptor(metadata))
  }

  @PreDestroy
  fun close() {
    if (channelDelegate.isInitialized()) channelDelegate.value.shutdownNow()
  }

  internal fun establish(
    attempt: AccountAttempt,
    expiresAt: Long,
    deadline: Deadline = Deadline.after(12, TimeUnit.SECONDS),
  ) {
    val receipt =
      rpc(
        "EstablishCredentialUseAttempt",
        mapOf(
          "identity" to identity(attempt.identity),
          "binding_id" to attempt.bindingId.toString(),
          "authentication_digest" to ByteString.copyFrom(HexFormat.of().parseHex(attempt.authenticationDigest)),
          "expires_at_unix_ms" to expiresAt,
        ),
        attempt.identity.attemptId,
        deadline,
      )
    if (receipt.status != AccountAttemptStatus.ADMITTED) throw CredentialAuthorityRefusedException(CredentialRefusal.DENIED)
    if (receipt.expiresAt != expiresAt) throw unavailable()
  }

  internal fun settle(
    identity: AccountAttemptIdentity,
    status: AccountAttemptStatus,
    deadline: Deadline = Deadline.after(12, TimeUnit.SECONDS),
  ) {
    val receipt =
      rpc(
        "SettleCredentialUseAttempt",
        mapOf("identity" to identity(identity), "status" to status.wire),
        identity.attemptId,
        deadline,
      )
    if (receipt.status == AccountAttemptStatus.ADMITTED) throw unavailable()
  }

  private fun rpc(
    method: String,
    fields: Map<String, Any>,
    attemptId: UUID,
    deadline: Deadline,
  ): Receipt {
    val descriptor = SERVICE.findMethodByName(method)
    val request = message(descriptor.inputType, fields)
    val channel =
      try {
        authorizedChannel
      } catch (_: IllegalArgumentException) {
        throw CredentialAuthorityUnavailableException("Configure the Airbyte Account machine client.")
      } catch (_: IOException) {
        throw CredentialAuthorityUnavailableException("Airbyte could not load the Account RPC trust configuration.")
      }
    val response =
      try {
        ClientCalls.blockingUnaryCall(
          channel,
          METHODS.getValue(method),
          CallOptions.DEFAULT.withDeadline(deadline),
          request,
        )
      } catch (e: StatusRuntimeException) {
        throw when (e.status.code) {
          Status.Code.PERMISSION_DENIED, Status.Code.NOT_FOUND -> CredentialAuthorityRefusedException(CredentialRefusal.DENIED)
          Status.Code.INVALID_ARGUMENT -> CredentialAuthorityRefusedException(CredentialRefusal.INVALID)
          Status.Code.ALREADY_EXISTS, Status.Code.FAILED_PRECONDITION -> CredentialAuthorityRefusedException(CredentialRefusal.STARTED_TWICE)
          else -> unavailable()
        }
      }
    val reply = descriptor.outputType
    if (response.getField(reply.findFieldByName("attempt_id")) != attemptId.toString() ||
      (response.getField(reply.findFieldByName("generation")) as Long) < 0
    ) {
      throw unavailable()
    }
    val status = (response.getField(reply.findFieldByName("status")) as EnumValueDescriptor).number
    return Receipt(
      AccountAttemptStatus.entries.singleOrNull { it.wire == status } ?: throw unavailable(),
      response.getField(reply.findFieldByName("expires_at_unix_ms")) as Long,
    )
  }

  private fun identity(identity: AccountAttemptIdentity): DynamicMessage =
    message(
      SERVICE
        .findMethodByName("EstablishCredentialUseAttempt")
        .inputType
        .findFieldByName("identity")
        .messageType,
      mapOf(
        "tenant_id" to identity.scope.tenantId.toString(),
        "workspace_id" to identity.scope.workspaceId.toString(),
        "resource_id" to identity.resourceId.toString(),
        "deployment_epoch" to identity.deploymentEpoch.toString(),
        "attempt_id" to identity.attemptId.toString(),
        "operation_id" to identity.operationId.toString(),
        "operation" to
          when (identity.operation) {
            CredentialOperation.CHECK -> 1
            CredentialOperation.DISCOVER -> 2
            CredentialOperation.READ -> 3
          },
      ),
    )

  private data class Receipt(
    val status: AccountAttemptStatus,
    val expiresAt: Long,
  )

  private companion object {
    val SERVICE =
      FileDescriptor
        .buildFrom(
          FileDescriptorProto
            .newBuilder()
            .also { builder ->
              requireNotNull(AccountCredentialAttempts::class.java.getResourceAsStream("/account-credential-attempts.textproto"))
                .bufferedReader()
                .use { TextFormat.merge(it, builder) }
            }.build(),
          emptyArray(),
        ).services
        .single()

    val METHODS =
      SERVICE.methods.associate { method ->
        method.name to
          MethodDescriptor
            .newBuilder(
              ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(method.inputType)),
              ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(method.outputType)),
            ).setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE.fullName, method.name))
            .build()
      }

    fun message(
      type: Descriptor,
      fields: Map<String, Any>,
    ): DynamicMessage =
      DynamicMessage
        .newBuilder(type)
        .apply {
          fields.forEach { (name, value) ->
            val field = type.findFieldByName(name)
            setField(field, if (field.type == FieldDescriptor.Type.ENUM) field.enumType.findValueByNumber(value as Int) else value)
          }
        }.build()

    fun unavailable() = CredentialAuthorityUnavailableException("Account did not confirm the credential attempt.")
  }
}
