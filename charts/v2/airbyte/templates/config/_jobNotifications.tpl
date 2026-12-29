{{- define "airbyte.jobNotifications.envs" }}
{{- $config := .Values.global.jobNotifications }}
{{- if $config.enabled }}
{{- $secret := required "global.jobNotifications.secretName is required" $config.secretName }}
- name: AIRBYTE_JOB_NOTIFICATIONS_ENABLED
  value: "true"
- name: AIRBYTE_JOB_NOTIFICATIONS_WORKSPACE_ID
  value: {{ required "global.jobNotifications.workspaceId is required" $config.workspaceId | quote }}
- name: AIRBYTE_JOB_NOTIFICATIONS_TARGET_ID
  value: {{ required "global.jobNotifications.targetId is required" $config.targetId | quote }}
- name: AIRBYTE_JOB_NOTIFICATIONS_WEBHOOK_URL
  valueFrom:
    secretKeyRef:
      name: {{ $secret | quote }}
      key: {{ required "global.jobNotifications.webhookUrlKey is required" $config.webhookUrlKey | quote }}
{{- with $config.webhookAuthorizationKey }}
- name: AIRBYTE_JOB_NOTIFICATIONS_WEBHOOK_AUTHORIZATION
  valueFrom:
    secretKeyRef:
      name: {{ $secret | quote }}
      key: {{ . | quote }}
{{- end }}
{{- $kafka := $config.kafka }}
{{- if or $kafka.bootstrapServers $kafka.topic $kafka.saslJaasConfigKey $kafka.saslMechanism }}
- name: AIRBYTE_JOB_NOTIFICATIONS_KAFKA_BOOTSTRAP_SERVERS
  value: {{ required "global.jobNotifications.kafka.bootstrapServers is required" $kafka.bootstrapServers | quote }}
- name: AIRBYTE_JOB_NOTIFICATIONS_KAFKA_TOPIC
  value: {{ required "global.jobNotifications.kafka.topic is required" $kafka.topic | quote }}
- name: AIRBYTE_JOB_NOTIFICATIONS_KAFKA_SECURITY_PROTOCOL
  value: {{ $kafka.securityProtocol | quote }}
{{- with $kafka.saslMechanism }}
- name: AIRBYTE_JOB_NOTIFICATIONS_KAFKA_SASL_MECHANISM
  value: {{ . | quote }}
{{- end }}
{{- with $kafka.saslJaasConfigKey }}
- name: AIRBYTE_JOB_NOTIFICATIONS_KAFKA_SASL_JAAS_CONFIG
  valueFrom:
    secretKeyRef:
      name: {{ $secret | quote }}
      key: {{ . | quote }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
