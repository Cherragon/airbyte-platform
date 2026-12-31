# Terminal sync notification delivery

Enable `global.jobNotifications` for one workspace and one target UUID. The Kubernetes Secret named by `secretName` must already exist. Set `webhookUrlKey` to its HTTPS endpoint key and optionally set `webhookAuthorizationKey` to a key containing the complete Authorization header value. Both the server and cron use these settings. Their JVMs must trust the receiver's certificate chain.

To enable fallback, set `kafka.bootstrapServers` and `kafka.topic`. The producer uses the connection UUID as the Kafka key and publishes the same JSON bytes used by the webhook. Use SSL or SASL_SSL for a TLS broker. For SASL_SSL set the mechanism and reference the JAAS value through `kafka.saslJaasConfigKey`. Use PLAINTEXT only for a trusted unauthenticated private broker.

The target UUID identifies a delivery route. Rotating credentials for the same endpoint and broker is supported. Changing the endpoint, broker or topic for existing events requires restoring the original configuration. Existing receipts are pinned to the original route. A new route should use a new target UUID.

The existing public job GET returns `notificationDelivery` for tracked native SYNC jobs when the installed target and job scope match. The job and its delivery can reach terminal states at different times. A successful webhook response or a broker acknowledgment records acceptance. A timeout may mean a receiver accepted the event, and a later attempt can carry the same event ID. Consumers should deduplicate using `data.eventId`.

## Replay an exhausted delivery

Use a jobs database operator session. Confirm the exact native job, workspace, configured target and original route fingerprint before replaying. Check the receiver for possible acceptance when a prior result is unknown. Resolve the transport outage and verify the configured target still points to the same receiver. An exhausted row with an invalid snapshot, unknown predecessor or changed target requires investigation. It cannot be replayed as a valid notification.

For a transport failure, the following parameterized update schedules one additional delivery cycle through existing cron recovery. Verify it updates exactly one row. Supply the original target fingerprint read from the jobs database and verified against the currently configured route. The retained payload and event ID are reused.

```sql
UPDATE job_notification_delivery
SET state = 'pending',
    next_attempt_at = now(),
    next_transport = 'webhook',
    attempt_count = 4
WHERE workspace_id = :workspace_id
  AND target_id = :target_id
  AND target_fingerprint = :original_fingerprint
  AND job_id = :job_id
  AND event_id = :event_id
  AND state = 'exhausted'
  AND payload IS NOT NULL
  AND webhook_status <> 'acknowledged'
  AND kafka_status <> 'acknowledged'
  AND last_error_code NOT IN ('target_changed', 'invalid_snapshot', 'predecessor_unknown', 'invalid_payload');
```

Check the exact authorized job read after recovery. Keep the per-transport attempt counts for diagnosis. Jobs and connector attempts are unaffected by delivery replay.
