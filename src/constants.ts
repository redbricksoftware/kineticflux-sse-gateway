/**
 * Per-run pub/sub channel constants. The literal now lives in
 * @kineticflux/shared-dto (./run-events) so this subscriber and the svc
 * publisher (streamToPubSubBridge.service.ts) share one source of truth and
 * cannot drift (audit MEDIUM-4 cross-package). Re-exported here to keep the
 * existing local import sites stable.
 */
export { RUN_EVENTS_CHANNEL_PREFIX, runEventsChannel } from '@kineticflux/shared-dto/run-events';

/** Canonical service name used for structured logging and module registration. */
export const SERVICE_NAME = 'sse-gateway';

/**
 * Redis key prefix for the per-org live-SSE-connection ZSET (SSE-PERF-001).
 * Members are per-connection ids; scores are the epoch-ms of each
 * connection's last heartbeat. See OrgSlotAccountingService for the
 * self-healing admission/heartbeat/release logic built on this key.
 */
export const SSE_LIVE_CONNECTIONS_KEY_PREFIX = 'sse:live:';

export function sseLiveConnectionsKey(orgId: string): string {
  return `${SSE_LIVE_CONNECTIONS_KEY_PREFIX}${orgId}`;
}
