/**
 * Per-run pub/sub channel constants. The literal now lives in
 * @kineticflux/shared-dto (./run-events) so this subscriber and the svc
 * publisher (streamToPubSubBridge.service.ts) share one source of truth and
 * cannot drift (audit MEDIUM-4 cross-package). Re-exported here to keep the
 * existing local import sites stable.
 */
export { RUN_EVENTS_CHANNEL_PREFIX, runEventsChannel } from '@kineticflux/shared-dto/run-events';

// Type-only import (erased at compile) so pulling in the terminal-event vocabulary
// adds NOTHING to the gateway's runtime bundle — the gateway is a framework-free
// shared-dto consumer (declares no typeorm/class-validator/@nestjs/swagger), and
// runEvent.dto is a plain type/const module regardless.
import type { RunEventType } from '@kineticflux/shared-dto/runs/runEvent.dto';

/**
 * Terminal run-event discriminant (`run-finished`). The published `run-finished`
 * event is what gates SseFanoutService's PROACTIVE per-org slot cleanup (its
 * writer calls cleanup() when this fires); if it silently stopped matching, a
 * finished stream would be reclaimed only by the 10-min idle / 15-min session
 * reaper, holding the org slot in the meantime.
 *
 * Sourced from shared-dto's canonical `RunEventType` (derived from
 * `RUN_EVENT_TYPES`) — the SAME anti-drift discipline that centralizes
 * `RUN_EVENTS_CHANNEL_PREFIX` above (audit MEDIUM-4). Typing the constant against
 * `RunEventType` means a rename of the member in shared-dto's `RUN_EVENT_TYPES`
 * fails THIS gateway's typecheck/build loudly instead of silently disabling
 * proactive cleanup. `constants.spec.ts` additionally asserts, at runtime, that
 * `RUN_EVENT_TYPES` still contains this member (2026-08-07-ssefanoutser-1-1).
 */
export const RUN_FINISHED_EVENT_TYPE: RunEventType = 'run-finished';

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

/**
 * RW-POLISH-sse-3: Redis key prefix for the run→org ownership cache entry
 * (moved from a per-instance in-memory Map — see RunOwnershipService for the
 * multi-replica-parity rationale). Value is a JSON-encoded
 * `{ kind: 'org', org } | { kind: 'unavailable' }` payload; the three TTL
 * tiers (positive / real-404-negative / infra-unavailable) are applied
 * natively via Redis `PX` at write time, so no JS-side expiry bookkeeping is
 * needed on read.
 */
export const SSE_OWNER_CACHE_KEY_PREFIX = 'sse:ownerCache:';

export function sseOwnerCacheKey(flowRunId: string): string {
  return `${SSE_OWNER_CACHE_KEY_PREFIX}${flowRunId}`;
}

/**
 * RW-POLISH-sse-3: Redis key prefix (base, pre-window-bucket-suffix) for the
 * per-(org,user) ownership miss-rate limiter (SSE-GW-7). RunOwnershipService
 * appends a fixed-window bucket number at charge time (`<base>:<bucket>`) —
 * see `RunOwnershipService.chargeMissAndGate` — so each rate-limit window gets
 * its own permanently-unique key: a stale key from an expired window can never
 * collide with (or have a refund misapplied into) the current window's key.
 */
export const SSE_OWNER_MISS_KEY_PREFIX = 'sse:ownerMiss:';

export function sseOwnerMissBaseKey(orgId: string, userId?: string): string {
  return userId ? `${SSE_OWNER_MISS_KEY_PREFIX}${orgId}:${userId}` : `${SSE_OWNER_MISS_KEY_PREFIX}${orgId}`;
}
