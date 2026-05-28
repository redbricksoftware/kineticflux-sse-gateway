/**
 * Per-run pub/sub channel prefix. MUST match the publisher in svc
 * (streamToPubSubBridge.service.ts). TODO(lane-0): replace with the shared
 * @kineticflux/shared-dto constant once Foundation exports it, and update the
 * svc publisher to import the same constant (audit MEDIUM-4 cross-package).
 */
export const RUN_EVENTS_CHANNEL_PREFIX = 'kf:run:';

export const runEventsChannel = (runId: string): string => `${RUN_EVENTS_CHANNEL_PREFIX}${runId}`;
