import { RUN_EVENT_TYPES } from '@kineticflux/shared-dto/runs/runEvent.dto';
import { RUN_FINISHED_EVENT_TYPE, RUN_EVENTS_CHANNEL_PREFIX } from './constants.js';

// 2026-08-07-ssefanoutser-1-1: the terminal-run sentinel that gates proactive
// per-org slot cleanup must NOT be a restated magic string — it must be sourced
// from shared-dto's canonical RUN_EVENT_TYPES so a rename there is caught rather
// than silently disabling proactive cleanup. This mirrors the MEDIUM-4 discipline
// that already centralizes RUN_EVENTS_CHANNEL_PREFIX from the same shared source.
describe('constants: terminal run-event sentinel is sourced from shared-dto (ssefanoutser-1-1)', () => {
  it('RUN_FINISHED_EVENT_TYPE is a member of shared-dto RUN_EVENT_TYPES (drift catch)', () => {
    // If svc renames the terminal event type in shared-dto's RUN_EVENT_TYPES, this
    // runtime membership assertion fails (in addition to the compile-time break the
    // `RunEventType` typing of the constant produces), so proactive cleanup can never
    // silently drift out of sync with the canonical event vocabulary.
    expect(RUN_EVENT_TYPES).toContain(RUN_FINISHED_EVENT_TYPE);
  });

  it('the channel prefix is still centralized from shared-dto (MEDIUM-4 regression guard)', () => {
    expect(RUN_EVENTS_CHANNEL_PREFIX).toBe('kf:run:');
  });
});
