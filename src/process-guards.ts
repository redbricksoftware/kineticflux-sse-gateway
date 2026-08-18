/**
 * Last-gasp process-level guards (RES-SSE-1).
 *
 * No process-level unhandledRejection/uncaughtException handlers existed
 * anywhere in this service — a stray rejection in the runtime path (outside
 * bootstrap(), which main.ts already guards separately per SSE-BUG-011) would
 * crash the single Node process under modern Node defaults, instantly
 * severing every active SSE stream for every org with zero drain. Funnel both
 * events through a single one-line log, then exit non-zero so the
 * orchestrator restarts cleanly. Uses console (not KFLogger) on purpose:
 * during a fatal crash the logger's worker-thread transport may already be
 * gone. Mirrors the pattern already shipped in svc/token-svc/eval-svc.
 *
 * `exit`/`log` are injectable for unit testing; the handler factories are
 * exported so tests can invoke them directly without registering real
 * process-level listeners.
 *
 * Re-entry latch: process.exit() is not synchronous with respect to further
 * event-loop turns, so a burst of rejections/exceptions firing before the
 * process actually terminates could otherwise each run the full log+exit
 * path again (duplicate logs, repeated exit calls). `installProcessGuards`
 * shares ONE latch between both registered handlers so only the first fatal
 * event is acted on. Handlers built directly via the factories default to
 * their OWN fresh latch (not shared) so standalone unit tests stay isolated.
 */
type ExitFn = (code: number) => void;
type LogFn = (message: string, meta: Record<string, unknown>) => void;

const defaultExit: ExitFn = (code) => process.exit(code);
// eslint-disable-next-line no-console -- fatal-crash fallback, see file header above: KFLogger's worker-thread transport may already be gone.
const defaultLog: LogFn = (message, meta) => console.error(message, meta);

/** Mutable re-entry guard shared across the handlers registered by one `installProcessGuards()` call. */
export interface ExitLatch {
  tripped: boolean;
}

export function makeUnhandledRejectionHandler(log: LogFn, exit: ExitFn, latch: ExitLatch = { tripped: false }) {
  return (reason: unknown): void => {
    if (latch.tripped) return;
    latch.tripped = true;
    const e = reason as { code?: unknown; message?: unknown };
    log('FATAL unhandledRejection — exiting(1) for orchestrator restart', {
      code: e?.code,
      detail: e?.message ?? String(reason),
    });
    exit(1);
  };
}

export function makeUncaughtExceptionHandler(log: LogFn, exit: ExitFn, latch: ExitLatch = { tripped: false }) {
  return (err: Error): void => {
    if (latch.tripped) return;
    latch.tripped = true;
    log('FATAL uncaughtException — exiting(1) for orchestrator restart', {
      detail: err.message,
    });
    exit(1);
  };
}

export function installProcessGuards(opts?: { exit?: ExitFn; log?: LogFn }): void {
  const exit = opts?.exit ?? defaultExit;
  const log = opts?.log ?? defaultLog;
  const latch: ExitLatch = { tripped: false };
  process.on('unhandledRejection', makeUnhandledRejectionHandler(log, exit, latch));
  process.on('uncaughtException', makeUncaughtExceptionHandler(log, exit, latch));
}
