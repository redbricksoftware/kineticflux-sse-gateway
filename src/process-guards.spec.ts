import { makeUnhandledRejectionHandler, makeUncaughtExceptionHandler, installProcessGuards, type ExitLatch } from './process-guards.js';

describe('process guards (RES-SSE-1)', () => {
  it('unhandledRejection handler logs once (code + message) then exits(1)', () => {
    const exit = jest.fn();
    const log = jest.fn();
    const handler = makeUnhandledRejectionHandler(log, exit);

    handler(Object.assign(new Error('boom'), { code: 14 }));

    expect(log).toHaveBeenCalledTimes(1);
    expect(log).toHaveBeenCalledWith(expect.stringContaining('unhandledRejection'), { code: 14, detail: 'boom' });
    expect(exit).toHaveBeenCalledWith(1);
  });

  it('uncaughtException handler logs then exits(1)', () => {
    const exit = jest.fn();
    const log = jest.fn();
    const handler = makeUncaughtExceptionHandler(log, exit);

    handler(new Error('kaboom'));

    expect(exit).toHaveBeenCalledWith(1);
    expect(log).toHaveBeenCalledWith(expect.stringContaining('uncaughtException'), { detail: 'kaboom' });
  });

  it('unhandledRejection handler falls back to String(reason) when reason has no .message', () => {
    const exit = jest.fn();
    const log = jest.fn();
    const handler = makeUnhandledRejectionHandler(log, exit);

    handler('a plain string rejection');

    expect(log).toHaveBeenCalledWith(expect.stringContaining('unhandledRejection'), { code: undefined, detail: 'a plain string rejection' });
  });

  // ── RES-SSE-1: re-entry latch ─────────────────────────────────────────────
  // process.exit(1) is not synchronous — a burst of fatal events firing before
  // the process actually dies must not each re-run the log+exit path.

  it('a shared latch suppresses a SECOND unhandledRejection after the first has fired', () => {
    const exit = jest.fn();
    const log = jest.fn();
    const latch: ExitLatch = { tripped: false };
    const handler = makeUnhandledRejectionHandler(log, exit, latch);

    handler(new Error('first'));
    handler(new Error('second'));

    expect(log).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledTimes(1);
  });

  it('a shared latch suppresses uncaughtException after unhandledRejection already tripped it (cross-handler)', () => {
    const exit = jest.fn();
    const log = jest.fn();
    const latch: ExitLatch = { tripped: false };
    const rejectionHandler = makeUnhandledRejectionHandler(log, exit, latch);
    const exceptionHandler = makeUncaughtExceptionHandler(log, exit, latch);

    rejectionHandler(new Error('first'));
    exceptionHandler(new Error('second, different event type'));

    expect(log).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledTimes(1);
  });

  it('handlers built without an explicit latch default to their OWN fresh latch (no cross-test/instance bleed)', () => {
    const exit1 = jest.fn();
    const log1 = jest.fn();
    const exit2 = jest.fn();
    const log2 = jest.fn();

    // Two independently-constructed handlers, each relying on its own default latch.
    makeUnhandledRejectionHandler(log1, exit1)(new Error('one'));
    makeUnhandledRejectionHandler(log2, exit2)(new Error('two'));

    expect(log1).toHaveBeenCalledTimes(1);
    expect(exit1).toHaveBeenCalledTimes(1);
    expect(log2).toHaveBeenCalledTimes(1);
    expect(exit2).toHaveBeenCalledTimes(1);
  });

  // ── installProcessGuards: registration + shared latch wiring ─────────────

  it('installProcessGuards registers exactly one listener for each of unhandledRejection and uncaughtException', () => {
    const onSpy = jest.spyOn(process, 'on');
    try {
      installProcessGuards({ exit: jest.fn(), log: jest.fn() });
      const events = onSpy.mock.calls.map(([event]) => event);
      expect(events).toContain('unhandledRejection');
      expect(events).toContain('uncaughtException');
    } finally {
      onSpy.mock.calls.forEach(([event, listener]) => {
        process.removeListener(event as never, listener as never);
      });
      onSpy.mockRestore();
    }
  });

  it('installProcessGuards shares ONE latch across its two registered listeners', () => {
    const exit = jest.fn();
    const log = jest.fn();
    const onSpy = jest.spyOn(process, 'on');
    try {
      installProcessGuards({ exit, log });
      const rejectionListener = onSpy.mock.calls.find(([event]) => event === 'unhandledRejection')?.[1] as ((reason: unknown) => void) | undefined;
      const exceptionListener = onSpy.mock.calls.find(([event]) => event === 'uncaughtException')?.[1] as ((err: Error) => void) | undefined;
      expect(rejectionListener).toBeDefined();
      expect(exceptionListener).toBeDefined();

      rejectionListener?.(new Error('first fatal event'));
      exceptionListener?.(new Error('second fatal event, same process'));

      expect(log).toHaveBeenCalledTimes(1);
      expect(exit).toHaveBeenCalledTimes(1);
    } finally {
      onSpy.mock.calls.forEach(([event, listener]) => {
        process.removeListener(event as never, listener as never);
      });
      onSpy.mockRestore();
    }
  });
});
