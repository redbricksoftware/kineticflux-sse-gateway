import { Test, TestingModule } from '@nestjs/testing';
import { KFLogger } from '@kineticflux/logger';
import { KFLoggerMock } from '@kineticflux/logger/testing';
import { OrgSlotAccountingService } from './orgSlotAccounting.service.js';
import { COMMAND_REDIS } from '../redis/tokens.js';

/** Pipeline op recorded during multi() chaining, applied in order on exec(). */
type PipelineOp = () => [Error | null, unknown];

interface MockPipeline {
  zremrangebyscore: (key: string, min: string, max: number) => MockPipeline;
  zadd: (key: string, score: number, member: string) => MockPipeline;
  zcard: (key: string) => MockPipeline;
  expire: (key: string, ttl: number) => MockPipeline;
  exec: () => Promise<[Error | null, unknown][]>;
}

interface MockCommandRedis {
  zrem: jest.Mock;
  multi: jest.Mock;
  pipeline: jest.Mock;
  /** Test-only view of the in-memory zsets: key -> (member -> score). */
  _zsets: Map<string, Map<string, number>>;
}

/** Emulates real Redis ZSET semantics closely enough to exercise the
 * self-healing pruning + admission logic (not just call-shape assertions). */
function makeCommandRedis(): MockCommandRedis {
  const zsets = new Map<string, Map<string, number>>();
  const getSet = (key: string): Map<string, number> => {
    let s = zsets.get(key);
    if (!s) {
      s = new Map();
      zsets.set(key, s);
    }
    return s;
  };

  const obj: MockCommandRedis = {
    zrem: jest.fn((key: string, member: string) => {
      const s = zsets.get(key);
      if (!s) return Promise.resolve(0);
      return Promise.resolve(s.delete(member) ? 1 : 0);
    }),
    multi: jest.fn(() => {
      const ops: PipelineOp[] = [];
      const pipeline: MockPipeline = {
        zremrangebyscore: (key, _min, max) => {
          ops.push(() => {
            const s = getSet(key);
            let removed = 0;
            for (const [member, score] of [...s.entries()]) {
              if (score <= max) {
                s.delete(member);
                removed++;
              }
            }
            return [null, removed];
          });
          return pipeline;
        },
        zadd: (key, ...args: unknown[]) => {
          ops.push(() => {
            const s = getSet(key);
            let added = 0;
            for (let i = 0; i < args.length; i += 2) {
              const score = args[i] as number;
              const member = args[i + 1] as string;
              if (!s.has(member)) added++;
              s.set(member, score);
            }
            return [null, added];
          });
          return pipeline;
        },
        zcard: (key) => {
          ops.push(() => [null, getSet(key).size]);
          return pipeline;
        },
        expire: (_key, _ttl) => {
          ops.push(() => [null, 1]);
          return pipeline;
        },
        exec: (): Promise<[Error | null, unknown][]> => Promise.resolve(ops.map((op) => op())),
      };
      return pipeline;
    }),
    pipeline: jest.fn(() => obj.multi()),
    _zsets: zsets,
  };
  return obj;
}

async function buildService(overrides?: { command?: MockCommandRedis; logger?: KFLoggerMock }): Promise<{ service: OrgSlotAccountingService; command: MockCommandRedis; logger: KFLoggerMock }> {
  const command = overrides?.command ?? makeCommandRedis();
  const logger = overrides?.logger ?? new KFLoggerMock();
  const module: TestingModule = await Test.createTestingModule({
    providers: [OrgSlotAccountingService, { provide: COMMAND_REDIS, useValue: command }, { provide: KFLogger, useValue: logger }],
  }).compile();
  return { service: module.get(OrgSlotAccountingService), command, logger };
}

describe('OrgSlotAccountingService (SSE-PERF-001: crash-recoverable per-org slot accounting)', () => {
  afterEach(() => {
    delete process.env.SSE_PER_ORG_LIMIT;
    delete process.env.SSE_HEARTBEAT_MS;
  });

  it('admits a fresh connection under the cap and records it in the per-org zset', async () => {
    const { service, command } = await buildService();
    const result = await service.admit('org-a', 'conn-1');

    expect(result).toEqual({ admitted: true, count: 1 });
    expect(command._zsets.get('sse:live:org-a')?.has('conn-1')).toBe(true);
  });

  it('denies admission over the per-org limit and rolls back (no phantom member left)', async () => {
    process.env.SSE_PER_ORG_LIMIT = '1';
    const { service, command } = await buildService();

    const first = await service.admit('org-a', 'conn-1');
    expect(first).toEqual({ admitted: true, count: 1 });

    const second = await service.admit('org-a', 'conn-2');
    expect(second).toEqual({ admitted: false, count: 1 });

    // Rejected connection must not remain a member.
    const zset = command._zsets.get('sse:live:org-a');
    expect(zset?.has('conn-2')).toBe(false);
    expect(zset?.has('conn-1')).toBe(true);
    expect(zset?.size).toBe(1);
  });

  it('self-heals: prunes a stale member (simulating a lost DECR after a crash) before counting, instead of leaking the slot forever', async () => {
    process.env.SSE_PER_ORG_LIMIT = '1';
    process.env.SSE_HEARTBEAT_MS = '15000'; // staleAfterMs = 45_000
    const { service, command } = await buildService();

    // Seed a stale entry directly, as if a crashed instance never DECR'd it.
    const key = 'sse:live:org-a';
    command._zsets.set(key, new Map([['dead-conn', Date.now() - 46_000]]));

    // A brand-new connection must be admitted: the stale member is pruned
    // before the cap is evaluated, so it never counts against the limit.
    const result = await service.admit('org-a', 'new-conn');
    expect(result).toEqual({ admitted: true, count: 1 });

    const zset = command._zsets.get(key);
    expect(zset?.has('dead-conn')).toBe(false);
    expect(zset?.has('new-conn')).toBe(true);
  });

  it('does NOT prune a member whose heartbeat is still within the staleness window', async () => {
    process.env.SSE_HEARTBEAT_MS = '15000'; // staleAfterMs = 45_000
    const { service, command } = await buildService();
    const key = 'sse:live:org-a';
    command._zsets.set(key, new Map([['fresh-conn', Date.now() - 10_000]]));

    const result = await service.admit('org-a', 'new-conn');
    expect(result).toEqual({ admitted: true, count: 2 });
    expect(command._zsets.get(key)?.has('fresh-conn')).toBe(true);
  });

  it('touch refreshes a connection score so a later admit does not prune it as stale', async () => {
    process.env.SSE_HEARTBEAT_MS = '15000'; // staleAfterMs = 45_000
    const { service, command } = await buildService();
    const key = 'sse:live:org-a';

    // Seed a connection whose score would be stale if never refreshed.
    command._zsets.set(key, new Map([['live-conn', Date.now() - 40_000]]));

    await service.touch('org-a', 'live-conn');
    expect(command._zsets.get(key)?.get('live-conn')).toBeCloseTo(Date.now(), -2);

    // Even after the ORIGINAL score would have gone stale, the refreshed one hasn't.
    const result = await service.admit('org-a', 'new-conn');
    expect(command._zsets.get(key)?.has('live-conn')).toBe(true);
    expect(result.count).toBe(2);
  });

  it('release removes the connection and is idempotent (a second release is a safe no-op, never goes negative)', async () => {
    const { service, command } = await buildService();
    await service.admit('org-a', 'conn-1');

    await service.release('org-a', 'conn-1');
    expect(command._zsets.get('sse:live:org-a')?.has('conn-1')).toBe(false);
    expect(command.zrem).toHaveBeenCalledTimes(1);

    // Calling release again for the same (already-gone) connection must not throw
    // or corrupt state — structurally rules out the old counter's double-decrement class of bug.
    await expect(service.release('org-a', 'conn-1')).resolves.toBeUndefined();
    expect(command._zsets.get('sse:live:org-a')?.size).toBe(0);
  });

  it('fails open (admits + WARN) when the admission pipeline errors', async () => {
    const command = makeCommandRedis();
    command.multi.mockImplementationOnce(() => {
      const pipeline = {
        zremrangebyscore: () => pipeline,
        zadd: () => pipeline,
        zcard: () => pipeline,
        expire: () => pipeline,
        exec: () =>
          Promise.resolve([
            [null, 0],
            [null, 1],
            [new Error('Redis EXECABORT'), null], // zcard slot (index 2) errors
            [null, 1],
          ]),
      };
      return pipeline;
    });
    const logger = new KFLoggerMock();
    const { service } = await buildService({ command, logger });

    const result = await service.admit('org-a', 'conn-1');
    expect(result).toEqual({ admitted: true, count: -1 });
    expect(logger.calls).toContainEqual(expect.objectContaining({ level: 'warn', message: expect.stringContaining('admission') as string, meta: expect.objectContaining({ orgId: 'org-a' }) as unknown }));
  });

  it('a release following a fail-open admission is a safe no-op and never drives the count negative (SSE-TEST-006)', async () => {
    // Realistic ZSET mock, but corrupt ONLY the ZCARD read into an error so
    // admit() fails open (count:-1) while the ZADD still added the member — the
    // shape real Redis produces on a partial pipeline read error. The subsequent
    // cleanup release() (an idempotent ZREM) must remove the member and can never
    // push the counter below zero, so a fail-open admit cannot imbalance the cap.
    const command = makeCommandRedis();
    const defaultMulti = command.multi.getMockImplementation() as () => MockPipeline;
    command.multi.mockImplementationOnce(() => {
      const p = defaultMulti();
      const origExec = p.exec;
      p.exec = async (): Promise<[Error | null, unknown][]> => {
        const res = await origExec();
        res[2] = [new Error('ZCARD read error'), null]; // ZCARD slot unreadable
        return res;
      };
      return p;
    });
    const { service } = await buildService({ command });

    const admit = await service.admit('org-x', 'conn-fo');
    expect(admit).toEqual({ admitted: true, count: -1 });

    await expect(service.release('org-x', 'conn-fo')).resolves.toBeUndefined();
    const zset = command._zsets.get('sse:live:org-x');
    expect(zset?.has('conn-fo')).toBe(false);
    expect(zset?.size ?? 0).toBeGreaterThanOrEqual(0); // ZSET cardinality is never negative
  });

  it('fails open (admits) when the admission pipeline rejects outright', async () => {
    const command = makeCommandRedis();
    command.multi.mockImplementationOnce(() => {
      throw new Error('redis down');
    });
    const logger = new KFLoggerMock();
    const { service } = await buildService({ command, logger });

    const result = await service.admit('org-a', 'conn-1');
    expect(result).toEqual({ admitted: true, count: -1 });
    expect(logger.calls.some((c) => c.level === 'warn')).toBe(true);
  });

  it('touch never throws when Redis fails; logs a WARN instead', async () => {
    const command = makeCommandRedis();
    command.multi.mockImplementationOnce(() => {
      throw new Error('redis down');
    });
    const logger = new KFLoggerMock();
    const { service } = await buildService({ command, logger });

    await expect(service.touch('org-a', 'conn-1')).resolves.toBeUndefined();
    expect(logger.calls.some((c) => c.level === 'warn')).toBe(true);
  });

  it('touchBatch updates multiple orgs and connections in a single Redis pipeline', async () => {
    const command = makeCommandRedis();
    const { service } = await buildService({ command });

    await service.touchBatch([
      ['org-a', 'c1'],
      ['org-a', 'c2'],
      ['org-b', 'c3'],
    ]);

    expect(command.pipeline).toHaveBeenCalledTimes(1);
    expect(command._zsets.get('sse:live:org-a')?.has('c1')).toBe(true);
    expect(command._zsets.get('sse:live:org-a')?.has('c2')).toBe(true);
    expect(command._zsets.get('sse:live:org-b')?.has('c3')).toBe(true);
  });
});
