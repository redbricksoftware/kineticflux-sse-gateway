# sse-gateway chaos smoke tier (RES-X-7 / RW-X7)

A **separately-invocable** test tier that boots the real `AppModule` in-process and
then takes its dependencies down and back up, to pin what the gateway does when
infrastructure fails. It exists because the unit suite mocks Redis and svc, so
every resilience behavior added by RES-SSE-1/2/3/4 is only asserted against a
test double — none of it is proven against a real ioredis reconnect or a real
ECONNREFUSED.

## Running it

```bash
npm run test:chaos                     # the whole tier (3 suites, 15 tests)
npm run test:chaos -- --runTestsByPath test/chaos/svc-unreachable.chaos-spec.ts
```

Requires a running Docker daemon. It is **NOT** part of `npm test` — the unit
config (`jest.config.cjs`) has `rootDir: src` and `testRegex: '.*\.spec\.ts$'`,
neither of which matches `test/chaos/*.chaos-spec.ts`, so the dev loop stays
Docker-free. The chaos tier has its own config, `jest.chaos.cjs`.

Both configs run **native ESM**, so the npm scripts must carry
`NODE_OPTIONS=--experimental-vm-modules`. A bare `jest` against the wrong config
yields a vacuous 0-test green — always check the reported test COUNT.

`npm run typecheck` (`tsconfig.test.json`) covers `test/**` as well as `src/**`,
so a chaos spec cannot rot silently while the tier is not being run.

## What each scenario pins

### `redis-down-at-boot.chaos-spec.ts` — 4 tests

Redis is running but the address the gateway is configured with is unbound, so
the gateway boots into a total Redis outage.

| Assertion | Why it matters |
|---|---|
| The process boots and listens | A gateway that crashed here would crash-loop and never self-heal when Redis returned |
| `GET /health` → 200 | Liveness: the kubelet must NOT restart a process that is merely dependency-blind |
| `GET /ready` → 503, with no host/port echoed in the body | Readiness: pull the pod from rotation (SSE-GW-6: never leak topology to an unauthenticated prober) |
| `GET /ready` → 200 again once Redis returns, same process | Makes the other three non-vacuous — a hard-wired 503, or an ioredis client that stopped retrying, fails here |

`SVC_INTERNAL_URL` is deliberately unset so `/ready`'s svc-reachability probe
short-circuits and the Redis signal is isolated.

### `redis-outage-live-stream.chaos-spec.ts` — 6 tests (RES-SSE-3b)

A real SSE client is streaming when Redis dies underneath it.

| Assertion | Why it matters |
|---|---|
| Baseline: a published event reaches the client | Proves the whole HTTP → controller → Redis SUBSCRIBE → frame path is live before the fault |
| Redis down → client receives `event: gateway-degraded` (`reason: redis-reconnecting`), stream stays open | Pre-RES-SSE-3 the 15s heartbeat kept the stream looking healthy while every real event silently vanished |
| Redis back → same client receives `event: gateway-recovered` | — |
| **A publish AFTER recovery reaches the same still-open client** | **Load-bearing.** `gateway-recovered` fires off ioredis's `ready` event alone — a client that reconnected but dropped every channel subscription emits an identical, entirely reassuring frame. This is the only assertion that distinguishes a real resubscribe from a dead one. It is additionally corroborated server-side via `PUBSUB NUMSUB` |
| `run-finished` still closes the stream and releases the per-org slot | The outage must not leave the connection lifecycle wedged |
| An ioredis reconnect WARN was logged | The operator-facing signal (SSE-GW-14) exists, not just the client-facing one |

### `svc-unreachable.chaos-spec.ts` — 5 tests (RES-SSE-2 / RES-SSE-3)

The stub svc sits behind a chaos proxy; Redis stays up (the ownership cache and
miss-rate limiter are Redis-backed).

| Assertion | Why it matters |
|---|---|
| svc unreachable → **503 + `Retry-After: 5`**, not 403 | Pre-RES-SSE-2 an svc outage 403'd exactly like a real denial; a browser treats 403 as permanent and stops retrying |
| A same-run retry replays 503 from the infra-neg cache — `Retry-After` > 5 (remaining TTL) and the stub records **no new round trip** | RES-SSE-3: a sustained outage must not re-hammer svc once per client retry |
| Negative control: genuinely unknown run → **403**, and svc WAS consulted | Without this the suite would pass on a gateway that 503'd everything, destroying the authz signal |
| Negative control: cross-org run → **403**, no `Retry-After` | Same |
| Positive control: own-org run → 200 `text/event-stream`, slot released on close | Proves the 403/503 paths are not just "everything fails" |

## How the faults are injected

`support/chaosProxy.ts` — an in-process TCP proxy between the gateway and the
real container/stub. `down()` destroys every live socket and stops accepting, so
new connects get ECONNREFUSED: the exact wire-level signature of the backend
process dying, which is what ioredis's reconnect state machine and undici's
connect error actually key off.

This is used instead of `docker stop` / `docker start` because testcontainers v12
exposes `stop()` and `restart()` but no `start()` on a stopped container, so a
stop/start pair with a controllable outage **window** is not expressible; and
because the proxy severs sockets synchronously, giving deterministic timing
instead of seconds of Docker latency. The container keeps running throughout, so
the address the gateway was configured with never changes across the outage and a
direct-to-container publisher can still drive the backend while the gateway is
partitioned from it.

## Container hygiene

Every container is started by the test via `testcontainers` and stopped in an
`afterAll` `finally`, with Ryuk auto-cleanup as the backstop. Nothing in this tier
touches a developer's own Redis/Postgres/Vault — the gateway is always pointed at
the ephemeral container or the chaos proxy, never at `localhost:6379`. After a
run, `docker ps -a --filter label=org.testcontainers=true` should list nothing
from this tier.

## Adding a scenario

1. New file `test/chaos/<name>.chaos-spec.ts`.
2. Set `process.env` (STREAM_REDIS_URL / SVC_INTERNAL_URL / …) in `beforeAll`
   **before** calling `bootGateway()` — it imports `app.module.js` lazily for
   exactly this reason. `JWT_ACCESS_SECRET` and `NODE_ENV` are already set by
   `support/chaosEnv.ts` (a `setupFiles` entry), because `app.module.ts` captures
   the JWT secret at module-eval time, not at DI time.
3. Bound every wait (`waitUntil`, `waitForFrame`, …) so a regression fails with a
   readable message instead of hanging the suite.
4. Stop containers in an `afterAll` `finally`. Bring a downed dependency back
   **up** before `app.close()` — `RedisLifecycle` issues `QUIT` on both clients
   and the subscriber (`maxRetriesPerRequest: null`) can pend on a dead socket.
