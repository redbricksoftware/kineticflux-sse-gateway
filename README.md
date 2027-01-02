<h1 align="center">@kineticflux/sse-gateway</h1>

<p align="center">
  Per-run Server-Sent Events fan-out gateway for the Kinetic Flux iPaaS.
</p>

<p align="center">
  <a href="https://github.com/redbricksoftware/kineticflux-sse-gateway/blob/main/package.json"><img src="https://img.shields.io/github/package-json/v/redbricksoftware/kineticflux-sse-gateway?color=0ea5e9&label=version" alt="Version" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Elastic%202.0-22c55e" alt="License: Elastic License 2.0" /></a>
  <a href="https://github.com/redbricksoftware/kineticflux-sse-gateway/actions/workflows/ci.yml"><img src="https://github.com/redbricksoftware/kineticflux-sse-gateway/actions/workflows/ci.yml/badge.svg?branch=main" alt="Build Status" /></a>
  <a href="https://github.com/sponsors/redbricksoftware"><img src="https://img.shields.io/badge/Sponsor-GitHub%20Sponsors-ea4aaa?logo=githubsponsors&logoColor=white" alt="Sponsor RedBrick Software" /></a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/NestJS-12-E0234E?logo=nestjs&logoColor=white" alt="NestJS 12" />
  <img src="https://img.shields.io/badge/TypeScript-6-3178C6?logo=typescript&logoColor=white" alt="TypeScript 6" />
  <img src="https://img.shields.io/badge/Redis-Pub%2FSub-DC382D?logo=redis&logoColor=white" alt="Redis Pub/Sub" />
  <img src="https://img.shields.io/badge/database-none-10b981" alt="No database" />
</p>

<p align="center">
  <a href="#scripts">Scripts</a> ·
  <a href="#environment-variables">Environment</a> ·
  <a href="#operational-notes">Operations</a> ·
  <a href="#license">License</a>
</p>

Per-run SSE fan-out gateway for kineticflux. Runs on `:3003` (Redis-only — no DB). The
svc stream→pub-sub bridge `PUBLISH`es into `kf:run:<runId>` Redis channels when run
events arrive; the gateway `SUBSCRIBE`s to those channels and fans each per-run channel
out to browser `EventSource` clients at
`GET /organizations/:orgId/runs/:flowRunId/events`. Auth is performed locally: the
gateway verifies the access token using `JWT_ACCESS_SECRET` (must equal svc's
`JWT_ACCESS_SECRET`) and gates every subscription via a run↔org ownership check against
svc's `/internal/runs/:id/owner` endpoint, keyed by `SVC_INTERNAL_TOKEN`.

## Scripts

| Script | Command | Purpose |
|---|---|---|
| `build` | `nest build` | Compile to `dist/` |
| `start` | `node dist/main.js` | Production start |
| `start:dev` | `NODE_ENV=development nest start --watch` | Watch-mode dev start with pretty logs |
| `test` | `NODE_OPTIONS=--experimental-vm-modules jest` | Run unit tests |
| `test:chaos` | `NODE_OPTIONS=--experimental-vm-modules jest --config jest.chaos.cjs` | Chaos smoke tier — real Docker deps taken down and back up (see below) |
| `typecheck` | `tsc -p tsconfig.test.json --noEmit` | Full type-check (src + test-support + test) |
| `lint` | `eslint "{src,test-support,test}/**/*.ts"` | Lint |
| `lint:fix` | `eslint "{src,test-support,test}/**/*.ts" --fix` | Lint + auto-fix |
| `format` | `prettier --write "{src,test-support,test}/**/*.ts"` | Format |
| `hooks:install` | `git config core.hooksPath .githooks` | Install git hooks (run once after clone) |

### Chaos smoke tier (RES-X-7)

`npm run test:chaos` boots the real `AppModule` in-process against **testcontainers**
Redis and then injects real faults — Redis unreachable at boot, Redis dying under a
live SSE client, svc unreachable — to prove the RES-SSE-1/2/3 behaviors against a
real ioredis reconnect and a real ECONNREFUSED rather than a mock. It needs a Docker
daemon, has its own jest config (`jest.chaos.cjs`, `testRegex` on
`test/chaos/*.chaos-spec.ts`), and is deliberately **not** part of `npm test` so the
dev loop stays Docker-free. Scenario-by-scenario detail: [`test/chaos/README.md`](test/chaos/README.md).

## Environment variables

| Var | Required (prod) | Default | Purpose |
|---|---|---|---|
| `JWT_ACCESS_SECRET` | yes | `dev-access-secret` (dev only) | Verifies svc access tokens — MUST equal svc's `JWT_ACCESS_SECRET` or every stream 401s (signature verification fails in `SseAuthGuard` before any org/ownership 403 gate) |
| `INTERNAL_HTTP_HOSTS` | no | — | Containers of a private network that may be called over plain http, e.g. `svc` |
| `SVC_INTERNAL_URL` | yes (https, non-loopback, origin only — no path) | — | svc base URL for the run-ownership check |
| `SVC_INTERNAL_TOKEN` | yes | — | Bearer + HMAC key for `/internal/runs/:id/owner` |
| `CORS_ALLOWED_ORIGINS` | yes | — | Comma-separated strict origin allowlist (no `*`) |
| `STREAM_REDIS_URL` / `REDIS_URL` | no | `redis://localhost:6379` | Redis pub/sub source (`STREAM_REDIS_URL` preferred; falls back to `REDIS_URL`) |
| `SSE_REDIS_COMMAND_TIMEOUT_MS` | no | `5000` | Hard per-command deadline for the COMMAND Redis client once a command is in flight (SSE-PERF-004) |
| `SSE_GATEWAY_PORT` | no | `3003` | Listen port |
| `SSE_PER_ORG_LIMIT` | no | `50` | Max concurrent SSE streams per org |
| `SSE_HEARTBEAT_MS` | no | `15000` | SSE comment heartbeat interval (ms) |
| `SSE_IDLE_TIMEOUT_MS` | no | `600000` | Idle-connection reaper timeout (ms) |
| `SSE_MAX_SESSION_MS` | no | `900000` | Absolute per-connection SSE session ceiling (ms). A stream also ends when the access token it was opened with expires, whichever comes first. It forces a reconnect + fresh auth even on a continuously-active stream. **Set ≤ the access-token TTL** (`JWT_ACCESS_EXPIRES_IN`, svc default 15 min) — a larger value would let a revoked token outlive one token lifetime on a live stream, defeating the re-auth bound (SSE-SEC-001 Part A) |
| `SSE_SUBSCRIBE_TIMEOUT_MS` | no | `10000` | Deadline on the first-writer Redis `SUBSCRIBE` (ms). The subscriber client runs with `maxRetriesPerRequest: null` and no `commandTimeout` so a long-lived subscription survives reconnects, which also means a `SUBSCRIBE` into a wedged connection can pend forever. At this deadline the subscribe is abandoned and every writer on the channel is failed fast, so each `EventSource` reconnects and re-elects a fresh first-writer. **Keep it well under `SSE_IDLE_TIMEOUT_MS`** — otherwise viewers sit on a heartbeating but event-dead stream until the idle reaper notices (SSE-BUG-002 part 2) |
| `SVC_INTERNAL_TIMEOUT_MS` | no | `5000` | Run-ownership fetch timeout (ms) |
| `SVC_HEALTH_TIMEOUT_MS` | no | `1500` | Timeout (ms) for `/ready`'s svc-reachability probe (`GET SVC_INTERNAL_URL/health` — svc's public liveness endpoint, RES-SSE-3) |
| `SHUTDOWN_DRAIN_MS` | no | `4000` | Bounded grace window (ms) `beforeApplicationShutdown` waits for open SSE streams to close naturally after the `gateway-shutdown` broadcast, before Nest's `forceCloseConnections` backstop takes over (RES-SSE-4a) |
| `MAX_TOTAL_CONNECTIONS` | no | `2000` | Process-wide soft ceiling on concurrent SSE connections (in-process counter, checked alongside — and before — the per-org cap) — `429 too_many_connections` over the limit (RES-SSE-4b) |
| `SVC_RUN_OWNER_CACHE_TTL_MS` | no | `300000` | Positive run→org ownership cache TTL (ms). Redis-backed (RW-POLISH-sse-3), shared across every gateway replica |
| `SVC_RUN_OWNER_NEG_CACHE_TTL_MS` | no | `5000` | Negative (real 404, run genuinely does not exist) ownership cache TTL (ms). Redis-backed, shared across replicas |
| `SVC_RUN_OWNER_INFRA_NEG_CACHE_TTL_MS` | no | `15000` | TTL (ms) for the cached "svc unreachable" ownership marker — deliberately WIDER than the real-404 TTL above, so a sustained svc outage doesn't drive a fresh HMAC-signed fetch on every reconnect for the same run (RES-SSE-3). Redis-backed, shared across replicas |
| `SVC_RUN_OWNER_MAX_MISSES` | no | `20` | Per-(org,user) cap on ownership cache-misses per fixed window before getRunOrg short-circuits to 429 (SSE-GW-7 miss-rate limiter). Redis-backed (RW-POLISH-sse-3): the budget is now shared across every gateway replica instead of N×`SVC_RUN_OWNER_MAX_MISSES` per replica |
| `SVC_RUN_OWNER_MISS_WINDOW_MS` | no | `60000` | Fixed window (ms) for the per-(org,user) `SVC_RUN_OWNER_MAX_MISSES` counter. Windows are FIXED, globally-aligned buckets (`floor(now / SVC_RUN_OWNER_MISS_WINDOW_MS)`), not a per-identity rolling window — the standard fixed-window-counter tradeoff, in exchange for the counter living in Redis and being trivially safe to refund across window rollovers (RW-POLISH-sse-3) |
| `NODE_ENV` | — | — | `development` relaxes JWT/URL/CORS validation + enables dev secret default |

The gateway reads `.env` of its working directory at start, if there is one. What is set in the environment wins.
See `.env.example` for local-dev placeholder values.

## Operational notes

### Clock sync (SEC-2)
The gateway authenticates run-ownership calls to svc using HMAC-SHA256 over the v2
canonical string `method\npath\ntimestamp\nnonce\nsha256hex(body)` — built via
shared-dto's `internalHmacCanonicalStringV2` and sent with `X-Internal-Nonce` +
`X-Internal-Sig-Version: 2` headers (svc verifies v2 only since the 2026-06-04
cutover; the nonce + body hash are the replay protections v1 lacked). The svc verifier
tolerates only −30s/+5s clock skew. If the gateway host's clock drifts beyond that
window, every ownership check returns 401 and every SSE subscription 403s. Keep all
hosts NTP-synced.

### Token verification scope + revocation staleness (SEC-5 / SSE-SEC-001 / SSE-ARCH-002)
The gateway verifies **only the JWT signature and expiry**. It does NOT replicate the two
extra checks svc's `AccessTokenStrategy.validate` performs, so the two verifiers of the
same access token diverge on revocation semantics:

- **Membership/permission staleness.** Org membership AND the per-org permission grants
  (including `FLOW_READ`, required to open a stream — see SSE-ARCH-001) are read from the
  signed token, not re-queried per request. A membership or permission revoked after
  issuance is honored until the token expires.
- **Hard revocation (`tokenVersion`) and user deactivation are NOT honored.** svc bumps a
  per-user `tokenVersion` on password change / logout-all / suspected token theft and
  rejects any token whose `tokenVersion` claim no longer matches; it also rejects a
  DEACTIVATED user (`findActiveById`). The gateway does neither, so a token svc actively
  rejects can still open **new** SSE streams here until the access token expires (svc
  default TTL 15 min, `JWT_ACCESS_EXPIRES_IN`).

The run↔org ownership gate still enforces that the run belongs to the claimed org. Keep
the access-token TTL short to bound the window.

**Enforcement of the `tokenVersion`/active-user checks is deferred** — it requires a new
svc `/internal` endpoint (e.g. `GET /internal/users/:id/token-version`, cacheable like the
run-ownership lookup), a cross-repo change. If the access-token TTL is ever raised beyond
~15 min, that endpoint plus a mid-stream re-check become required.

### Readiness vs liveness
- `GET /health` — liveness probe. Always returns `200` if the process is up, regardless
  of Redis/svc availability.
- `GET /ready` — readiness probe. PINGs Redis, then (RES-SSE-3) performs a bounded GET
  against `SVC_INTERNAL_URL/health` (svc's public liveness endpoint) and returns `503`
  if either is unavailable — a pod that will 403/503 every new stream because svc is
  down is taken out of rotation instead of looking healthy. Point infra readiness
  probes at `/ready` so traffic is not routed before both dependencies are reachable.
  The svc check is skipped when `SVC_INTERNAL_URL` is unset (dev-only).

**Both endpoints are unauthenticated by design** (standard k8s probe targets). `/ready`
reflects Redis and svc reachability (`200` vs `503`) with a GENERIC failure message —
never the configured host/URL — so they MUST still be blocked from external traffic at
the infrastructure layer (LB/ingress source-IP allowlist or k8s NetworkPolicy) to
prevent internet-visible Redis/svc-state inference (SSE-GW-6).

### SIGTERM drain (RES-SSE-4a)
Before this, `forceCloseConnections: true` meant every rolling deploy abruptly severed
every open SSE stream with zero warning. `beforeApplicationShutdown` (wired via
`app.enableShutdownHooks()` in `main.ts`) now runs a bounded drain first:
1. New `subscribe()` calls are rejected immediately with `503` + `Retry-After: 1` (no
   per-org slot consumed) — the pod is going away regardless, so route the client
   elsewhere right away rather than admitting a stream about to be force-closed.
2. Every already-open connection receives one `gateway-shutdown` frame (see the SSE
   events table below) so its `EventSource` can reconnect proactively.
3. The gateway waits up to `SHUTDOWN_DRAIN_MS` (default 4s) for those connections to
   close naturally — exiting early the moment the last one leaves, never waiting out
   the full window unnecessarily.
   Until then they get run events as before.
4. The gateway ends the streams that are left and waits until every per-org slot is given
   back, so that viewers who come back on another pod are not counted twice.
5. Control returns to Nest's shutdown sequence, which closes the server
   (`forceCloseConnections: true` — kept as the backstop) and then leaves Redis.

### Gateway-level SSE events (RES-SSE-3b / RES-SSE-4a)
In addition to per-run events (`event: <run-event-type>\ndata: <run-event-json>\n\n`,
carrying `runId`), every stream can receive OUT-OF-BAND gateway-level events — same SSE
frame shape, but informational and NOT scoped to any run:

| Event | When | `data` payload |
|---|---|---|
| `gateway-degraded` | The SUBSCRIBER Redis client enters `reconnecting`. Sampled to at most one frame per outage episode per connection (ioredis's backoff can fire `reconnecting` repeatedly for the same outage). | `{ "reason": "redis-reconnecting" }` |
| `gateway-recovered` | The subscriber re-enters `ready` AFTER a broadcasted `gateway-degraded` (never fires on the subscriber's initial boot connect). | `{}` |
| `gateway-shutdown` | This pod is draining for SIGTERM (RES-SSE-4a). Browsers' `EventSource` auto-reconnects; combined with the `retry: 5000` hint sent at connect, clients land on another pod. | `{ "retryAfterMs": number }` |

Treat these as informational (e.g. a "reconnecting to live updates" banner) — never a
substitute for the per-run event stream, which keeps flowing on the same connection once
the underlying issue clears. See `broadcastGatewayEvent` in `sseFanout.service.ts` for
the canonical implementation.

### Git hooks (CFG-8)
Run `npm run hooks:install` once after cloning. This installs the `.githooks/`
pre-commit hook that auto-bumps the patch version on every commit.

## Contributing

Contributions are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md). Please report security problems privately, as described in [SECURITY.md](SECURITY.md).

## License

[Elastic License 2.0](./LICENSE) © Red Brick Software. You can use, modify, and self-host this software, but you may
not offer it to third parties as a hosted or managed service.
