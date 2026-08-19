import http from 'node:http';
import type { AddressInfo } from 'node:net';

/**
 * Minimal stand-in for svc's internal ownership surface
 * (`GET /internal/runs/:flowRunId/owner`, consumed by RunOwnershipService) plus
 * the public `GET /health` that `/ready` probes.
 *
 * Deliberately does NOT verify the v2 internal HMAC headers: these chaos tests
 * pin AVAILABILITY behavior (what the gateway does when svc is reachable vs
 * not), and the HMAC contract already has its own coverage in
 * runOwnership.service.spec.ts. The stub records every request path so a test
 * can assert whether a round trip actually happened.
 */
export interface StubSvc {
  readonly port: number;
  /** Path-less origin — SVC_INTERNAL_URL rejects a path component (OWN-2). */
  readonly origin: string;
  readonly requests: string[];
  /** `orgId` → 200 `{organizationId}`; `null` → 404 (authoritative "no such run"). */
  setOwner(flowRunId: string, orgId: string | null): void;
  reset(): void;
  close(): Promise<void>;
}

const OWNER_ROUTE = /^\/internal\/runs\/([^/]+)\/owner$/;

export async function startStubSvc(): Promise<StubSvc> {
  const owners = new Map<string, string | null>();
  const requests: string[] = [];

  const server = http.createServer((req, res) => {
    const path = (req.url ?? '').split('?')[0];
    requests.push(path);

    if (path === '/health') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok' }));
      return;
    }

    const match = OWNER_ROUTE.exec(path);
    if (match) {
      const runId = decodeURIComponent(match[1]);
      const org = owners.get(runId);
      // Unregistered run ids answer 404 too — the same AUTHORITATIVE
      // "no such run" svc gives, which the gateway maps to 403.
      if (org === undefined || org === null) {
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ statusCode: 404, message: 'Not Found' }));
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ organizationId: org }));
      return;
    }

    res.writeHead(404).end();
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const port = (server.address() as AddressInfo).port;

  return {
    port,
    origin: `http://127.0.0.1:${port}`,
    requests,
    setOwner: (flowRunId, orgId) => owners.set(flowRunId, orgId),
    reset: () => {
      owners.clear();
      requests.length = 0;
    },
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}
