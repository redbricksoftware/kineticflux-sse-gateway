import http from 'node:http';

/**
 * A raw-HTTP SSE client — the browser `EventSource` wire contract without the
 * browser. Node has no built-in EventSource and the gateway's frames are what
 * matters here, so this reads the chunked `text/event-stream` body directly and
 * splits it into complete `\n\n`-terminated frames.
 *
 * Every wait is DEADLINE-BOUND: a scenario that regresses fails with a readable
 * message (including the frames actually received) instead of hanging the suite.
 */
export interface SseClient {
  readonly statusCode: number;
  readonly headers: http.IncomingHttpHeaders;
  /** Complete frames received so far, in arrival order. */
  readonly frames: readonly string[];
  /** True once the server ended the response. */
  readonly ended: boolean;
  /** Waits for a frame whose `event:` line is exactly `name`. Returns the frame. */
  waitForEvent(name: string, timeoutMs?: number): Promise<string>;
  /** Waits for any frame satisfying `predicate`. Returns the frame. */
  waitForFrame(label: string, predicate: (frame: string) => boolean, timeoutMs?: number): Promise<string>;
  close(): void;
}

export function openSse(port: number, path: string, token: string, timeoutMs = 10_000): Promise<SseClient> {
  return new Promise<SseClient>((resolve, reject) => {
    const frames: string[] = [];
    let buffer = '';
    let ended = false;

    const req = http.request({ host: '127.0.0.1', port, path, method: 'GET', headers: { Authorization: `Bearer ${token}`, Accept: 'text/event-stream' } }, (res) => {
      res.setEncoding('utf8');
      res.on('data', (chunk: string) => {
        buffer += chunk;
        // SSE frames are separated by a blank line. Keep the trailing partial.
        let idx = buffer.indexOf('\n\n');
        while (idx !== -1) {
          frames.push(buffer.slice(0, idx + 2));
          buffer = buffer.slice(idx + 2);
          idx = buffer.indexOf('\n\n');
        }
      });
      res.on('end', () => {
        ended = true;
      });
      res.on('close', () => {
        ended = true;
      });

      const waitForFrame = async (label: string, predicate: (frame: string) => boolean, waitMs = 20_000): Promise<string> => {
        const deadline = Date.now() + waitMs;
        for (;;) {
          const hit = frames.find(predicate);
          if (hit !== undefined) return hit;
          if (Date.now() >= deadline) {
            throw new Error(`SSE wait timed out after ${waitMs}ms waiting for ${label}. Frames so far (${frames.length}): ${JSON.stringify(frames)}`);
          }
          await new Promise<void>((r) => setTimeout(r, 25));
        }
      };

      const client: SseClient = {
        statusCode: res.statusCode ?? 0,
        headers: res.headers,
        frames,
        get ended() {
          return ended;
        },
        waitForEvent: (name, waitMs) => waitForFrame(`event: ${name}`, (f) => f.startsWith(`event: ${name}\n`), waitMs),
        waitForFrame,
        close: () => {
          res.destroy();
          req.destroy();
        },
      };
      resolve(client);
    });

    req.setTimeout(timeoutMs, () => {
      req.destroy(new Error(`SSE connect timed out after ${timeoutMs}ms`));
    });
    req.on('error', reject);
    req.end();
  });
}

/** Bounded poll for an async condition; throws a labelled error at the deadline. */
export async function waitUntil(label: string, condition: () => boolean | Promise<boolean>, timeoutMs = 30_000, intervalMs = 100): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  for (;;) {
    try {
      if (await condition()) return;
      lastErr = undefined;
    } catch (err) {
      lastErr = err;
    }
    if (Date.now() >= deadline) {
      const detail = lastErr instanceof Error ? lastErr.message : lastErr !== undefined ? JSON.stringify(lastErr) : undefined;
      throw new Error(`waitUntil timed out after ${timeoutMs}ms: ${label}${detail ? ` (last error: ${detail})` : ''}`);
    }
    await new Promise<void>((r) => setTimeout(r, intervalMs));
  }
}
