// Deterministic regression tests for provider HTTP timeouts and cancellation; no network or keys.
// Usage: bun run scripts/provider-http-smoke.ts
import assert from "node:assert/strict";
import { streamSSE } from "../src/providers/http.ts";

const originalFetch = globalThis.fetch;
const base = { url: "https://example.test", headers: {}, body: "{}", idleMs: 50, retries: 0 };
const mock = (fn: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>) => {
  globalThis.fetch = fn as typeof fetch;
};
const stalled = (status: number, signal?: AbortSignal | null) => new Response(
  new ReadableStream<Uint8Array>({
    start(controller) {
      signal?.addEventListener("abort", () => controller.error(new DOMException("Aborted", "AbortError")), { once: true });
    },
  }),
  { status, headers: { "Content-Type": "text/plain" } },
);
async function collect(overrides: Partial<typeof base> & { signal?: AbortSignal } = {}) {
  const result: unknown[] = [];
  for await (const event of streamSSE({ ...base, ...overrides })) result.push(event);
  return result;
}
try {
  // The watchdog ensures regressions fail instead of hanging this smoke indefinitely.
  for (const [status, expected] of [[503, /API 503: .*unavailable/], [200, /expected text\/event-stream.*unavailable/]] as const) {
    mock(async (_, init) => stalled(status, init?.signal));
    const watchdog = new AbortController();
    const timer = setTimeout(() => watchdog.abort(), 1000);
    try { await assert.rejects(collect({ signal: watchdog.signal }), expected); }
    finally { clearTimeout(timer); }
    console.log(`✓ stalled response ${status} is bounded`);
  }

  mock(async () => new Response("bad request", { status: 400 }));
  await assert.rejects(collect(), /API 400: bad request/);
  console.log("✓ ordinary API error details are preserved");

  mock(async () => new Response('data: {"ok":true}\n\ndata: [DONE]\n\n', {
    headers: { "Content-Type": "text/event-stream" },
  }));
  assert.deepEqual(await collect(), [{ ok: true }]);
  console.log("✓ normal SSE still works");

  mock(async (_, init) => stalled(503, init?.signal));
  const cancel = new AbortController();
  const timer = setTimeout(() => cancel.abort(), 10);
  try { await assert.rejects(collect({ signal: cancel.signal, idleMs: 1000 }), { name: "AbortError" }); }
  finally { clearTimeout(timer); }
  console.log("✓ external abort interrupts diagnostic read");

  const backoffCancel = new AbortController();
  let calls = 0;
  mock(async () => {
    calls++;
    return new Response("busy", { status: 503 });
  });
  const retryTimer = setTimeout(() => backoffCancel.abort(), 10);
  try { await assert.rejects(collect({ retries: 1, signal: backoffCancel.signal }), { name: "AbortError" }); }
  finally { clearTimeout(retryTimer); }
  assert.equal(calls, 1);
  console.log("✓ cancellation during backoff prevents a new request");
} finally {
  globalThis.fetch = originalFetch;
}
