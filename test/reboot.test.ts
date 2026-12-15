import { describe, it, expect, afterEach } from "vitest";
import * as http from "http";
import type * as net from "net";
import { AddressInfo } from "net";
import { TimestarClient, TimestarError, initProto, codecs } from "../src/index";
import type { RecoveryStateEvent } from "../src/index";

function getEphemeralPort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = http.createServer();
    s.listen(0, "127.0.0.1", () => {
      const port = (s.address() as AddressInfo).port;
      s.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

function createClosableServer(handler: http.RequestListener) {
  const sockets = new Set<net.Socket>();
  const server = http.createServer(handler);
  server.on("connection", (sock) => {
    sockets.add(sock);
    sock.on("close", () => sockets.delete(sock));
  });
  return {
    server,
    listen(port: number) {
      return new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, "127.0.0.1", () => {
          server.removeListener("error", reject);
          resolve();
        });
      });
    },
    destroyAllSockets() {
      for (const s of sockets) s.destroy();
      sockets.clear();
    },
    close() {
      this.destroyAllSockets();
      return new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

describe("Server reboot resilience (RecoveryCoordinator)", () => {
  const cleanup: Array<() => Promise<void> | void> = [];

  afterEach(async () => {
    while (cleanup.length > 0) {
      await cleanup.pop()!();
    }
  });

  it("queues concurrent TSDB + DocDB requests across a full server outage and completes all on recovery", async () => {
    await initProto();
    const port = await getEphemeralPort();
    const writeOkBody = Buffer.from(
      codecs.WriteResponse.encodeSync({ status: "success", pointsWritten: 1, failedWrites: 0, errors: [] }),
    );
    const queryOkBody = Buffer.from(
      codecs.QueryResponse.encodeSync({
        status: "success",
        series: [],
        statistics: {
          seriesCount: 0,
          pointCount: 0,
          executionTimeMs: 1,
          shardsQueried: [0],
          failedSeriesCount: 0,
          truncated: false,
          truncationReason: "",
        },
        errorCode: "",
        errorMessage: "",
      }),
    );

    let healthCalls = 0;
    let docInserts = 0;
    let docUpdates = 0;
    const srv = createClosableServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        if (req.url === "/health") {
          healthCalls++;
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"status":"healthy"}');
          return;
        }
        if (req.url === "/write") {
          res.writeHead(200, { "Content-Type": "application/x-protobuf" });
          res.end(writeOkBody);
          return;
        }
        if (req.url === "/query") {
          res.writeHead(200, { "Content-Type": "application/x-protobuf" });
          res.end(queryOkBody);
          return;
        }
        if (req.url?.endsWith("/insert")) {
          docInserts++;
          const parsed = JSON.parse(Buffer.concat(chunks).toString("utf-8"));
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ status: "success", documents: [parsed.document], count: 1, written: 1 }));
          return;
        }
        if (req.url?.endsWith("/query")) {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ status: "success", documents: [{ id: "d1", ok: true }], count: 1 }));
          return;
        }
        if (req.url?.endsWith("/update")) {
          docUpdates++;
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ status: "success", documents: [{ id: "d1", count: 1 }], count: 1, written: 1 }));
          return;
        }
        res.writeHead(404);
        res.end();
      });
    });

    const transitions: RecoveryStateEvent[] = [];
    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: {
        maxWaitMs: 10_000,
        initialBackoffMs: 60,
        maxBackoffMs: 150,
        healthProbeTimeoutMs: 500,
        recoveryConcurrency: 4,
        onStateChange: (ev) => transitions.push(ev),
      },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // Server is DOWN (port closed -> ECONNREFUSED). Fire 16 concurrent mixed requests
    // including a non-idempotent $inc update (safe because it failed pre-send!).
    const pending: Array<Promise<unknown>> = [];
    for (let i = 0; i < 4; i++) {
      pending.push(client.write({ measurement: "m", fields: { v: i }, timestamps: [BigInt(i + 1)] }));
      pending.push(client.query("avg:m"));
      pending.push(client.docdb.insert("p1", "col", { name: `doc-${i}` }));
      pending.push(client.docdb.update("p1", "col", { id: "d1" }, { $inc: { count: 1 } }));
    }

    // Let them hit ECONNREFUSED and coalesce into recovering state
    await new Promise((r) => setTimeout(r, 150));
    expect(client.recoveryState).toBe("recovering");
    expect(client.queuedRequestCount).toBeGreaterThan(0);

    // Now start the server (simulating TimeStar finishing WAL replay & binding port)
    await srv.listen(port);

    const results = await Promise.all(pending);
    expect(results).toHaveLength(16);
    expect(docInserts).toBe(4);
    expect(docUpdates).toBe(4);
    expect(healthCalls).toBeGreaterThanOrEqual(1);
    expect(healthCalls).toBeLessThanOrEqual(3); // Single-flight probe, not 16x probes
    expect(client.recoveryState).toBe("healthy");
    expect(transitions.map((t) => t.state)).toEqual(["recovering", "healthy"]);
    expect(transitions[1].downtimeMs).toBeGreaterThan(50);
  });

  it("retries idempotent ops on mid-flight ECONNRESET, but protects non-idempotent $inc from double-execution", async () => {
    const port = await getEphemeralPort();
    const attemptsByPath = new Map<string, number>();

    const srv = createClosableServer((req, res) => {
      const url = req.url ?? "/";
      const chunks: Buffer[] = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        if (url === "/health") {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"status":"healthy"}');
          return;
        }
        const n = (attemptsByPath.get(url) ?? 0) + 1;
        attemptsByPath.set(url, n);
        // Drop the socket AFTER receiving the full request body on attempt 1
        if (n === 1) {
          req.socket.destroy();
          return;
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ status: "success", documents: [{ id: "x", v: n }], count: 1, written: 1 }));
      });
    });
    await srv.listen(port);

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: {
        maxWaitMs: 5_000,
        initialBackoffMs: 40,
        maxBackoffMs: 100,
      },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // 1. Idempotent docdb.query retries and succeeds on attempt 2
    const qRes = await client.docdb.query("p1", "qcol", {});
    expect(qRes.count).toBe(1);
    expect(attemptsByPath.get("/docdb/p1/qcol/query")).toBe(2);

    // 2. docdb.insert (client-assigned UUID -> upsert -> idempotent) retries and succeeds
    const insRes = await client.docdb.insert("p1", "icol", { name: "safe" });
    expect(insRes.count).toBe(1);
    expect(attemptsByPath.get("/docdb/p1/icol/insert")).toBe(2);

    // 3. Idempotent docdb.update ($set) retries and succeeds
    const setRes = await client.docdb.update("p1", "scol", { id: "x" }, { $set: { a: 1 } });
    expect(setRes.count).toBe(1);
    expect(attemptsByPath.get("/docdb/p1/scol/update")).toBe(2);

    // 4. Non-idempotent docdb.update ($inc) MUST NOT retry after bytes were sent
    const incErr = await client.docdb
      .update("p1", "inccol", { id: "x" }, { $inc: { n: 1 } })
      .catch((e) => e);
    expect(incErr).toBeInstanceOf(TimestarError);
    expect(incErr.code).toBe("AMBIGUOUS_WRITE_ERROR");
    expect(attemptsByPath.get("/docdb/p1/inccol/update")).toBe(1);

    // 5. Explicit opt-in `retryNonIdempotent: true` DOES retry
    const optInRes = await client.docdb.update(
      "p1",
      "optincol",
      { id: "x" },
      { $inc: { n: 1 } },
      { retryNonIdempotent: true },
    );
    expect(optInRes.count).toBe(1);
    expect(attemptsByPath.get("/docdb/p1/optincol/update")).toBe(2);
  });

  it("does NOT block healthy DocDB reads when /write gets 503 Retry-After congestion", async () => {
    await initProto();
    const port = await getEphemeralPort();
    const writeOkBody = Buffer.from(
      codecs.WriteResponse.encodeSync({ status: "success", pointsWritten: 1, failedWrites: 0, errors: [] }),
    );
    let writeCount = 0;

    const srv = createClosableServer((req, res) => {
      req.resume();
      req.on("end", () => {
        if (req.url === "/write") {
          writeCount++;
          if (writeCount === 1) {
            res.writeHead(503, { "Content-Type": "application/json", "Retry-After": "1" });
            res.end('{"status":"error","error":"congested"}');
            return;
          }
          res.writeHead(200, { "Content-Type": "application/x-protobuf" });
          res.end(writeOkBody);
          return;
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end('{"status":"success","documents":[],"count":0}');
      });
    });
    await srv.listen(port);

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: { maxWaitMs: 5_000 },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    const writePromise = client.write({ measurement: "m", fields: { v: 1 }, timestamps: [1n] });
    // Small tick so /write has received its 503 Retry-After: 1
    await new Promise((r) => setTimeout(r, 50));
    expect(client.recoveryState).toBe("healthy");

    const t0 = Date.now();
    const docRes = await client.docdb.query("p1", "c1", {});
    expect(Date.now() - t0).toBeLessThan(300);
    expect(docRes.count).toBe(0);

    const writeRes = await writePromise;
    expect(writeRes.status).toBe("success");
    expect(writeCount).toBe(2);
  });

  it("respects maxWaitMs expiry, AbortSignal cancellation, and maxQueuedRequests cap", async () => {
    const port = await getEphemeralPort();
    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: {
        maxWaitMs: 5_000,
        initialBackoffMs: 200,
        maxBackoffMs: 500,
        maxQueuedRequests: 2,
      },
    });
    cleanup.push(() => client.close());

    // 1. Short per-call maxWaitMs expires promptly
    const t0 = Date.now();
    const expiredErr = await client.docdb.query("p1", "c1", {}, { maxWaitMs: 120 }).catch((e) => e);
    expect(expiredErr).toBeInstanceOf(TimestarError);
    expect(expiredErr.code).toBe("SERVER_UNAVAILABLE");
    expect(Date.now() - t0).toBeLessThan(1000);

    // 2. AbortSignal cancels immediately while queued
    const ac = new AbortController();
    const abortedPromise = client.docdb.query("p1", "c1", {}, { signal: ac.signal }).catch((e) => e);
    await new Promise((r) => setTimeout(r, 30));
    ac.abort();
    const abortErr = await abortedPromise;
    expect(abortErr).toBeInstanceOf(TimestarError);
    expect(abortErr.code).toBe("ABORTED");

    // 3. maxQueuedRequests cap rejects overflow with QUEUE_FULL
    const acAll = new AbortController();
    const w1 = client.docdb.query("p1", "c1", {}, { signal: acAll.signal }).catch((e) => e);
    const w2 = client.docdb.query("p1", "c1", {}, { signal: acAll.signal }).catch((e) => e);
    const w3 = client.docdb.query("p1", "c1", {}, { signal: acAll.signal }).catch((e) => e);
    const overflowErr = await w3;
    expect(overflowErr).toBeInstanceOf(TimestarError);
    expect(overflowErr.code).toBe("QUEUE_FULL");
    acAll.abort();
    await Promise.all([w1, w2]);
  });

  it("preserves HTTP 503 status error when 503 without Retry-After exhausts maxWaitMs and does not spin-nuke pool when /health is 200", async () => {
    const port = await getEphemeralPort();
    let healthCount = 0;
    let queryCount = 0;
    const srv = createClosableServer((req, res) => {
      req.resume();
      req.on("end", () => {
        if (req.url === "/health") {
          healthCount++;
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"status":"healthy"}');
          return;
        }
        queryCount++;
        res.writeHead(503, { "Content-Type": "application/json" });
        res.end('{"status":"error","error":"shard overloaded"}');
      });
    });
    await srv.listen(port);

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: {
        maxWaitMs: 600,
        initialBackoffMs: 50,
        maxBackoffMs: 120,
      },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    const err = await client.docdb.query("p1", "c1", {}).catch((e) => e);
    expect(err).toBeInstanceOf(TimestarError);
    expect(err.statusCode).toBe(503);
    expect(err.message).toContain("shard overloaded");
    // Only escalated to /health probe at most once (not spinning on every retry)
    expect(healthCount).toBeLessThanOrEqual(1);
    expect(queryCount).toBeGreaterThanOrEqual(3);
  });

  it("rejects queued maxSockets requests immediately when client.close() is called", async () => {
    const port = await getEphemeralPort();
    const pendingRes: http.ServerResponse[] = [];
    const srv = createClosableServer((req, res) => {
      req.resume();
      req.on("end", () => {
        // Hold open until test finishes
        pendingRes.push(res);
      });
    });
    await srv.listen(port);

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      maxSockets: 1,
      requestTimeoutMs: 10_000,
      retry: { enabled: false },
    });
    cleanup.push(() => srv.close());

    // First request occupies the single socket; second queues behind maxSockets=1
    const p1 = client.docdb.query("p1", "c1", {}).catch((e) => e);
    const p2 = client.docdb.query("p1", "c1", {}).catch((e) => e);
    await new Promise((r) => setTimeout(r, 50));

    const t0 = Date.now();
    client.close();
    const [e1, e2] = await Promise.all([p1, p2]);
    expect(Date.now() - t0).toBeLessThan(500);
    expect(e1).toBeInstanceOf(TimestarError);
    expect(e2).toBeInstanceOf(TimestarError);
    expect(e1.code).toBe("CLIENT_CLOSED");
    expect(e2.code).toBe("CLIENT_CLOSED");
  });

  it("handles double-failure during post-recovery pacing without leaking waiters or stalling", async () => {
    const port = await getEphemeralPort();
    let failFirstWave = true;
    let waveHits = 0;

    const srv = createClosableServer((req, res) => {
      req.resume();
      req.on("end", () => {
        if (req.url === "/health") {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"status":"healthy"}');
          return;
        }
        if (failFirstWave) {
          waveHits++;
          if (waveHits >= 2) {
            failFirstWave = false;
          }
          req.socket.destroy();
          return;
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end('{"status":"success","documents":[],"count":0}');
      });
    });

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: {
        maxWaitMs: 6_000,
        initialBackoffMs: 40,
        maxBackoffMs: 100,
        recoveryConcurrency: 2,
      },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // Start while server is down so all 10 requests park in waiters -> triggers pacing on recovery
    const reqs = Array.from({ length: 10 }, () => client.docdb.query("p1", "c1", {}));
    await new Promise((r) => setTimeout(r, 80));
    expect(client.recoveryState).toBe("recovering");

    // Bring server up; first 2 paced requests hit ECONNRESET (double-failure!), then succeed
    await srv.listen(port);
    const results = await Promise.all(reqs);
    expect(results).toHaveLength(10);
    expect(client.recoveryState).toBe("healthy");
    expect(client.queuedRequestCount).toBe(0);
  });

  it("propagates onBytes caller errors and mid-body AbortSignal immediately without tripping recovery", async () => {
    const port = await getEphemeralPort();
    let reqCount = 0;
    const srv = createClosableServer((req, res) => {
      req.resume();
      req.on("end", () => {
        reqCount++;
        res.writeHead(200, { "Content-Type": "application/json" });
        // Stream response in two chunks so onBytes/abort fires mid-body
        res.write('{"status":"success","documents":[');
        setTimeout(() => {
          if (!res.destroyed) {
            res.end('{"id":"1"}],"count":1}');
          }
        }, 80);
      });
    });
    await srv.listen(port);

    const transitions: RecoveryStateEvent[] = [];
    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: { maxWaitMs: 5_000, onStateChange: (ev) => transitions.push(ev) },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // 1. onBytes budget throw must propagate directly with 0 retries and no recovery transition
    class BudgetExceededError extends Error {}
    const budgetErr = await client.docdb
      .query("p1", "c1", {}, {
        onBytes: () => {
          throw new BudgetExceededError("over budget");
        },
      })
      .catch((e) => e);
    expect(budgetErr).toBeInstanceOf(BudgetExceededError);
    expect(reqCount).toBe(1);
    expect(client.recoveryState).toBe("healthy");
    expect(transitions).toHaveLength(0);

    // 2. AbortSignal firing mid-body must reject ABORTED without tripping recovery
    const ac = new AbortController();
    const abortErr = await client.docdb
      .query("p1", "c1", {}, {
        signal: ac.signal,
        onBytes: () => ac.abort(),
      })
      .catch((e) => e);
    expect(abortErr).toBeInstanceOf(TimestarError);
    expect(abortErr.code).toBe("ABORTED");
    expect(reqCount).toBe(2);
    expect(client.recoveryState).toBe("healthy");
    expect(transitions).toHaveLength(0);
  });

  it("fails fast on slow query timeout when /health is 200 (no retry storm), and supports maxWaitMs: Infinity", async () => {
    const port = await getEphemeralPort();
    let slowCalls = 0;
    const srv = createClosableServer((req, res) => {
      req.resume();
      req.on("end", () => {
        if (req.url === "/health") {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"status":"healthy"}');
          return;
        }
        slowCalls++;
        // Hold open longer than timeoutMs
        setTimeout(() => {
          if (!res.destroyed) {
            res.writeHead(200, { "Content-Type": "application/json" });
            res.end('{"status":"success","documents":[],"count":0}');
          }
        }, 500);
      });
    });
    await srv.listen(port);

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      requestTimeoutMs: 120,
      retry: { maxWaitMs: 10_000, healthProbeTimeoutMs: 500 },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // Slow query against healthy server must fail fast on attempt 1 (no 10s retry storm)
    const t0 = Date.now();
    const err = await client.docdb.query("p1", "slow", {}).catch((e) => e);
    expect(err).toBeInstanceOf(TimestarError);
    expect(err.code).toBe("TIMEOUT");
    expect(slowCalls).toBe(1);
    expect(Date.now() - t0).toBeLessThan(600);

    // maxWaitMs: Infinity must NOT overflow 32-bit setTimeout to 1ms when waiting on recovery
    const deadPort = await getEphemeralPort();
    const infClient = new TimestarClient({
      host: "127.0.0.1",
      port: deadPort,
      retry: { maxWaitMs: Infinity, initialBackoffMs: 40, maxBackoffMs: 80 },
    });
    cleanup.push(() => infClient.close());

    const ac = new AbortController();
    const p = infClient.docdb.query("p1", "c1", {}, { signal: ac.signal }).catch((e) => e);
    // Must stay queued past 100ms (not reject in 1ms!)
    await new Promise((r) => setTimeout(r, 120));
    expect(infClient.recoveryState).toBe("recovering");
    ac.abort();
    const abortErr = await p;
    expect(abortErr).toBeInstanceOf(TimestarError);
    expect(abortErr.code).toBe("ABORTED");
  });

  it("cancels in-flight Retry-After sleeps immediately on client.close() and deduplicates concurrent timeout health checks", async () => {
    const port = await getEphemeralPort();
    let healthChecks = 0;
    const srv = createClosableServer((req, res) => {
      req.resume();
      req.on("end", () => {
        if (req.url === "/health") {
          healthChecks++;
          setTimeout(() => {
            if (!res.destroyed) {
              res.writeHead(200, { "Content-Type": "application/json" });
              res.end('{"status":"healthy"}');
            }
          }, 40);
          return;
        }
        if (req.url?.includes("/retry60/")) {
          res.writeHead(503, { "Content-Type": "application/json", "Retry-After": "60" });
          res.end('{"status":"error","error":"congested"}');
          return;
        }
        // Slow endpoint that triggers concurrent attempt timeouts
        setTimeout(() => {
          if (!res.destroyed) {
            res.writeHead(200, { "Content-Type": "application/json" });
            res.end('{"status":"success","documents":[],"count":0}');
          }
        }, 500);
      });
    });
    await srv.listen(port);
    cleanup.push(() => srv.close());

    // 1. Concurrent timeouts deduplicate into 1 single-flight /health check
    const c1 = new TimestarClient({
      host: "127.0.0.1",
      port,
      requestTimeoutMs: 80,
      retry: { maxWaitMs: 5_000, healthProbeTimeoutMs: 500 },
    });
    cleanup.push(() => c1.close());
    const timeoutErrs = await Promise.all(
      Array.from({ length: 8 }, () => c1.docdb.query("p1", "slow", {}).catch((e) => e)),
    );
    for (const e of timeoutErrs) {
      expect(e).toBeInstanceOf(TimestarError);
      expect(e.code).toBe("TIMEOUT");
    }
    expect(healthChecks).toBeLessThanOrEqual(2); // Single-flight probe, not 8x probes

    // 2. client.close() immediately rejects a request sleeping on Retry-After: 60
    const c2 = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: { maxWaitMs: 120_000 },
    });
    const sleepPromise = c2.docdb.query("p1", "retry60", {}).catch((e) => e);
    await new Promise((r) => setTimeout(r, 60));
    const t0 = Date.now();
    c2.close();
    const closeErr = await sleepPromise;
    expect(Date.now() - t0).toBeLessThan(300);
    expect(closeErr).toBeInstanceOf(TimestarError);
    expect(closeErr.code).toBe("CLIENT_CLOSED");
  });
});
