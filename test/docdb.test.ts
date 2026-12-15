import { describe, it, expect, afterEach } from "vitest";
import * as http from "http";
import type * as net from "net";
import { AddressInfo } from "net";
import {
  TimestarClient,
  TimestarError,
  isIdempotentDocUpdate,
} from "../src/index";
import type { DocChangeStreamEvent } from "../src/index";

function getEphemeralPort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = http.createServer();
    s.listen(0, "127.0.0.1", () => {
      const port = (s.address() as AddressInfo).port;
      s.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

function createServer(handler: http.RequestListener) {
  const sockets = new Set<net.Socket>();
  const server = http.createServer(handler);
  server.on("connection", (s) => {
    sockets.add(s);
    s.on("close", () => sockets.delete(s));
  });
  return {
    listen(port: number) {
      return new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, "127.0.0.1", () => {
          server.removeListener("error", reject);
          resolve();
        });
      });
    },
    close() {
      for (const s of sockets) s.destroy();
      sockets.clear();
      return new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

describe("isIdempotentDocUpdate", () => {
  it("classifies idempotent and non-idempotent operators accurately", () => {
    expect(isIdempotentDocUpdate({ $set: { a: 1 }, $unset: { b: "" } })).toBe(true);
    expect(isIdempotentDocUpdate({ $min: { v: 1 }, $max: { v: 10 }, $addToSet: { tags: "a" } })).toBe(true);
    expect(isIdempotentDocUpdate({ $pull: { tags: "a" }, $pullAll: { tags: ["b"] } })).toBe(true);
    expect(isIdempotentDocUpdate({ status: "active" })).toBe(true);

    expect(isIdempotentDocUpdate({ $inc: { n: 1 } })).toBe(false);
    expect(isIdempotentDocUpdate({ $set: { a: 1 }, $inc: { n: 1 } })).toBe(false);
    expect(isIdempotentDocUpdate({ $mul: { n: 2 } })).toBe(false);
    expect(isIdempotentDocUpdate({ $push: { items: 1 } })).toBe(false);
    expect(isIdempotentDocUpdate({ $pop: { items: 1 } })).toBe(false);
    expect(isIdempotentDocUpdate({ $rename: { a: "b" } })).toBe(false);
    expect(isIdempotentDocUpdate({ $currentDate: { updatedAt: true } })).toBe(false);
    expect(isIdempotentDocUpdate({ $unknownOp: { a: 1 } } as any)).toBe(false);
  });
});

describe("DocDbClient CRUD, pagination, errors, and multiplexing", () => {
  const cleanup: Array<() => Promise<void> | void> = [];

  afterEach(async () => {
    while (cleanup.length > 0) {
      await cleanup.pop()!();
    }
  });

  it("handles insert, insertMany (atomic + chunked), query, queryPages, update, delete, indexes, and URL encoding", async () => {
    const port = await getEphemeralPort();
    const received: Array<{ method: string; url: string; body: any }> = [];

    const srv = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        const raw = Buffer.concat(chunks).toString("utf-8");
        const body = raw ? JSON.parse(raw) : null;
        received.push({ method: req.method!, url: req.url!, body });

        if (req.url?.endsWith("/insert")) {
          const docs = body.documents ?? [body.document];
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ status: "success", documents: docs, count: docs.length, written: docs.length }));
          return;
        }
        if (req.url?.endsWith("/query")) {
          if (body.query?.failMidStream) {
            // Simulate TimeStar streamed query error trailer on HTTP 200
            res.writeHead(200, { "Content-Type": "application/json" });
            res.end('{"status":"success","documents":[{"id":"a"}],"status":"error","error":"storage read failed"}');
            return;
          }
          if (body.limit === 2) {
            const page = !body.after
              ? { status: "success", documents: [{ id: "a" }, { id: "b" }], count: 2, next: "b" }
              : { status: "success", documents: [{ id: "c" }], count: 1 };
            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify(page));
            return;
          }
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify({
              status: "success",
              documents: [{ id: "a", v: 1 }],
              count: 1,
              ...(body.explain ? { explain: { route: "id", examined: 1, examinedBytes: 24, returned: 1 } } : {}),
            }),
          );
          return;
        }
        if (req.url?.endsWith("/update") || req.url?.endsWith("/delete")) {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ status: "success", documents: [{ id: "a", v: 2 }], count: 1, written: 1 }));
          return;
        }
        if (req.url?.endsWith("/indexes")) {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify({
              status: "success",
              mode: "auto",
              tracked: true,
              approxDocuments: 10,
              approxBytes: 1024,
              indexes: [],
              usage: [],
            }),
          );
          return;
        }
        res.writeHead(404);
        res.end();
      });
    });
    await srv.listen(port);

    const client = new TimestarClient({ host: "127.0.0.1", port, retry: { maxWaitMs: 2_000 } });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // Percent-encoded namespace & collection
    const col = client.docdb.collection("proj/1", "valve states");
    const doc = { name: "v1" };
    const ins = await col.insert(doc);
    expect(ins.count).toBe(1);
    expect(typeof ins.documents[0].id).toBe("string");
    expect((doc as any).id).toBeUndefined(); // Non-mutating by default
    expect(received[0].url).toBe("/docdb/proj%2F1/valve%20states/insert");

    // Empty insertMany short-circuits without network call
    const beforeCalls = received.length;
    const emptyRes = await col.insertMany([]);
    expect(emptyRes).toEqual({ status: "success", documents: [], count: 0, written: 0 });
    expect(received.length).toBe(beforeCalls);

    // Chunked insertMany via maxBatchBytes
    const bulkRes = await col.insertMany(
      [
        { id: "1", data: "x".repeat(40) },
        { id: "2", data: "y".repeat(40) },
        { id: "3", data: "z".repeat(40) },
      ],
      { maxBatchBytes: 100 },
    );
    expect(bulkRes.count).toBe(3);
    expect(bulkRes.written).toBe(3);
    expect(received.length - beforeCalls).toBe(3);

    // Query with explain
    const q = await col.query({ id: "a" }, { explain: true });
    expect(q.explain?.route).toBe("id");

    // Paginated queryPages
    const pages = [];
    for await (const p of col.queryPages({}, { limit: 2 })) {
      pages.push(p);
    }
    expect(pages).toHaveLength(2);
    expect(pages.flatMap((p) => p.documents.map((d) => d.id))).toEqual(["a", "b", "c"]);

    // Mid-stream HTTP 200 error trailer MUST throw TimestarError (disable retry to test immediate surface)
    const streamErr = await col.query({ failMidStream: true }, { retry: false }).catch((e) => e);
    expect(streamErr).toBeInstanceOf(TimestarError);
    expect(streamErr.message).toContain("storage read failed");
    expect(streamErr.retryable).toBe(true);

    // Update, delete, indexes
    expect((await col.update({ id: "a" }, { $set: { v: 2 } })).written).toBe(1);
    expect((await col.delete({ id: "a" })).count).toBe(1);
    expect((await col.indexes()).mode).toBe("auto");
  });

  it("multiplexes multiple watch() subscribers over 1 SSE connection and recovers with resync across server reboot", async () => {
    const port = await getEphemeralPort();
    let sseConnectCount = 0;
    const activeSseResponses = new Set<http.ServerResponse>();

    const makeServer = () =>
      createServer((req, res) => {
        if (req.url === "/health") {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"status":"healthy"}');
          return;
        }
        if (req.url === "/docdb/p1/valves/subscribe") {
          sseConnectCount++;
          res.writeHead(200, {
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            Connection: "keep-alive",
          });
          res.write("retry: 5000\n\n");
          res.write('event: resync\ndata: {"resync":true}\n\n');
          activeSseResponses.add(res);
          req.on("close", () => activeSseResponses.delete(res));
          return;
        }
        res.writeHead(404);
        res.end();
      });

    let srv = makeServer();
    await srv.listen(port);

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: { maxWaitMs: 5_000, initialBackoffMs: 40, maxBackoffMs: 100 },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // Open 3 watchers on the same (p1, valves): unpinned, pinned to v1, and filtered by accepts
    const wAll = await client.docdb.watch("p1", "valves");
    const wPinned = await client.docdb.watch("p1", "valves", { pinnedId: "v1" });
    const wOpenOnly = await client.docdb.watch("p1", "valves", {
      accepts: (ev) => (ev.document as any)?.open === true,
    });

    // Only ONE upstream SSE connection should exist!
    expect(sseConnectCount).toBe(1);
    expect(client.docdb.hub.activeChannelCount()).toBe(1);
    expect(client.docdb.hub.subscriberCount("p1", "valves")).toBe(3);

    // Every watcher's first event is resync
    expect((await wAll.next()).value).toEqual({ type: "resync" });
    expect((await wPinned.next()).value).toEqual({ type: "resync" });
    expect((await wOpenOnly.next()).value).toEqual({ type: "resync" });

    // Broadcast a change for v1 (open: true) and v2 (open: false)
    const emit = (ev: object) => {
      for (const r of activeSseResponses) {
        r.write(`event: change\ndata: ${JSON.stringify(ev)}\n\n`);
      }
    };
    emit({
      seq: 1,
      changedAt: 1000,
      operation: "INSERT",
      id: "v1",
      previousKnown: true,
      documentTruncated: false,
      previousTruncated: false,
      document: { id: "v1", open: true },
      previous: null,
    });
    emit({
      seq: 2,
      changedAt: 1001,
      operation: "INSERT",
      id: "v2",
      previousKnown: true,
      documentTruncated: false,
      previousTruncated: false,
      document: { id: "v2", open: false },
      previous: null,
    });

    const all1 = (await wAll.next()).value as DocChangeStreamEvent;
    const all2 = (await wAll.next()).value as DocChangeStreamEvent;
    expect(all1.type === "change" && all1.event.id).toBe("v1");
    expect(all2.type === "change" && all2.event.id).toBe("v2");

    const pin1 = (await wPinned.next()).value as DocChangeStreamEvent;
    expect(pin1.type === "change" && pin1.event.id).toBe("v1");

    const open1 = (await wOpenOnly.next()).value as DocChangeStreamEvent;
    expect(open1.type === "change" && open1.event.id).toBe("v1");

    // Simulate a server reboot: tear down server completely, wait, then restart on same port
    await srv.close();
    await new Promise((r) => setTimeout(r, 150));
    srv = makeServer();
    await srv.listen(port);

    // Every active watcher MUST receive a resync upon reconnect
    expect((await wAll.next()).value).toEqual({ type: "resync" });
    expect((await wPinned.next()).value).toEqual({ type: "resync" });
    expect((await wOpenOnly.next()).value).toEqual({ type: "resync" });
    expect(sseConnectCount).toBe(2);

    // Live events resume after reboot
    emit({
      seq: 1,
      changedAt: 2000,
      operation: "UPDATE",
      id: "v1",
      previousKnown: true,
      documentTruncated: false,
      previousTruncated: false,
      document: { id: "v1", open: true, afterReboot: true },
      previous: { id: "v1", open: true },
    });
    const postReboot = (await wPinned.next()).value as DocChangeStreamEvent;
    expect(postReboot.type === "change" && (postReboot.event.document as any).afterReboot).toBe(true);

    // Tearing down all watchers closes the upstream SSE channel cleanly
    await wAll.return?.();
    await wPinned.return?.();
    await wOpenOnly.return?.();
    expect(client.docdb.hub.activeChannelCount()).toBe(0);
    expect(client.docdb.hub.subscriberCount("p1", "valves")).toBe(0);
  });

  it("collapses slow watcher queue overflow into a single resync", async () => {
    const port = await getEphemeralPort();
    let sseRes: http.ServerResponse | null = null;
    const srv = createServer((req, res) => {
      if (req.url === "/docdb/p1/overflow/subscribe") {
        res.writeHead(200, { "Content-Type": "text/event-stream" });
        res.write("retry: 5000\n\n");
        res.write('event: resync\ndata: {"resync":true}\n\n');
        sseRes = res;
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await srv.listen(port);

    const client = new TimestarClient({ host: "127.0.0.1", port });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    const watcher = await client.docdb.watch("p1", "overflow", { maxQueuedEvents: 3 });
    // Drain initial resync
    expect((await watcher.next()).value).toEqual({ type: "resync" });

    // Push 5 events without reading -> exceeds maxQueuedEvents (3) -> collapses to resync
    for (let i = 0; i < 5; i++) {
      sseRes!.write(
        `event: change\ndata: ${JSON.stringify({
          seq: i + 1,
          changedAt: 1000 + i,
          operation: "INSERT",
          id: `d${i}`,
          previousKnown: true,
          documentTruncated: false,
          previousTruncated: false,
          document: { id: `d${i}` },
          previous: null,
        })}\n\n`,
      );
    }
    await new Promise((r) => setTimeout(r, 50));
    expect((await watcher.next()).value).toEqual({ type: "resync" });
    await watcher.return?.();
  });

  it("preserves split multi-byte UTF-8 across SSE chunks, forwards server overflow resync, and unblocks for-await on hub.close()", async () => {
    const port = await getEphemeralPort();
    let sseRes: http.ServerResponse | null = null;
    const srv = createServer((req, res) => {
      if (req.url === "/docdb/p1/utf8/subscribe") {
        res.writeHead(200, { "Content-Type": "text/event-stream" });
        res.write("retry: 5000\n\n");
        res.write('event: resync\ndata: {"resync":true}\n\n');
        sseRes = res;
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await srv.listen(port);

    const client = new TimestarClient({ host: "127.0.0.1", port });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    const watcher = await client.docdb.watch("p1", "utf8");
    expect((await watcher.next()).value).toEqual({ type: "resync" });

    // Server sends a genuine overflow `event: resync` before any change -> MUST be delivered!
    sseRes!.write('event: resync\ndata: {"resync":true}\n\n');
    expect((await watcher.next()).value).toEqual({ type: "resync" });

    // Split a 4-byte emoji ("🚀") right across two TCP write chunks
    const payload = Buffer.from(
      `event: change\ndata: ${JSON.stringify({
        seq: 1,
        changedAt: 1000,
        operation: "INSERT",
        id: "u1",
        previousKnown: true,
        documentTruncated: false,
        previousTruncated: false,
        document: { id: "u1", label: "valve-🚀-日本語" },
        previous: null,
      })}\n\n`,
      "utf-8",
    );
    const rocketIdx = payload.indexOf(Buffer.from("🚀", "utf-8"));
    expect(rocketIdx).toBeGreaterThan(0);
    // Split right in the middle of the 4-byte UTF-8 sequence (after byte 2 of 4)
    sseRes!.write(payload.subarray(0, rocketIdx + 2));
    await new Promise((r) => setTimeout(r, 10));
    sseRes!.write(payload.subarray(rocketIdx + 2));

    const ev = (await watcher.next()).value as DocChangeStreamEvent;
    expect(ev.type).toBe("change");
    if (ev.type === "change") {
      expect((ev.event.document as any).label).toBe("valve-🚀-日本語");
    }

    // Calling client.close() while watcher.next() is pending MUST resolve done:true cleanly
    const pendingNext = watcher.next();
    client.close();
    const doneResult = await pendingNext;
    expect(doneResult.done).toBe(true);
  });

  it("cleans up channel and fails active watchers on permanent 4xx during SSE reconnect, and retries transient mid-stream query errors", async () => {
    const port = await getEphemeralPort();
    let sseAttempts = 0;
    let queryAttempts = 0;

    const srv = createServer((req, res) => {
      req.resume();
      req.on("end", () => {
        if (req.url === "/health") {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"status":"healthy"}');
          return;
        }
        if (req.url === "/docdb/p1/perm4xx/subscribe") {
          sseAttempts++;
          if (sseAttempts === 1) {
            res.writeHead(200, { "Content-Type": "text/event-stream" });
            res.write("retry: 5000\n\n");
            res.write('event: resync\ndata: {"resync":true}\n\n');
            // Drop cleanly shortly after connect to force reconnect
            setTimeout(() => res.end(), 30);
            return;
          }
          // Permanent 403 on reconnect
          res.writeHead(403, { "Content-Type": "application/json" });
          res.end('{"status":"error","error":"token revoked"}');
          return;
        }
        if (req.url === "/docdb/p1/retryq/query") {
          queryAttempts++;
          res.writeHead(200, { "Content-Type": "application/json" });
          if (queryAttempts === 1) {
            res.end('{"status":"success","documents":[],"status":"error","error":"shutting down"}');
            return;
          }
          res.end('{"status":"success","documents":[{"id":"ok"}],"count":1}');
          return;
        }
        res.writeHead(404);
        res.end();
      });
    });
    await srv.listen(port);

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: { maxWaitMs: 3_000, initialBackoffMs: 30, maxBackoffMs: 80 },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // 1. Mid-stream HTTP 200 error trailer retries automatically and succeeds
    const qRes = await client.docdb.query("p1", "retryq", {});
    expect(qRes.count).toBe(1);
    expect(queryAttempts).toBe(2);

    // 2. Permanent 403 on SSE reconnect removes zombie channel and rejects active watcher
    const watcher = await client.docdb.watch("p1", "perm4xx");
    expect((await watcher.next()).value).toEqual({ type: "resync" });
    const watchErr = await watcher.next().catch((e) => e);
    expect(watchErr).toBeInstanceOf(TimestarError);
    expect(watchErr.statusCode).toBe(403);
    expect(watchErr.message).toContain("token revoked");
    expect(client.docdb.hub.activeChannelCount()).toBe(0);
  });

  it("survives HTTP 200 drop before resync without deadlocking, isolates throwing accepts, handles concurrent next(), and refunds onBytes on mid-stream retry", async () => {
    const port = await getEphemeralPort();
    let sseAttempts = 0;
    let sseRes: http.ServerResponse | null = null;
    let queryAttempts = 0;

    const srv = createServer((req, res) => {
      req.resume();
      req.on("end", () => {
        if (req.url === "/health") {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"status":"healthy"}');
          return;
        }
        if (req.url === "/docdb/p1/flaky/subscribe") {
          sseAttempts++;
          res.writeHead(200, { "Content-Type": "text/event-stream" });
          if (sseAttempts === 1) {
            // Drop immediately BEFORE sending event: resync (tests resetReady deadlock fix)
            res.write("retry: 5000\n\n");
            res.end();
            return;
          }
          res.write("retry: 5000\n\n");
          res.write('event: resync\ndata: {"resync":true}\n\n');
          sseRes = res;
          return;
        }
        if (req.url === "/docdb/p1/miderr/query") {
          queryAttempts++;
          res.writeHead(200, { "Content-Type": "application/json" });
          if (queryAttempts === 1) {
            // Mid-stream error WITH error_code must still retry and refund onBytes
            res.end('{"status":"success","documents":[{"id":"x"}],"status":"error","error":"shutdown","error_code":"SHUTTING_DOWN"}');
            return;
          }
          res.end('{"status":"success","documents":[{"id":"ok"}],"count":1}');
          return;
        }
        res.writeHead(404);
        res.end();
      });
    });
    await srv.listen(port);

    const client = new TimestarClient({
      host: "127.0.0.1",
      port,
      retry: { maxWaitMs: 4_000, initialBackoffMs: 30, maxBackoffMs: 80 },
    });
    cleanup.push(() => client.close());
    cleanup.push(() => srv.close());

    // 1. Mid-stream error with error_code retries AND refunds onBytes so final total === attempt 2 bytes
    const expectedOkBytes = Buffer.byteLength('{"status":"success","documents":[{"id":"ok"}],"count":1}', "utf-8");
    let netBytes = 0;
    const qRes = await client.docdb.query("p1", "miderr", {}, { onBytes: (n) => { netBytes += n; } });
    expect(qRes.count).toBe(1);
    expect(queryAttempts).toBe(2);
    expect(netBytes).toBe(expectedOkBytes);

    // 2. watch() survives HTTP 200 EOF before resync without deadlocking
    const wGood = await client.docdb.watch("p1", "flaky");
    expect(sseAttempts).toBe(2);
    expect((await wGood.next()).value).toEqual({ type: "resync" });

    // 3. Throwing inside one watcher's accepts fails ONLY that watcher, not wGood
    const wBad = await client.docdb.watch("p1", "flaky", {
      accepts: () => {
        throw new Error("bad predicate");
      },
    });
    expect((await wBad.next()).value).toEqual({ type: "resync" });

    // 4. Concurrent next() calls on wGood receive consecutive events (not duplicates)
    const p1 = wGood.next();
    const p2 = wGood.next();
    const pBad = wBad.next().catch((e) => e);

    sseRes!.write(
      `event: change\ndata: ${JSON.stringify({
        seq: 1, changedAt: 1000, operation: "INSERT", id: "e1",
        previousKnown: true, documentTruncated: false, previousTruncated: false,
        document: { id: "e1" }, previous: null,
      })}\n\n`,
    );
    sseRes!.write(
      `event: change\ndata: ${JSON.stringify({
        seq: 2, changedAt: 1001, operation: "INSERT", id: "e2",
        previousKnown: true, documentTruncated: false, previousTruncated: false,
        document: { id: "e2" }, previous: null,
      })}\n\n`,
    );

    const [r1, r2, badErr] = await Promise.all([p1, p2, pBad]);
    expect(badErr).toBeInstanceOf(Error);
    expect(badErr.message).toBe("bad predicate");
    expect(r1.value?.type === "change" && r1.value.event.id).toBe("e1");
    expect(r2.value?.type === "change" && r2.value.event.id).toBe("e2");
    expect(client.docdb.hub.activeChannelCount()).toBe(1);

    await wGood.return?.();
    expect(client.docdb.hub.activeChannelCount()).toBe(0);
  });
});
