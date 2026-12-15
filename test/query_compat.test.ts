// bucketAlignment / booleansAsNumeric — the rollup.js compat options.
//
// This client DEFAULTS to bucketAlignment="start" (it replaces a rollup.js
// reader); the server's canonical default is "epoch". These tests pin the
// wire payload the client actually sends (local mock HTTP server, body decoded
// with the real codec) so the default cannot silently regress in either direction.

import { describe, it, expect, beforeAll, afterEach } from "vitest";
import * as http from "http";
import { AddressInfo } from "net";
import { TimestarClient } from "../src/client";
import { codecs, init as protoInit } from "../src/proto";

let server: http.Server;
let port: number;
let lastBody: Buffer | null = null;
let emptyResponseBody: Buffer;

beforeAll(async () => {
  await protoInit();
  emptyResponseBody = Buffer.from(
    codecs.QueryResponse.encodeSync({
      status: "success",
      series: [],
      statistics: {
        seriesCount: 0,
        pointCount: 0,
        failedSeriesCount: 0,
        executionTimeMs: 0,
        shardsQueried: [],
        truncated: false,
        truncationReason: "",
      },
      errorCode: "",
      errorMessage: "",
    }),
  );

  server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      lastBody = Buffer.concat(chunks);
      res.writeHead(200, { "Content-Type": "application/x-protobuf" });
      res.end(emptyResponseBody);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  port = (server.address() as AddressInfo).port;

  return async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
});

afterEach(() => {
  lastBody = null;
});

async function captureQueryPayload(
  clientOpts: ConstructorParameters<typeof TimestarClient>[0],
  queryOpts: Parameters<TimestarClient["query"]>[1],
): Promise<any> {
  lastBody = null;
  const client = new TimestarClient({ host: "127.0.0.1", port, ...clientOpts });
  try {
    await client.query("avg:m(v){}", queryOpts);
  } finally {
    client.close();
  }
  expect(lastBody).not.toBeNull();
  return codecs.QueryRequest.decode(lastBody!);
}

describe("query compat options (wire payload)", () => {
  it("defaults to start-aligned buckets and non-numeric booleans", async () => {
    const req = await captureQueryPayload({}, { startTime: 1, endTime: 2, aggregationInterval: "10s" });
    expect(req.bucketAlignment).toBe("start");
    expect(req.booleansAsNumeric ?? false).toBe(false);
  });

  it("per-query epoch opt-out restores the server's canonical grid", async () => {
    const req = await captureQueryPayload(
      {},
      { startTime: 1, endTime: 2, aggregationInterval: "10s", bucketAlignment: "epoch" },
    );
    expect(req.bucketAlignment).toBe("epoch");
  });

  it("client-level defaults apply and per-query options override them", async () => {
    const epochDefault = await captureQueryPayload(
      { bucketAlignment: "epoch", booleansAsNumeric: true },
      { startTime: 1, endTime: 2, aggregationInterval: "10s" },
    );
    expect(epochDefault.bucketAlignment).toBe("epoch");
    expect(epochDefault.booleansAsNumeric).toBe(true);

    const overridden = await captureQueryPayload(
      { bucketAlignment: "epoch" },
      { startTime: 1, endTime: 2, aggregationInterval: "10s", bucketAlignment: "start", booleansAsNumeric: true },
    );
    expect(overridden.bucketAlignment).toBe("start");
    expect(overridden.booleansAsNumeric).toBe(true);
  });
});
