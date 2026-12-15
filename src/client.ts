import { StringDecoder } from "string_decoder";
import {
  codecs,
  init as protoInit,
  isInitialized as isProtoInitialized,
  ProtoAnomalyResponse,
  ProtoDerivedQueryResponse,
  ProtoDownsamplePolicy,
  ProtoFieldData,
  ProtoForecastResponse,
  ProtoQueryResponse,
  ProtoWriteField,
  ProtoWritePoint,
} from "./proto";
import {
  compressTimestamps,
  countFforValues,
  decompressTimestamps,
  decompressTimestampsBigInt,
  compressDoubles,
  decompressDoubles,
  compressIntegers,
  decompressIntegers,
  decompressIntegersBigInt,
  compressBooleans,
  decompressBooleans,
  compressStrings,
  decompressStrings,
} from "./compression";
import { TimestarError } from "./errors";
import { HttpResponse, HttpTransport, TransportError } from "./transport";
import { parseRetryAfterMs, RecoveryCoordinator, RecoveryState, resolveRetryConfig } from "./recovery";
import { DocDbClient } from "./docdb";
import type {
  TimestarClientOptions,
  RequestOptions,
  WritePoint,
  WriteField,
  WriteResponse,
  QueryOptions,
  QueryRawOptions,
  QueryRawResponse,
  QueryResponse,
  SeriesResult,
  FieldData,
  DeleteRequestItem,
  DeleteResponse,
  MeasurementsOptions,
  MeasurementsResponse,
  TagsOptions,
  TagsResponse,
  FieldsResponse,
  CardinalityResponse,
  DownsamplePolicy,
  RetentionGetResponse,
  SubscribeRequest,
  StreamingBatch,
  StreamingDataPoint,
  SubscriptionsResponse,
  DerivedQueryOptions,
  DerivedQueryResponse,
  DerivedSeries,
  AnomalyResponse,
  AnomalySeriesPiece,
  ForecastResponse,
  ForecastSeriesPiece,
  HealthResponse,
} from "./types";

export { TimestarError } from "./errors";

const PROTO_POST_HEADERS: Record<string, string> = {
  "Content-Type": "application/protobuf",
  Accept: "application/protobuf",
};

const PROTO_GET_HEADERS: Record<string, string> = {
  Accept: "application/protobuf",
};

export class TimestarClient {
  private readonly baseUrl: string;
  private readonly requestTimeoutMs: number;
  private readonly precise: boolean;
  private readonly bucketAlignment: "epoch" | "start";
  private readonly booleansAsNumeric: boolean;
  private readonly transport: HttpTransport;
  private readonly coordinator: RecoveryCoordinator;
  private initPromise: Promise<void> | null = null;

  /** DocumentDB interface (`/docdb/{ns}/{collection}/...`), sharing this client's transport and reboot recovery. */
  public readonly docdb: DocDbClient;

  constructor(options: TimestarClientOptions = {}) {
    const protocol: "http:" | "https:" = options.protocol === "https" ? "https:" : "http:";
    const host = options.host ?? "localhost";
    const port = options.port ?? 8086;
    this.baseUrl = `${protocol}//${host}:${port}`;
    this.requestTimeoutMs = options.requestTimeoutMs ?? 30_000;
    this.precise = options.precise ?? false;
    this.bucketAlignment = options.bucketAlignment ?? "start";
    this.booleansAsNumeric = options.booleansAsNumeric ?? false;

    this.transport = new HttpTransport({
      protocol,
      host,
      port,
      authToken: options.authToken,
      maxSockets: options.maxSockets,
      keepAliveMs: options.keepAliveMs,
    });
    const retryConfig = resolveRetryConfig(options.retry, options.maxRetryDelayMs);
    this.coordinator = new RecoveryCoordinator(this.transport, this.requestTimeoutMs, retryConfig);
    this.docdb = new DocDbClient(this.transport, this.coordinator);
  }

  /** Current recovery state ("healthy" or "recovering"). */
  get recoveryState(): RecoveryState {
    return this.coordinator.getState();
  }

  /** Number of requests currently waiting for server recovery or paced release. */
  get queuedRequestCount(): number {
    return this.coordinator.getQueuedCount();
  }

  /** Close all pooled sockets, abort any recovery probe, and tear down DocumentDB change-feed streams. */
  close(): void {
    this.docdb.close();
    this.coordinator.close();
    this.transport.close();
  }

  // Race-safe lazy init; returns undefined synchronously once loaded.
  private ensureInit(): Promise<void> | undefined {
    if (isProtoInitialized()) return undefined;
    if (this.initPromise === null) {
      this.initPromise = protoInit().catch((err) => {
        this.initPromise = null;
        throw err;
      });
    }
    return this.initPromise;
  }

  private async throwServerError(
    res: HttpResponse,
    resCodecKey?: keyof typeof codecs,
  ): Promise<never> {
    const contentType = (res.headers["content-type"] ?? "").toLowerCase();
    const bodyText = res.body.toString("utf-8");
    const retryable = res.status === 502 || res.status === 503 || res.status === 504;

    // JSON error body (flat >= 1.0.7, nested/bare-message for older servers)
    if (contentType.includes("json") || bodyText.trimStart().startsWith("{")) {
      try {
        const j = JSON.parse(bodyText);
        let message: string | undefined;
        let code: string | undefined = typeof j.error_code === "string" ? j.error_code : undefined;
        if (typeof j.error === "string") {
          message = j.error;
        } else if (j.error && typeof j.error === "object") {
          message = typeof j.error.message === "string" ? j.error.message : undefined;
          if (!code && typeof j.error.code === "string") code = j.error.code;
        }
        if (!message && typeof j.message === "string") message = j.message;
        throw new TimestarError(message ?? bodyText, res.status, code, { retryable });
      } catch (e) {
        if (e instanceof TimestarError) throw e;
        throw new TimestarError(bodyText, res.status, undefined, { retryable });
      }
    }

    // Protobuf error body — decode with the endpoint's response message first
    try {
      const p = this.ensureInit();
      if (p) await p;
      if (resCodecKey === "WriteResponse") {
        const wr = codecs.WriteResponse.decodeSync(res.body);
        throw new TimestarError(wr.errors?.join("; ") || wr.status || bodyText, res.status, undefined, { retryable });
      }
      if (resCodecKey === "QueryResponse") {
        const qr = codecs.QueryResponse.decodeSync(res.body);
        throw new TimestarError(qr.errorMessage || qr.status || bodyText, res.status, qr.errorCode || undefined, {
          retryable,
        });
      }
      if (resCodecKey === "DerivedQueryResponse") {
        const dr = codecs.DerivedQueryResponse.decodeSync(res.body);
        throw new TimestarError(dr.errorMessage || dr.status || bodyText, res.status, dr.errorCode || undefined, {
          retryable,
        });
      }
      const errRes = codecs.StatusResponse.decodeSync(res.body);
      throw new TimestarError(
        errRes.message || errRes.status || bodyText,
        res.status,
        errRes.code || undefined,
        { retryable },
      );
    } catch (e) {
      if (e instanceof TimestarError) throw e;
      throw new TimestarError(bodyText, res.status, undefined, { retryable });
    }
  }

  private async protoPost<TReq, TRes>(
    path: string,
    reqCodecKey: keyof typeof codecs,
    resCodecKey: keyof typeof codecs,
    payload: TReq,
    options?: RequestOptions,
  ): Promise<TRes> {
    const p = this.ensureInit();
    if (p) await p;

    const reqCodec = codecs[reqCodecKey] as { encodeSync(m: TReq): Uint8Array };
    const resCodec = codecs[resCodecKey] as { decodeSync(b: Uint8Array): TRes };
    const encoded = reqCodec.encodeSync(payload);
    const res = await this.coordinator.execute({
      method: "POST",
      path,
      body: encoded,
      headers: PROTO_POST_HEADERS,
      idempotent: true,
      timeoutMs: options?.timeoutMs,
      maxWaitMs: options?.maxWaitMs,
      retry: options?.retry,
      signal: options?.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res, resCodecKey);
    }
    return resCodec.decodeSync(res.body);
  }

  private async protoGet<TRes>(
    path: string,
    resCodecKey: keyof typeof codecs,
    params?: Record<string, string | number | undefined>,
    options?: RequestOptions,
  ): Promise<TRes> {
    const p = this.ensureInit();
    if (p) await p;

    const url = new URL(path, this.baseUrl);
    if (params) {
      for (const [k, v] of Object.entries(params)) {
        if (v !== undefined) url.searchParams.set(k, String(v));
      }
    }

    const resCodec = codecs[resCodecKey] as { decodeSync(b: Uint8Array): TRes };
    const res = await this.coordinator.execute({
      method: "GET",
      path: url.pathname + url.search,
      headers: PROTO_GET_HEADERS,
      idempotent: true,
      timeoutMs: options?.timeoutMs,
      maxWaitMs: options?.maxWaitMs,
      retry: options?.retry,
      signal: options?.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res);
    }
    return resCodec.decodeSync(res.body);
  }

  // ---------------------------------------------------------------------------
  // Health
  // ---------------------------------------------------------------------------

  async health(options?: RequestOptions): Promise<HealthResponse> {
    return this.protoGet<HealthResponse>("/health", "HealthResponse", undefined, options);
  }

  /** Lightweight single-attempt health check (returns true/false immediately without waiting for recovery). */
  async isHealthy(options?: { timeoutMs?: number; signal?: AbortSignal }): Promise<boolean> {
    try {
      const defaultTimeout = this.requestTimeoutMs > 0 ? Math.min(this.requestTimeoutMs, 5_000) : 5_000;
      const timeoutMs = options?.timeoutMs ?? defaultTimeout;
      const res = await this.transport.sendOnce({
        method: "GET",
        path: "/health",
        timeoutMs,
        connectTimeoutMs: timeoutMs,
        signal: options?.signal,
        usePool: false,
      });
      return res.status === 200;
    } catch {
      return false;
    }
  }

  // ---------------------------------------------------------------------------
  // Write
  // ---------------------------------------------------------------------------

  async write(points: WritePoint | WritePoint[], options?: RequestOptions): Promise<WriteResponse> {
    const arr = Array.isArray(points) ? points : [points];
    const protoPoints = arr.flatMap(chunkWritePoint).map(normalizeWritePoint);

    const p = this.ensureInit();
    if (p) await p;
    const encoded = codecs.WriteRequest.encodeSync({ writes: protoPoints });

    const res = await this.coordinator.execute({
      method: "POST",
      path: "/write",
      body: encoded,
      headers: PROTO_POST_HEADERS,
      idempotent: true,
      timeoutMs: options?.timeoutMs,
      maxWaitMs: options?.maxWaitMs,
      retry: options?.retry,
      signal: options?.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res, "WriteResponse");
    }
    return codecs.WriteResponse.decodeSync(res.body);
  }

  // ---------------------------------------------------------------------------
  // Query
  // ---------------------------------------------------------------------------

  private buildQueryPayload(query: string, options: QueryOptions): Record<string, unknown> {
    const payload: Record<string, unknown> = { query };
    if (options.startTime !== undefined) payload.startTime = timeToWire(options.startTime);
    if (options.endTime !== undefined) payload.endTime = timeToWire(options.endTime);
    if (options.aggregationInterval !== undefined) payload.aggregationInterval = options.aggregationInterval;
    payload.bucketAlignment = options.bucketAlignment ?? this.bucketAlignment;
    if (options.booleansAsNumeric ?? this.booleansAsNumeric) payload.booleansAsNumeric = true;
    return payload;
  }

  /**
   * Execute `/query` and return the raw protobuf bytes plus the decoded
   * envelope (timestamps and values still compressed). Designed for passthrough
   * paths such as iot-core's `encoded_query.js` with full reboot resilience and
   * optional byte-budget callbacks.
   */
  async queryRaw(query: string, options: QueryRawOptions = {}): Promise<QueryRawResponse> {
    const p = this.ensureInit();
    if (p) await p;

    const encoded = codecs.QueryRequest.encodeSync(this.buildQueryPayload(query, options) as any);
    const res = await this.coordinator.execute({
      method: "POST",
      path: "/query",
      body: encoded,
      headers: PROTO_POST_HEADERS,
      idempotent: true,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
      onBytes: options.onBytes,
    });
    if (res.status >= 400) {
      await this.throwServerError(res, "QueryResponse");
    }
    const response = codecs.QueryResponse.decodeSync(res.body);
    return { body: res.body, response };
  }

  async query(query: string, options: QueryOptions = {}): Promise<QueryResponse> {
    const precise = options.precise ?? this.precise;
    const p = this.ensureInit();
    if (p) await p;

    const encoded = codecs.QueryRequest.encodeSync(this.buildQueryPayload(query, options) as any);
    const res = await this.coordinator.execute({
      method: "POST",
      path: "/query",
      body: encoded,
      headers: PROTO_POST_HEADERS,
      idempotent: true,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res, "QueryResponse");
    }
    const response = precise
      ? codecs.QueryResponse.decodeSyncPrecise(res.body)
      : codecs.QueryResponse.decodeSync(res.body);
    return convertQueryResponse(response, precise);
  }

  // ---------------------------------------------------------------------------
  // Delete
  // ---------------------------------------------------------------------------

  async delete(req: DeleteRequestItem | DeleteRequestItem[], options?: RequestOptions): Promise<DeleteResponse> {
    const items = Array.isArray(req) ? req : [req];
    const payload = { deletes: items.map(normalizeDeleteRequest) };
    return this.protoPost<any, DeleteResponse>(
      "/delete",
      "BatchDeleteRequest",
      "DeleteResponse",
      payload,
      options,
    );
  }

  // ---------------------------------------------------------------------------
  // Metadata
  // ---------------------------------------------------------------------------

  async measurements(options: MeasurementsOptions = {}): Promise<MeasurementsResponse> {
    return this.protoGet<MeasurementsResponse>(
      "/measurements",
      "MeasurementsResponse",
      {
        prefix: options.prefix,
        limit: options.limit,
        offset: options.offset,
      },
      options,
    );
  }

  async tags(measurement: string, options: TagsOptions = {}): Promise<TagsResponse> {
    const raw = await this.protoGet<any>(
      "/tags",
      "TagsResponse",
      { measurement, tag: options.tag },
      options,
    );
    if (raw.tags) {
      const flattened: Record<string, string[]> = {};
      for (const [k, v] of Object.entries(raw.tags)) {
        flattened[k] = (v as any).values ?? v;
      }
      raw.tags = flattened;
    }
    return raw as TagsResponse;
  }

  async fields(measurement: string, options?: RequestOptions): Promise<FieldsResponse> {
    return this.protoGet<FieldsResponse>(
      "/fields",
      "FieldsResponse",
      { measurement },
      options,
    );
  }

  async cardinality(measurement: string, options?: RequestOptions): Promise<CardinalityResponse> {
    return this.protoGet<CardinalityResponse>(
      "/cardinality",
      "CardinalityResponse",
      { measurement },
      options,
    );
  }

  // ---------------------------------------------------------------------------
  // Retention
  // ---------------------------------------------------------------------------

  async setRetention(
    measurement: string,
    ttl: string,
    downsample?: DownsamplePolicy | DownsamplePolicy[],
    options?: RequestOptions,
  ): Promise<void> {
    const p = this.ensureInit();
    if (p) await p;

    const toProtoPolicy = (d: DownsamplePolicy): ProtoDownsamplePolicy => {
      const out: ProtoDownsamplePolicy = {
        after: d.after,
        interval: d.interval,
        method: d.method,
      };
      if (d.fieldMethods && Object.keys(d.fieldMethods).length > 0) {
        out.fieldMethods = d.fieldMethods;
      }
      return out;
    };

    const payload: any = { measurement, ttl };
    if (Array.isArray(downsample)) {
      if (downsample.length > 0) {
        payload.downsampleTiers = downsample.map(toProtoPolicy);
        payload.downsample = payload.downsampleTiers[0];
      }
    } else if (downsample) {
      payload.downsample = toProtoPolicy(downsample);
    }

    const encoded = codecs.RetentionPutRequest.encodeSync(payload);
    const res = await this.coordinator.execute({
      method: "PUT",
      path: "/retention",
      body: encoded,
      headers: PROTO_POST_HEADERS,
      idempotent: true,
      timeoutMs: options?.timeoutMs,
      maxWaitMs: options?.maxWaitMs,
      retry: options?.retry,
      signal: options?.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res);
    }
  }

  async getRetention(measurement: string, options?: RequestOptions): Promise<RetentionGetResponse> {
    return this.protoGet<RetentionGetResponse>(
      "/retention",
      "RetentionGetResponse",
      { measurement },
      options,
    );
  }

  async deleteRetention(measurement: string, options?: RequestOptions): Promise<void> {
    const url = new URL("/retention", this.baseUrl);
    url.searchParams.set("measurement", measurement);

    const res = await this.coordinator.execute({
      method: "DELETE",
      path: url.pathname + url.search,
      idempotent: true,
      timeoutMs: options?.timeoutMs,
      maxWaitMs: options?.maxWaitMs,
      retry: options?.retry,
      signal: options?.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res);
    }
  }

  // ---------------------------------------------------------------------------
  // Streaming / Subscribe
  // ---------------------------------------------------------------------------

  async *subscribe(req: SubscribeRequest): AsyncGenerator<StreamingBatch, void, undefined> {
    const p = this.ensureInit();
    if (p) await p;

    const body = codecs.SubscribeRequest.encodeSync(normalizeSubscribeRequest(req));
    const signal = req.signal;
    const autoReconnect = req.autoReconnect === true;
    const heartbeatTimeoutMs = req.heartbeatTimeoutMs ?? 60_000;

    const waitForRecovery = async (): Promise<boolean> => {
      try {
        await this.coordinator.waitUntilReadyIndefinite(signal);
        return !signal?.aborted;
      } catch (err) {
        if (signal?.aborted) return false;
        if (err instanceof TimestarError && (err.code === "ABORTED" || err.code === "CLIENT_CLOSED")) {
          return false;
        }
        throw err;
      }
    };

    let consecutive503 = 0;
    let consecutiveGateway = 0;
    let probedFor503 = false;
    let probedForGateway = false;

    while (!signal?.aborted && !this.coordinator.isClosed()) {
      if (autoReconnect && this.coordinator.isRecovering()) {
        if (!(await waitForRecovery())) return;
      }

      let opened: Awaited<ReturnType<HttpTransport["openStream"]>>;
      try {
        opened = await this.transport.openStream({
          method: "POST",
          path: "/subscribe",
          body,
          headers: {
            "Content-Type": "application/protobuf",
            Accept: "text/event-stream",
          },
          connectTimeoutMs: this.coordinator.config.connectTimeoutMs,
          signal,
        });
      } catch (err) {
        if (signal?.aborted || this.coordinator.isClosed()) return;
        if (err instanceof TransportError && err.kind === "aborted") return;
        if (!autoReconnect) {
          throw err instanceof TimestarError
            ? err
            : new TimestarError(
                err instanceof Error ? err.message : String(err),
                0,
                err instanceof TransportError && (err.kind === "connect_timeout" || err.kind === "timeout")
                  ? "TIMEOUT"
                  : "CONNECTION_ERROR",
                { cause: err, retryable: true },
              );
        }
        this.coordinator.reportFailure(err instanceof Error ? err.message : String(err));
        if (!(await waitForRecovery())) return;
        continue;
      }

      const { status, headers, stream, req: httpReq } = opened;
      if (status >= 400) {
        const chunks: Buffer[] = [];
        try {
          for await (const chunk of stream) chunks.push(chunk as Buffer);
        } catch {
          // Ignore stream reset while reading error body
        }
        httpReq.destroy();
        const errRes: HttpResponse = { status, headers, body: Buffer.concat(chunks) };
        if (!autoReconnect || (status !== 502 && status !== 503 && status !== 504)) {
          await this.throwServerError(errRes);
        }
        if (status === 503) {
          consecutiveGateway = 0;
          const parsedRetryAfterMs = parseRetryAfterMs(headers["retry-after"]);
          if (parsedRetryAfterMs !== null) {
            consecutive503 = 0;
            try {
              await this.coordinator.sleep(Math.max(100, parsedRetryAfterMs), signal);
            } catch {
              return;
            }
            continue;
          }
          consecutive503++;
          if (consecutive503 < 3 || probedFor503) {
            const delayMs = Math.min(
              this.coordinator.config.initialBackoffMs * 2 ** Math.min(consecutive503 - 1, 6),
              this.coordinator.config.maxBackoffMs,
            );
            try {
              await this.coordinator.sleep(delayMs, signal);
            } catch {
              return;
            }
            continue;
          }
          probedFor503 = true;
        } else {
          consecutive503 = 0;
          consecutiveGateway++;
          if (probedForGateway) {
            const delayMs = Math.min(
              this.coordinator.config.initialBackoffMs * 2 ** Math.min(consecutiveGateway - 1, 6),
              this.coordinator.config.maxBackoffMs,
            );
            try {
              await this.coordinator.sleep(delayMs, signal);
            } catch {
              return;
            }
            continue;
          }
          probedForGateway = true;
        }
        this.coordinator.reportFailure(`HTTP ${status}`);
        if (!(await waitForRecovery())) return;
        continue;
      }

      consecutive503 = 0;
      consecutiveGateway = 0;
      probedFor503 = false;
      probedForGateway = false;

      let heartbeatTimer: ReturnType<typeof setTimeout> | null = null;
      let heartbeatExpired = false;
      const disarmHeartbeat = () => {
        if (heartbeatTimer !== null) {
          clearTimeout(heartbeatTimer);
          heartbeatTimer = null;
        }
      };
      const armHeartbeat = () => {
        disarmHeartbeat();
        if (heartbeatTimeoutMs > 0 && Number.isFinite(heartbeatTimeoutMs)) {
          heartbeatTimer = setTimeout(() => {
            heartbeatExpired = true;
            stream.destroy();
            httpReq.destroy();
          }, heartbeatTimeoutMs);
        }
      };
      const onAbort = () => {
        disarmHeartbeat();
        stream.destroy();
        httpReq.destroy();
      };
      signal?.addEventListener("abort", onAbort, { once: true });

      let streamErr: unknown = null;
      try {
        armHeartbeat();
        const decoder = new StringDecoder("utf8");
        let buffer = "";
        let currentEvent = "";
        let currentData = "";

        for await (const chunk of stream) {
          armHeartbeat();
          buffer += decoder.write(chunk as Buffer);
          const lines: string[] = [];
          let start = 0;
          for (let i = 0; i < buffer.length; i++) {
            const ch = buffer.charCodeAt(i);
            if (ch === 10) {
              lines.push(buffer.slice(start, i));
              start = i + 1;
            } else if (ch === 13) {
              if (i + 1 === buffer.length) break;
              lines.push(buffer.slice(start, i));
              if (buffer.charCodeAt(i + 1) === 10) i++;
              start = i + 1;
            }
          }
          buffer = buffer.slice(start);

          for (const line of lines) {
            if (line.startsWith("event:")) {
              currentEvent = line.slice(6).trim();
            } else if (line.startsWith("data:")) {
              const payload = line.slice(5);
              if (currentData.length > 0) currentData += "\n";
              currentData += payload.startsWith(" ") ? payload.slice(1) : payload;
            } else if (line === "") {
              let batchToYield: StreamingBatch | null = null;
              if (currentEvent === "data" || currentEvent === "") {
                if (currentData) {
                  try {
                    const parsed = JSON.parse(currentData);
                    batchToYield = convertStreamingBatch(parsed);
                  } catch {
                    // Skip unparseable events
                  }
                }
              }
              currentEvent = "";
              currentData = "";
              if (batchToYield !== null) {
                disarmHeartbeat();
                yield batchToYield;
                armHeartbeat();
              }
            }
          }
        }
        decoder.end();
      } catch (err) {
        streamErr = err;
      } finally {
        disarmHeartbeat();
        signal?.removeEventListener("abort", onAbort);
        stream.destroy();
        httpReq.destroy();
      }

      if (heartbeatExpired && !streamErr) {
        streamErr = new Error(`SSE heartbeat timeout after ${heartbeatTimeoutMs}ms`);
      }

      if (signal?.aborted || this.coordinator.isClosed()) return;
      if (!autoReconnect) {
        if (streamErr) {
          throw streamErr instanceof TimestarError
            ? streamErr
            : new TimestarError(
                streamErr instanceof Error ? streamErr.message : String(streamErr),
                0,
                heartbeatExpired ? "TIMEOUT" : "CONNECTION_ERROR",
                { cause: streamErr, retryable: true },
              );
        }
        return;
      }
      this.coordinator.reportFailure(
        streamErr instanceof Error ? streamErr.message : "SSE stream closed by server",
      );
      if (!(await waitForRecovery())) return;
    }
  }

  async subscriptions(options?: RequestOptions): Promise<SubscriptionsResponse> {
    return this.protoGet<SubscriptionsResponse>(
      "/subscriptions",
      "SubscriptionsResponse",
      undefined,
      options,
    );
  }

  // ---------------------------------------------------------------------------
  // Derived Queries
  // ---------------------------------------------------------------------------

  private buildDerivedPayload(
    queries: Record<string, string>,
    formula: string,
    options: DerivedQueryOptions,
  ): Record<string, unknown> {
    const protoQueries = Object.entries(queries).map(([name, query]) => ({ name, query }));
    const payload: Record<string, unknown> = {
      queries: protoQueries,
      formula,
      startTime: timeToWire(options.startTime),
      endTime: timeToWire(options.endTime),
    };
    if (options.aggregationInterval) {
      payload.aggregationInterval = options.aggregationInterval;
    }
    if (options.multiSeries) {
      payload.multiSeries = true;
    }
    return payload;
  }

  async derived(
    queries: Record<string, string>,
    formula: string,
    options: DerivedQueryOptions,
  ): Promise<DerivedQueryResponse> {
    const precise = options.precise ?? this.precise;
    const p = this.ensureInit();
    if (p) await p;

    const payload = this.buildDerivedPayload(queries, formula, options);
    const encoded = codecs.DerivedQueryRequest.encodeSync(payload as any);
    const res = await this.coordinator.execute({
      method: "POST",
      path: "/derived",
      body: encoded,
      headers: PROTO_POST_HEADERS,
      idempotent: true,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res, "DerivedQueryResponse");
    }
    const proto = precise
      ? codecs.DerivedQueryResponse.decodeSyncPrecise(res.body)
      : codecs.DerivedQueryResponse.decodeSync(res.body);
    return convertDerivedQueryResponse(proto, precise);
  }

  // ---------------------------------------------------------------------------
  // Anomaly Detection
  // ---------------------------------------------------------------------------

  async anomalies(
    queries: Record<string, string>,
    formula: string,
    options: DerivedQueryOptions,
  ): Promise<AnomalyResponse> {
    const precise = options.precise ?? this.precise;
    const p = this.ensureInit();
    if (p) await p;

    const payload = this.buildDerivedPayload(queries, formula, options);
    const encoded = codecs.DerivedQueryRequest.encodeSync(payload as any);
    const res = await this.coordinator.execute({
      method: "POST",
      path: "/derived",
      body: encoded,
      headers: PROTO_POST_HEADERS,
      idempotent: true,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res, "DerivedQueryResponse");
    }
    const proto = precise
      ? codecs.AnomalyResponse.decodeSyncPrecise(res.body)
      : codecs.AnomalyResponse.decodeSync(res.body);
    return convertAnomalyResponse(proto, precise);
  }

  // ---------------------------------------------------------------------------
  // Forecast
  // ---------------------------------------------------------------------------

  async forecast(
    queries: Record<string, string>,
    formula: string,
    options: DerivedQueryOptions,
  ): Promise<ForecastResponse> {
    const precise = options.precise ?? this.precise;
    const p = this.ensureInit();
    if (p) await p;

    const payload = this.buildDerivedPayload(queries, formula, options);
    const encoded = codecs.DerivedQueryRequest.encodeSync(payload as any);
    const res = await this.coordinator.execute({
      method: "POST",
      path: "/derived",
      body: encoded,
      headers: PROTO_POST_HEADERS,
      idempotent: true,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
    });
    if (res.status >= 400) {
      await this.throwServerError(res, "DerivedQueryResponse");
    }
    const proto = precise
      ? codecs.ForecastResponse.decodeSyncPrecise(res.body)
      : codecs.ForecastResponse.decodeSync(res.body);
    return convertForecastResponse(proto, precise);
  }
}

// =============================================================================
// Conversion helpers
// =============================================================================

const shouldCompress = (len: number, tsCount: number): boolean => len >= 2 && len === tsCount;

function bigintToWire(v: bigint): number | string {
  return v >= -9007199254740991n && v <= 9007199254740991n ? Number(v) : v.toString();
}

function timeToWire(v: number | bigint): number | string {
  return typeof v === "bigint" ? bigintToWire(v) : v;
}

function normalizeFieldValue(val: unknown, tsCount: number): ProtoWriteField | null {
  if (typeof val === "number") return { doubleValues: { values: [val] } };
  if (typeof val === "boolean") return { boolValues: { values: [val] } };
  if (typeof val === "string") return { stringValues: { values: [val] } };
  if (typeof val === "bigint") return { int64Values: { values: [bigintToWire(val)] } };

  if (Array.isArray(val) && val.length > 0) {
    const first = val[0];
    if (typeof first === "number") {
      const nums = val as number[];
      return shouldCompress(nums.length, tsCount)
        ? { doubleValues: { compressedAlp: compressDoubles(nums) } }
        : { doubleValues: { values: nums } };
    }
    if (typeof first === "boolean") {
      const bools = val as boolean[];
      return shouldCompress(bools.length, tsCount)
        ? { boolValues: { compressedRle: compressBooleans(bools) } }
        : { boolValues: { values: bools } };
    }
    if (typeof first === "string") {
      const strs = val as string[];
      return shouldCompress(strs.length, tsCount)
        ? { stringValues: { compressedZstd: compressStrings(strs), count: strs.length } }
        : { stringValues: { values: strs } };
    }
    if (typeof first === "bigint") {
      const ints = val as bigint[];
      return shouldCompress(ints.length, tsCount)
        ? { int64Values: { compressedFfor: compressIntegers(ints) } }
        : { int64Values: { values: ints.map(bigintToWire) } };
    }
  }

  if (Array.isArray(val) && val.length === 0) {
    return { doubleValues: { values: [] } };
  }

  const wf = val as WriteField;
  if (wf.doubleValues) {
    return shouldCompress(wf.doubleValues.length, tsCount)
      ? { doubleValues: { compressedAlp: compressDoubles(wf.doubleValues) } }
      : { doubleValues: { values: wf.doubleValues } };
  }
  if (wf.boolValues) {
    return shouldCompress(wf.boolValues.length, tsCount)
      ? { boolValues: { compressedRle: compressBooleans(wf.boolValues) } }
      : { boolValues: { values: wf.boolValues } };
  }
  if (wf.stringValues) {
    return shouldCompress(wf.stringValues.length, tsCount)
      ? { stringValues: { compressedZstd: compressStrings(wf.stringValues), count: wf.stringValues.length } }
      : { stringValues: { values: wf.stringValues } };
  }
  if (wf.int64Values) {
    return shouldCompress(wf.int64Values.length, tsCount)
      ? { int64Values: { compressedFfor: compressIntegers(wf.int64Values) } }
      : { int64Values: { values: wf.int64Values.map(timeToWire) } };
  }

  return null;
}

const MAX_COMPRESSED_TS_PER_POINT = 1024;

function chunkWritePoint(point: WritePoint): WritePoint[] {
  const tsCount = point.timestamps.length;
  if (tsCount <= MAX_COMPRESSED_TS_PER_POINT) return [point];

  const sliceField = (val: WritePoint["fields"][string], lo: number, hi: number) => {
    if (Array.isArray(val)) return val.slice(lo, hi) as typeof val;
    const wf = val as WriteField;
    const out: WriteField = {};
    if (wf.doubleValues) out.doubleValues = wf.doubleValues.slice(lo, hi);
    if (wf.boolValues) out.boolValues = wf.boolValues.slice(lo, hi);
    if (wf.stringValues) out.stringValues = wf.stringValues.slice(lo, hi);
    if (wf.int64Values) out.int64Values = wf.int64Values.slice(lo, hi);
    return out;
  };

  for (const val of Object.values(point.fields)) {
    let len: number | undefined;
    if (Array.isArray(val)) {
      len = val.length;
    } else if (typeof val === "object" && val !== null) {
      const wf = val as WriteField;
      const arr = wf.doubleValues ?? wf.boolValues ?? wf.stringValues ?? wf.int64Values;
      len = arr?.length;
    }
    if (len !== tsCount) return [point];
  }

  const chunks: WritePoint[] = [];
  for (let lo = 0; lo < tsCount; lo += MAX_COMPRESSED_TS_PER_POINT) {
    const hi = Math.min(lo + MAX_COMPRESSED_TS_PER_POINT, tsCount);
    const fields: WritePoint["fields"] = {};
    for (const [k, v] of Object.entries(point.fields)) {
      fields[k] = sliceField(v, lo, hi);
    }
    chunks.push({
      measurement: point.measurement,
      tags: point.tags,
      fields,
      timestamps: point.timestamps.slice(lo, hi),
    });
  }
  return chunks;
}

function normalizeWritePoint(point: WritePoint): ProtoWritePoint {
  const tsCount = point.timestamps.length;
  const protoFields: Record<string, ProtoWriteField> = {};

  for (const [key, val] of Object.entries(point.fields)) {
    const field = normalizeFieldValue(val, tsCount);
    if (field) protoFields[key] = field;
  }

  const base: ProtoWritePoint = {
    measurement: point.measurement,
    tags: point.tags ?? {},
    fields: protoFields,
  };

  if (tsCount >= 2 && tsCount <= MAX_COMPRESSED_TS_PER_POINT) {
    base.compressedTimestamps = compressTimestamps(point.timestamps);
  } else {
    base.timestamps = point.timestamps.map(timeToWire);
  }
  return base;
}

function normalizeDeleteRequest(item: DeleteRequestItem): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  if (item.series) result.series = item.series;
  if (item.measurement) result.measurement = item.measurement;
  if (item.tags) result.tags = item.tags;
  if (item.field) result.field = item.field;
  if (item.fields) result.fields = item.fields;
  if (item.startTime !== undefined) result.startTime = timeToWire(item.startTime);
  if (item.endTime !== undefined) result.endTime = timeToWire(item.endTime);
  return result;
}

function normalizeSubscribeRequest(req: SubscribeRequest): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  if (req.query) result.query = req.query;
  if (req.queries) result.queries = req.queries;
  if (req.formula) result.formula = req.formula;
  if (req.startTime !== undefined) result.startTime = timeToWire(req.startTime);
  if (req.backfill !== undefined) result.backfill = req.backfill;
  if (req.aggregationInterval) result.aggregationInterval = req.aggregationInterval;
  return result;
}

function toBuffer(data: Uint8Array): Buffer {
  if (Buffer.isBuffer(data)) return data;
  return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
}

function decompressFieldData(protoFd: ProtoFieldData, precise: boolean): FieldData {
  let values: number[] | bigint[] | boolean[] | string[];
  let valueCount = 0;

  if (protoFd.doubleValues?.compressedAlp && protoFd.doubleValues.compressedAlp.length > 0) {
    values = decompressDoubles(toBuffer(protoFd.doubleValues.compressedAlp));
    valueCount = values.length;
  } else if (protoFd.stringValues?.compressedZstd && protoFd.stringValues.compressedZstd.length > 0) {
    values = decompressStrings(toBuffer(protoFd.stringValues.compressedZstd));
    valueCount = values.length;
  } else if (protoFd.doubleValues?.values && protoFd.doubleValues.values.length > 0) {
    values = protoFd.doubleValues.values;
    valueCount = values.length;
  } else if (protoFd.stringValues?.values && protoFd.stringValues.values.length > 0) {
    values = protoFd.stringValues.values;
    valueCount = values.length;
  } else {
    values = [];
    if (valueCount === 0 && protoFd.compressedTimestamps && protoFd.compressedTimestamps.length > 0) {
      valueCount = countFforValues(protoFd.compressedTimestamps);
    }
  }

  let timestamps: number[] | bigint[];
  if (protoFd.compressedTimestamps && protoFd.compressedTimestamps.length > 0) {
    const count = valueCount > 0 ? valueCount : (protoFd.timestamps?.length ?? 0);
    timestamps = precise
      ? decompressTimestampsBigInt(toBuffer(protoFd.compressedTimestamps), count)
      : decompressTimestamps(toBuffer(protoFd.compressedTimestamps), count);
  } else {
    timestamps = precise
      ? (protoFd.timestamps ?? []).map(BigInt)
      : protoFd.timestamps ?? [];
  }

  if (values.length === 0) {
    if (protoFd.int64Values?.compressedFfor && protoFd.int64Values.compressedFfor.length > 0) {
      values = precise
        ? decompressIntegersBigInt(toBuffer(protoFd.int64Values.compressedFfor), timestamps.length)
        : decompressIntegers(toBuffer(protoFd.int64Values.compressedFfor), timestamps.length);
    } else if (protoFd.boolValues?.compressedRle && protoFd.boolValues.compressedRle.length > 0) {
      values = decompressBooleans(toBuffer(protoFd.boolValues.compressedRle), timestamps.length);
    } else if (protoFd.int64Values?.values) {
      values = precise ? protoFd.int64Values.values.map(BigInt) : protoFd.int64Values.values;
    } else if (protoFd.boolValues?.values) {
      values = protoFd.boolValues.values;
    }
  }

  return { timestamps, values };
}

function convertQueryResponse(proto: ProtoQueryResponse, precise: boolean): QueryResponse {
  const series: SeriesResult[] = (proto.series ?? []).map((s) => {
    const fields: Record<string, FieldData> = {};
    for (const [fieldName, fd] of Object.entries(s.fields ?? {})) {
      fields[fieldName] = decompressFieldData(fd, precise);
    }
    return {
      measurement: s.measurement,
      tags: s.tags ?? {},
      fields,
    };
  });

  const rawStats = proto.statistics;
  return {
    status: proto.status,
    series,
    statistics: rawStats
      ? {
          seriesCount: Number(rawStats.seriesCount ?? 0),
          pointCount: Number(rawStats.pointCount ?? 0),
          executionTimeMs: Number(rawStats.executionTimeMs ?? 0),
          shardsQueried: rawStats.shardsQueried ?? [],
          failedSeriesCount: Number(rawStats.failedSeriesCount ?? 0),
          truncated: Boolean(rawStats.truncated),
          truncationReason: rawStats.truncationReason ?? "",
        }
      : {
          seriesCount: 0,
          pointCount: 0,
          executionTimeMs: 0,
          shardsQueried: [],
          failedSeriesCount: 0,
          truncated: false,
          truncationReason: "",
        },
    errorCode: proto.errorCode || undefined,
    errorMessage: proto.errorMessage || undefined,
  };
}

function decompressTimesField(
  compressed: Uint8Array | undefined,
  raw: Array<number | string> | undefined,
  precise: boolean,
): Array<number | bigint> {
  if (compressed && compressed.length > 0) {
    const count = countFforValues(compressed);
    return precise
      ? decompressTimestampsBigInt(toBuffer(compressed), count)
      : decompressTimestamps(toBuffer(compressed), count);
  }
  return precise ? (raw ?? []).map(BigInt) : (raw ?? []).map(Number);
}

function decompressValuesField(compressed: Uint8Array | undefined, raw: number[] | undefined): number[] {
  if (compressed && compressed.length > 0) {
    return decompressDoubles(toBuffer(compressed));
  }
  return raw ?? [];
}

function convertDerivedQueryResponse(
  proto: ProtoDerivedQueryResponse,
  precise: boolean,
): DerivedQueryResponse {
  const series: DerivedSeries[] | undefined =
    proto.series && proto.series.length > 0
      ? proto.series.map((s) => ({
          groupTags: s.groupTags ?? [],
          timestamps: decompressTimesField(s.compressedTimestamps, s.timestamps, precise),
          values: decompressValuesField(s.compressedValues, s.values),
        }))
      : undefined;

  const rawStats = proto.statistics;
  return {
    status: proto.status,
    timestamps: decompressTimesField(proto.compressedTimestamps, proto.timestamps, precise),
    values: decompressValuesField(proto.compressedValues, proto.values),
    formula: proto.formula,
    statistics: rawStats
      ? {
          pointCount: Number(rawStats.pointCount ?? 0),
          executionTimeMs: Number(rawStats.executionTimeMs ?? 0),
          subQueriesExecuted: Number(rawStats.subQueriesExecuted ?? 0),
          pointsDroppedDueToAlignment: Number(rawStats.pointsDroppedDueToAlignment ?? 0),
          ...(rawStats.groupCount !== undefined ? { groupCount: Number(rawStats.groupCount) } : {}),
        }
      : {
          pointCount: 0,
          executionTimeMs: 0,
          subQueriesExecuted: 0,
          pointsDroppedDueToAlignment: 0,
        },
    ...(series ? { series } : {}),
    errorCode: proto.errorCode || undefined,
    errorMessage: proto.errorMessage || undefined,
  };
}

function convertAnomalyResponse(proto: ProtoAnomalyResponse, precise: boolean): AnomalyResponse {
  const s = proto.statistics;
  return {
    status: proto.status,
    times: decompressTimesField(proto.compressedTimes, proto.times, precise),
    series: (proto.series ?? []).map((p) => ({
      piece: p.piece as AnomalySeriesPiece["piece"],
      groupTags: p.groupTags ?? [],
      values: decompressValuesField(p.compressedValues, p.values),
      alertValue: p.hasAlert ? p.alertValue : undefined,
      hasAlert: p.hasAlert,
    })),
    statistics: s
      ? {
          algorithm: s.algorithm,
          bounds: Number(s.bounds ?? 0),
          seasonality: s.seasonality,
          anomalyCount: Number(s.anomalyCount ?? 0),
          totalPoints: Number(s.totalPoints ?? 0),
          executionTimeMs: Number(s.executionTimeMs ?? 0),
          ...(s.declinedSeriesCount !== undefined ? { declinedSeriesCount: Number(s.declinedSeriesCount) } : {}),
        }
      : (s as any),
    errorMessage: proto.errorMessage || undefined,
  };
}

function convertForecastResponse(proto: ProtoForecastResponse, precise: boolean): ForecastResponse {
  const s = proto.statistics;
  return {
    status: proto.status,
    times: decompressTimesField(proto.compressedTimes, proto.times, precise),
    forecastStartIndex: Number(proto.forecastStartIndex ?? 0),
    series: (proto.series ?? []).map((p) => ({
      piece: p.piece as ForecastSeriesPiece["piece"],
      groupTags: p.groupTags ?? [],
      values: decompressValuesField(p.compressedValues, p.values),
    })),
    statistics: s
      ? {
          algorithm: s.algorithm,
          deviations: Number(s.deviations ?? 0),
          seasonality: s.seasonality,
          slope: Number(s.slope ?? 0),
          intercept: Number(s.intercept ?? 0),
          rSquared: Number(s.rSquared ?? 0),
          residualStdDev: Number(s.residualStdDev ?? 0),
          historicalPoints: Number(s.historicalPoints ?? 0),
          forecastPoints: Number(s.forecastPoints ?? 0),
          seriesCount: Number(s.seriesCount ?? 0),
          executionTimeMs: Number(s.executionTimeMs ?? 0),
          ...(s.declinedSeriesCount !== undefined ? { declinedSeriesCount: Number(s.declinedSeriesCount) } : {}),
        }
      : (s as any),
    errorMessage: proto.errorMessage || undefined,
  };
}

function convertStreamingBatch(data: any): StreamingBatch {
  const points: StreamingDataPoint[] = (data.points ?? []).map((p: any) => {
    let value: any = p.value;
    if (typeof value === "object" && value !== null) {
      value = value.doubleValue ?? value.boolValue ?? value.stringValue ?? value.int64Value ?? 0;
    }
    return {
      measurement: p.measurement,
      field: p.field,
      tags: p.tags ?? {},
      timestamp: p.timestamp,
      value,
    };
  });

  return {
    points,
    sequenceId: data.sequence_id ?? data.sequenceId ?? 0,
    label: data.label ?? "",
    isDrop: data.is_drop ?? data.isDrop ?? false,
    droppedCount: data.dropped_count ?? data.droppedCount ?? 0,
  };
}
