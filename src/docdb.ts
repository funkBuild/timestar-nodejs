import { randomUUID } from "crypto";
import { TimestarError } from "./errors";
import { RecoveryCoordinator } from "./recovery";
import { HttpResponse, HttpTransport } from "./transport";
import { DocChangeHub, subscribeDocDbStream } from "./docdb_subscriptions";
import type {
  DocChangeStreamEvent,
  DocDeleteOptions,
  DocDocument,
  DocIndexesResponse,
  DocInsertOptions,
  DocObject,
  DocQueryFilter,
  DocQueryOptions,
  DocQueryResult,
  DocSubscribeOptions,
  DocUpdateOperators,
  DocUpdateOptions,
  DocWatchOptions,
  DocWriteResult,
  RequestOptions,
} from "./types";

const JSON_HEADERS: Record<string, string> = {
  "Content-Type": "application/json",
  Accept: "application/json",
};

const ACCEPT_JSON_HEADERS: Record<string, string> = {
  Accept: "application/json",
};

const IDEMPOTENT_UPDATE_OPS = new Set([
  "$set",
  "$unset",
  "$min",
  "$max",
  "$addToSet",
  "$pull",
  "$pullAll",
]);

/**
 * Determine whether a DocumentDB update specification is safe to repeat after
 * an ambiguous post-send socket drop. Bare field replacements and `$set`/
 * `$unset`/`$min`/`$max`/`$addToSet`/`$pull`/`$pullAll` are idempotent;
 * `$inc`, `$mul`, `$push`, `$pop`, `$rename`, `$currentDate` (and unknown `$`
 * operators) are treated as non-idempotent.
 */
export function isIdempotentDocUpdate(update: DocUpdateOperators): boolean {
  if (!update || typeof update !== "object") return false;
  for (const key of Object.keys(update)) {
    if (key.startsWith("$") && !IDEMPOTENT_UPDATE_OPS.has(key)) {
      return false;
    }
  }
  return true;
}

function validateNamespaceAndCollection(ns: string, collection: string): void {
  if (typeof ns !== "string" || ns.length === 0) {
    throw new TimestarError("namespace (ns) must be a non-empty string", 400, "INVALID_REQUEST");
  }
  if (typeof collection !== "string" || collection.length === 0) {
    throw new TimestarError("collection must be a non-empty string", 400, "INVALID_REQUEST");
  }
}

function docPath(ns: string, collection: string, action: string): string {
  validateNamespaceAndCollection(ns, collection);
  return `/docdb/${encodeURIComponent(ns)}/${encodeURIComponent(collection)}/${action}`;
}

function prepareDocumentForInsert<T extends DocObject>(
  doc: T,
  clientGeneratedIds: boolean,
  mutateId: boolean,
): T {
  if (!clientGeneratedIds) return doc;
  if (typeof doc.id === "string" && doc.id.length > 0) return doc;
  const id = randomUUID();
  if (mutateId) {
    (doc as DocObject).id = id;
    return doc;
  }
  return { ...doc, id };
}

function parseJsonBody<T>(res: HttpResponse): T {
  const text = res.body.toString("utf-8");
  let parsed: any;
  try {
    parsed = JSON.parse(text);
  } catch (err) {
    if (res.status >= 400) {
      throw new TimestarError(text || `HTTP ${res.status}`, res.status);
    }
    throw new TimestarError(`Invalid JSON response from TimeStar: ${text.slice(0, 200)}`, res.status, "INVALID_RESPONSE", {
      cause: err,
    });
  }

  if (res.status >= 400 || parsed?.status === "error") {
    // Also catches streamed /docdb/.../query mid-stream error trailers delivered on HTTP 200.
    const isMidStreamError = res.status < 400 && parsed?.status === "error";
    const message =
      typeof parsed?.error === "string"
        ? parsed.error
        : typeof parsed?.message === "string"
          ? parsed.message
          : text;
    const code =
      typeof parsed?.error_code === "string"
        ? parsed.error_code
        : isMidStreamError
          ? "STREAM_ERROR"
          : undefined;
    throw new TimestarError(message || `HTTP ${res.status}`, res.status >= 400 ? res.status : 500, code, {
      retryable: isMidStreamError || res.status === 502 || res.status === 503 || res.status === 504,
    });
  }

  return parsed as T;
}

/**
 * Scoped helper for a single `(ns, collection)` pair.
 */
export class DocCollection<T extends DocObject = DocDocument> {
  constructor(
    private readonly client: DocDbClient,
    public readonly ns: string,
    public readonly collection: string,
  ) {
    validateNamespaceAndCollection(ns, collection);
  }

  insert(document: T, options?: DocInsertOptions): Promise<DocWriteResult<T & DocDocument>> {
    return this.client.insert<T & DocDocument>(this.ns, this.collection, document, options);
  }

  insertMany(documents: T[], options?: DocInsertOptions): Promise<DocWriteResult<T & DocDocument>> {
    return this.client.insertMany<T & DocDocument>(this.ns, this.collection, documents, options);
  }

  query(query: DocQueryFilter = {}, options?: DocQueryOptions): Promise<DocQueryResult<T & DocDocument>> {
    return this.client.query<T & DocDocument>(this.ns, this.collection, query, options);
  }

  queryPages(
    query: DocQueryFilter = {},
    options?: DocQueryOptions,
  ): AsyncGenerator<DocQueryResult<T & DocDocument>, void, undefined> {
    return this.client.queryPages<T & DocDocument>(this.ns, this.collection, query, options);
  }

  update(
    query: DocQueryFilter,
    update: DocUpdateOperators,
    options?: DocUpdateOptions,
  ): Promise<DocWriteResult<T & DocDocument>> {
    return this.client.update<T & DocDocument>(this.ns, this.collection, query, update, options);
  }

  delete(query: DocQueryFilter, options?: DocDeleteOptions): Promise<DocWriteResult<T & DocDocument>> {
    return this.client.delete<T & DocDocument>(this.ns, this.collection, query, options);
  }

  indexes(options?: RequestOptions): Promise<DocIndexesResponse> {
    return this.client.indexes(this.ns, this.collection, options);
  }

  subscribe(options?: DocSubscribeOptions): AsyncGenerator<DocChangeStreamEvent<T & DocDocument>, void, undefined> {
    return this.client.subscribe<T & DocDocument>(this.ns, this.collection, options);
  }

  watch(options?: DocWatchOptions<T & DocDocument>): Promise<AsyncIterableIterator<DocChangeStreamEvent<T & DocDocument>>> {
    return this.client.watch<T & DocDocument>(this.ns, this.collection, options);
  }
}

/**
 * Efficient JSON client for TimeStar's DocumentDB API (`/docdb/{ns}/{collection}/...`).
 *
 * Shares the parent `TimestarClient`'s keep-alive transport and `RecoveryCoordinator`,
 * never loads protobuf definitions, and provides both single-connection `subscribe()`
 * and process-wide per-collection multiplexed `watch()`.
 */
export class DocDbClient {
  public readonly hub: DocChangeHub;

  constructor(
    private readonly transport: HttpTransport,
    private readonly coordinator: RecoveryCoordinator,
  ) {
    this.hub = new DocChangeHub(transport, coordinator);
  }

  collection<T extends DocObject = DocDocument>(ns: string, collection: string): DocCollection<T> {
    return new DocCollection<T>(this, ns, collection);
  }

  async insert<T = DocDocument>(
    ns: string,
    collection: string,
    document: DocObject,
    options: DocInsertOptions = {},
  ): Promise<DocWriteResult<T>> {
    if (!document || typeof document !== "object" || Array.isArray(document)) {
      throw new TimestarError("document must be a JSON object", 400, "INVALID_REQUEST");
    }
    const clientGeneratedIds = options.clientGeneratedIds !== false;
    const prepared = prepareDocumentForInsert(document, clientGeneratedIds, options.mutateId === true);
    const hasId = typeof prepared.id === "string" && prepared.id.length > 0;
    const body = JSON.stringify({ document: prepared });

    const res = await this.coordinator.execute({
      method: "POST",
      path: docPath(ns, collection, "insert"),
      body,
      headers: JSON_HEADERS,
      idempotent: hasId,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
    });
    return parseJsonBody<DocWriteResult<T>>(res);
  }

  async insertMany<T = DocDocument>(
    ns: string,
    collection: string,
    documents: DocObject[],
    options: DocInsertOptions = {},
  ): Promise<DocWriteResult<T>> {
    if (!Array.isArray(documents)) {
      throw new TimestarError("documents must be an array", 400, "INVALID_REQUEST");
    }
    if (documents.length === 0) {
      return { status: "success", documents: [], count: 0, written: 0 };
    }

    const clientGeneratedIds = options.clientGeneratedIds !== false;
    const mutateId = options.mutateId === true;
    const prepared = new Array<DocObject>(documents.length);
    let allHaveIds = true;
    for (let i = 0; i < documents.length; i++) {
      const doc = documents[i];
      if (!doc || typeof doc !== "object" || Array.isArray(doc)) {
        throw new TimestarError(`documents[${i}] must be a JSON object`, 400, "INVALID_REQUEST");
      }
      const p = prepareDocumentForInsert(doc, clientGeneratedIds, mutateId);
      if (typeof p.id !== "string" || p.id.length === 0) allHaveIds = false;
      prepared[i] = p;
    }

    const path = docPath(ns, collection, "insert");

    if (!options.maxBatchBytes || options.maxBatchBytes <= 0) {
      const body = JSON.stringify({ documents: prepared });
      const res = await this.coordinator.execute({
        method: "POST",
        path,
        body,
        headers: JSON_HEADERS,
        idempotent: allHaveIds,
        timeoutMs: options.timeoutMs,
        maxWaitMs: options.maxWaitMs,
        retry: options.retry,
        signal: options.signal,
      });
      return parseJsonBody<DocWriteResult<T>>(res);
    }

    // Chunked bulk insert — serializes each document once and packs JSON envelopes up to maxBatchBytes.
    const maxBatchBytes = options.maxBatchBytes;
    const envelopeOverhead = 16; // {"documents":[]}
    const allReturned: T[] = [];
    let totalCount = 0;
    let totalWritten = 0;

    let chunkParts: string[] = [];
    let chunkBytes = envelopeOverhead;

    const flush = async () => {
      if (chunkParts.length === 0) return;
      const body = `{"documents":[${chunkParts.join(",")}]}`;
      chunkParts = [];
      chunkBytes = envelopeOverhead;
      const res = await this.coordinator.execute({
        method: "POST",
        path,
        body,
        headers: JSON_HEADERS,
        idempotent: allHaveIds,
        timeoutMs: options.timeoutMs,
        maxWaitMs: options.maxWaitMs,
        retry: options.retry,
        signal: options.signal,
      });
      const parsed = parseJsonBody<DocWriteResult<T>>(res);
      if (Array.isArray(parsed.documents)) {
        for (let i = 0; i < parsed.documents.length; i++) {
          allReturned.push(parsed.documents[i]);
        }
      }
      totalCount += parsed.count;
      totalWritten += parsed.written;
    };

    for (const doc of prepared) {
      const serialized = JSON.stringify(doc);
      if (typeof serialized !== "string") {
        throw new TimestarError("document could not be serialized to JSON", 400, "INVALID_REQUEST");
      }
      const itemBytes = Buffer.byteLength(serialized, "utf-8") + 1;
      if (chunkParts.length > 0 && chunkBytes + itemBytes > maxBatchBytes) {
        await flush();
      }
      chunkParts.push(serialized);
      chunkBytes += itemBytes;
    }
    await flush();

    return {
      status: "success",
      documents: allReturned,
      count: totalCount,
      written: totalWritten,
    };
  }

  async query<T = DocDocument>(
    ns: string,
    collection: string,
    query: DocQueryFilter = {},
    options: DocQueryOptions = {},
  ): Promise<DocQueryResult<T>> {
    const payload: Record<string, unknown> = { query: query ?? {} };
    if (options.limit !== undefined) payload.limit = options.limit;
    if (options.after !== undefined) payload.after = options.after;
    if (options.explain !== undefined) payload.explain = options.explain;

    const path = docPath(ns, collection, "query");
    const body = JSON.stringify(payload);
    const rawMaxWait = options.maxWaitMs ?? this.coordinator.config.maxWaitMs;
    const maxWaitMs = Number.isNaN(rawMaxWait) ? this.coordinator.config.maxWaitMs : Math.max(0, rawMaxWait);
    const retryEnabled = (options.retry ?? this.coordinator.config.enabled) && maxWaitMs > 0;
    const deadline = Number.isFinite(maxWaitMs) ? Date.now() + maxWaitMs : Infinity;
    const maxMidStreamRetries = 3;

    for (let streamAttempt = 0; ; streamAttempt++) {
      const remainingWaitMs = retryEnabled
        ? Number.isFinite(deadline)
          ? Math.max(0, deadline - Date.now())
          : Infinity
        : 0;
      let attemptBytes = 0;
      const wrappedOnBytes = options.onBytes
        ? (byteLength: number) => {
            attemptBytes += byteLength;
            options.onBytes!(byteLength);
          }
        : undefined;
      const res = await this.coordinator.execute({
        method: "POST",
        path,
        body,
        headers: JSON_HEADERS,
        idempotent: true,
        timeoutMs: options.timeoutMs,
        maxWaitMs: retryEnabled ? remainingWaitMs : 0,
        retry: options.retry,
        signal: options.signal,
        onBytes: wrappedOnBytes,
      });
      try {
        return parseJsonBody<DocQueryResult<T>>(res);
      } catch (err) {
        // Retry mid-stream HTTP 200 error trailers (e.g. server shutting down mid-stream),
        // regardless of whether the server included a specific error_code.
        if (
          retryEnabled &&
          res.status < 400 &&
          err instanceof TimestarError &&
          err.retryable &&
          streamAttempt < maxMidStreamRetries
        ) {
          const backoffMs = Math.min(
            this.coordinator.config.initialBackoffMs * 2 ** streamAttempt,
            this.coordinator.config.maxBackoffMs,
          );
          if (Date.now() + backoffMs < deadline && !options.signal?.aborted) {
            if (options.onBytes && attemptBytes > 0) {
              try {
                options.onBytes(-attemptBytes);
              } catch {
                // Ignore refund errors
              }
            }
            this.coordinator.emitRetry({
              method: "POST",
              path,
              attempt: streamAttempt + 1,
              delayMs: backoffMs,
              reason: err.message,
            });
            await this.coordinator.sleep(backoffMs, options.signal);
            continue;
          }
        }
        throw err;
      }
    }
  }

  /**
   * Async generator walking paginated `/docdb/{ns}/{collection}/query` results
   * using `limit` + `after`/`next`.
   */
  async *queryPages<T = DocDocument>(
    ns: string,
    collection: string,
    query: DocQueryFilter = {},
    options: DocQueryOptions = {},
  ): AsyncGenerator<DocQueryResult<T>, void, undefined> {
    let after = options.after;
    while (true) {
      const page = await this.query<T>(ns, collection, query, { ...options, after });
      yield page;
      if (!page.next) return;
      after = page.next;
    }
  }

  async update<T = DocDocument>(
    ns: string,
    collection: string,
    query: DocQueryFilter,
    update: DocUpdateOperators,
    options: DocUpdateOptions = {},
  ): Promise<DocWriteResult<T>> {
    if (query === null || query === undefined || typeof query !== "object") {
      throw new TimestarError("query is required", 400, "INVALID_REQUEST");
    }
    if (update === null || update === undefined || typeof update !== "object") {
      throw new TimestarError("update is required", 400, "INVALID_REQUEST");
    }

    const res = await this.coordinator.execute({
      method: "POST",
      path: docPath(ns, collection, "update"),
      body: JSON.stringify({ query, update }),
      headers: JSON_HEADERS,
      idempotent: isIdempotentDocUpdate(update),
      retryNonIdempotent: options.retryNonIdempotent,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
    });
    return parseJsonBody<DocWriteResult<T>>(res);
  }

  async delete<T = DocDocument>(
    ns: string,
    collection: string,
    query: DocQueryFilter,
    options: DocDeleteOptions = {},
  ): Promise<DocWriteResult<T>> {
    if (query === null || query === undefined || typeof query !== "object") {
      throw new TimestarError("query is required", 400, "INVALID_REQUEST");
    }

    const res = await this.coordinator.execute({
      method: "POST",
      path: docPath(ns, collection, "delete"),
      body: JSON.stringify({ query }),
      headers: JSON_HEADERS,
      idempotent: options.retryNonIdempotent !== false,
      retryNonIdempotent: options.retryNonIdempotent,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
    });
    return parseJsonBody<DocWriteResult<T>>(res);
  }

  async indexes(
    ns: string,
    collection: string,
    options: RequestOptions = {},
  ): Promise<DocIndexesResponse> {
    const res = await this.coordinator.execute({
      method: "GET",
      path: docPath(ns, collection, "indexes"),
      headers: ACCEPT_JSON_HEADERS,
      idempotent: true,
      timeoutMs: options.timeoutMs,
      maxWaitMs: options.maxWaitMs,
      retry: options.retry,
      signal: options.signal,
    });
    return parseJsonBody<DocIndexesResponse>(res);
  }

  subscribe<T = DocDocument>(
    ns: string,
    collection: string,
    options?: DocSubscribeOptions,
  ): AsyncGenerator<DocChangeStreamEvent<T>, void, undefined> {
    validateNamespaceAndCollection(ns, collection);
    return subscribeDocDbStream<T>(this.transport, this.coordinator, ns, collection, options);
  }

  watch<T = DocDocument>(
    ns: string,
    collection: string,
    options?: DocWatchOptions<T>,
  ): Promise<AsyncIterableIterator<DocChangeStreamEvent<T>>> {
    validateNamespaceAndCollection(ns, collection);
    return this.hub.watch<T>(ns, collection, options);
  }

  close(): void {
    this.hub.close();
  }
}
