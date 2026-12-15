import type * as http from "http";
import { StringDecoder } from "string_decoder";
import { TimestarError } from "./errors";
import { parseRetryAfterMs, RecoveryCoordinator } from "./recovery";
import { HttpTransport, TransportError } from "./transport";
import type {
  DocChangeEvent,
  DocChangeStreamEvent,
  DocDocument,
  DocSubscribeOptions,
  DocWatchOptions,
} from "./types";

const DEFAULT_HEARTBEAT_TIMEOUT_MS = 60_000;
const DEFAULT_MAX_QUEUED_EVENTS = 1_000;
const DEFAULT_MAX_QUEUED_BYTES = 4 * 1024 * 1024;
const DEFAULT_MAX_RECONNECT_DELAY_MS = 5_000;
const MIN_RETRY_AFTER_MS = 100;
const RESYNC_EVENT: DocChangeStreamEvent<never> = Object.freeze({ type: "resync" });

/** Split SSE buffer on \r\n, \n, or bare \r while keeping any trailing \r buffered for a split \r\n. */
function splitSseLines(buffer: string): { lines: string[]; rest: string } {
  const lines: string[] = [];
  let start = 0;
  for (let i = 0; i < buffer.length; i++) {
    const ch = buffer.charCodeAt(i);
    if (ch === 10 /* \n */) {
      lines.push(buffer.slice(start, i));
      start = i + 1;
    } else if (ch === 13 /* \r */) {
      if (i + 1 === buffer.length) {
        // Might be the first half of \r\n across TCP chunks; keep buffered.
        break;
      }
      lines.push(buffer.slice(start, i));
      if (buffer.charCodeAt(i + 1) === 10) i++;
      start = i + 1;
    }
  }
  return { lines, rest: buffer.slice(start) };
}

function encodeDocPath(ns: string, collection: string): string {
  return `/docdb/${encodeURIComponent(ns)}/${encodeURIComponent(collection)}/subscribe`;
}

function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  if (signal?.aborted) {
    return Promise.reject(new TimestarError("Subscription aborted", 0, "ABORTED", { cause: signal.reason }));
  }
  return new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(new TimestarError("Subscription aborted", 0, "ABORTED", { cause: signal?.reason }));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

async function readAllBody(stream: http.IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) {
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString("utf-8");
}

async function waitForRecoveryOrAbort(
  coordinator: RecoveryCoordinator,
  signal?: AbortSignal,
): Promise<boolean> {
  try {
    await coordinator.waitUntilReadyIndefinite(signal);
    return !signal?.aborted;
  } catch (err) {
    if (signal?.aborted) return false;
    if (err instanceof TimestarError && (err.code === "ABORTED" || err.code === "CLIENT_CLOSED")) {
      return false;
    }
    throw err;
  }
}

function parseJsonError(status: number, bodyText: string): TimestarError {
  const retryable = status === 502 || status === 503 || status === 504;
  try {
    const parsed = JSON.parse(bodyText);
    const msg =
      typeof parsed.error === "string"
        ? parsed.error
        : typeof parsed.message === "string"
          ? parsed.message
          : bodyText;
    const code = typeof parsed.error_code === "string" ? parsed.error_code : undefined;
    return new TimestarError(msg || bodyText, status, code, { retryable });
  } catch {
    return new TimestarError(bodyText || `HTTP ${status}`, status, undefined, { retryable });
  }
}

/**
 * Low-level SSE subscription to `GET /docdb/{ns}/{collection}/subscribe`.
 *
 * Parses `event: resync`, `event: change`, `:heartbeat`, and `retry:` frames.
 * When `autoReconnect` is enabled (the default), disconnects, heartbeat
 * timeouts, and 502/503/504 responses wait on the shared `RecoveryCoordinator`
 * and automatically reconnect once TimeStar is healthy again.
 */
export async function* subscribeDocDbStream<T = DocDocument>(
  transport: HttpTransport,
  coordinator: RecoveryCoordinator,
  ns: string,
  collection: string,
  options: DocSubscribeOptions = {},
): AsyncGenerator<DocChangeStreamEvent<T>, void, undefined> {
  const path = encodeDocPath(ns, collection);
  const autoReconnect = options.autoReconnect !== false;
  const heartbeatTimeoutMs = options.heartbeatTimeoutMs ?? DEFAULT_HEARTBEAT_TIMEOUT_MS;
  const maxReconnectDelayMs = options.maxReconnectDelayMs ?? DEFAULT_MAX_RECONNECT_DELAY_MS;
  const signal = options.signal;

  let reconnectAttempt = 0;
  let consecutive503 = 0;
  let probedFor503 = false;
  let probedForGateway = false;
  let serverRetryMs: number | null = null;

  while (!signal?.aborted && !coordinator.isClosed()) {
    if (autoReconnect && coordinator.isRecovering()) {
      const ok = await waitForRecoveryOrAbort(coordinator, signal);
      if (!ok) return;
    }

    let opened: Awaited<ReturnType<HttpTransport["openStream"]>>;
    try {
      opened = await transport.openStream({
        method: "GET",
        path,
        headers: { Accept: "text/event-stream" },
        connectTimeoutMs: coordinator.config.connectTimeoutMs,
        signal,
      });
    } catch (err) {
      if (signal?.aborted || coordinator.isClosed()) return;
      if (err instanceof TransportError && err.kind === "aborted") return;
      if (!autoReconnect) {
        throw err instanceof TimestarError
          ? err
          : new TimestarError(err instanceof Error ? err.message : String(err), 0, "CONNECTION_ERROR", {
              cause: err,
              retryable: true,
            });
      }
      const reason = err instanceof Error ? err.message : String(err);
      reconnectAttempt++;
      options.onReconnect?.(reconnectAttempt, reason);
      coordinator.reportFailure(reason);
      const ok = await waitForRecoveryOrAbort(coordinator, signal);
      if (!ok) return;
      continue;
    }

    const { status, headers, stream, req } = opened;
    if (status >= 400) {
      const errBody = await readAllBody(stream).catch(() => "");
      req.destroy();
      const err = parseJsonError(status, errBody);
      const isTransient = status === 502 || status === 503 || status === 504;
      if (!autoReconnect || !isTransient) {
        throw err;
      }
      reconnectAttempt++;
      options.onReconnect?.(reconnectAttempt, err.message);
      if (status === 502 || status === 504) {
        consecutive503 = 0;
        if (!probedForGateway) {
          probedForGateway = true;
          coordinator.reportFailure(`HTTP ${status}`);
          const ok = await waitForRecoveryOrAbort(coordinator, signal);
          if (!ok) return;
        } else {
          const delayMs = Math.min(
            serverRetryMs ?? coordinator.config.initialBackoffMs * 2 ** Math.min(reconnectAttempt - 1, 6),
            maxReconnectDelayMs,
          );
          try {
            await coordinator.sleep(delayMs, signal);
          } catch {
            return;
          }
        }
      } else {
        const parsedRetryAfterMs = parseRetryAfterMs(headers["retry-after"]);
        if (parsedRetryAfterMs !== null) {
          consecutive503 = 0;
          try {
            await coordinator.sleep(Math.max(MIN_RETRY_AFTER_MS, parsedRetryAfterMs), signal);
          } catch {
            return;
          }
        } else {
          consecutive503++;
          if (consecutive503 >= 3 && !probedFor503) {
            probedFor503 = true;
            coordinator.reportFailure("HTTP 503 Service Unavailable");
            const ok = await waitForRecoveryOrAbort(coordinator, signal);
            if (!ok) return;
          } else {
            const delayMs = Math.min(
              serverRetryMs ?? coordinator.config.initialBackoffMs * 2 ** Math.min(reconnectAttempt - 1, 6),
              maxReconnectDelayMs,
            );
            try {
              await coordinator.sleep(delayMs, signal);
            } catch {
              return;
            }
          }
        }
      }
      continue;
    }

    // Connected! Reset reconnect counter and stream SSE frames until EOF/error/abort.
    reconnectAttempt = 0;
    consecutive503 = 0;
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
          // Destroy without an Error argument so an idle/suspended generator never
          // triggers an unhandled 'error' event crashing the process.
          stream.destroy();
          req.destroy();
        }, heartbeatTimeoutMs);
      }
    };

    const onAbort = () => {
      disarmHeartbeat();
      stream.destroy();
      req.destroy();
    };
    signal?.addEventListener("abort", onAbort, { once: true });

    let streamErr: unknown = null;
    try {
      armHeartbeat();
      const decoder = new StringDecoder("utf8");
      let buffer = "";
      let currentEvent = "";
      let currentData = "";

      for await (const rawChunk of stream) {
        armHeartbeat();
        buffer += decoder.write(rawChunk as Buffer);
        const { lines, rest } = splitSseLines(buffer);
        buffer = rest;

        for (const line of lines) {
          if (line.startsWith(":")) {
            // SSE comment (e.g. :heartbeat) — watchdog already reset on chunk receipt.
            continue;
          }
          if (line.startsWith("event:")) {
            currentEvent = line.slice(6).trim();
          } else if (line.startsWith("data:")) {
            const payload = line.slice(5);
            if (currentData.length > 0) currentData += "\n";
            currentData += payload.startsWith(" ") ? payload.slice(1) : payload;
          } else if (line.startsWith("retry:")) {
            const parsed = Number(line.slice(6).trim());
            if (Number.isFinite(parsed) && parsed > 0) {
              serverRetryMs = parsed;
            }
          } else if (line === "") {
            let toYield: DocChangeStreamEvent<T> | null = null;
            if (currentEvent === "resync") {
              toYield = { type: "resync" };
            } else if (currentEvent === "change" || currentEvent === "") {
              if (currentData) {
                try {
                  const parsed = JSON.parse(currentData);
                  if (parsed && parsed.resync === true) {
                    toYield = { type: "resync" };
                  } else if (parsed && typeof parsed.id === "string") {
                    toYield = { type: "change", event: parsed as DocChangeEvent<T> };
                  }
                } catch {
                  // Ignore malformed frames
                }
              }
            }
            currentEvent = "";
            currentData = "";
            if (toYield !== null) {
              // Pause heartbeat watchdog while caller processes yielded event so slow
              // consumer work (e.g. large resync query) does not trip false timeouts.
              disarmHeartbeat();
              yield toYield;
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
      req.destroy();
    }

    if (heartbeatExpired && !streamErr) {
      streamErr = new Error(`SSE heartbeat timeout after ${heartbeatTimeoutMs}ms`);
    }

    if (signal?.aborted || coordinator.isClosed()) return;

    if (!autoReconnect) {
      if (streamErr) {
        throw new TimestarError(
          streamErr instanceof Error ? streamErr.message : String(streamErr),
          0,
          heartbeatExpired ? "TIMEOUT" : "CONNECTION_ERROR",
          { cause: streamErr, retryable: true },
        );
      }
      return;
    }

    const reason =
      streamErr instanceof Error
        ? streamErr.message
        : "SSE stream closed by server";
    reconnectAttempt++;
    options.onReconnect?.(reconnectAttempt, reason);
    coordinator.reportFailure(reason);
    const ok = await waitForRecoveryOrAbort(coordinator, signal);
    if (!ok) return;
  }
}

// ============================================================================
// Multiplexed Per-Collection Change Hub (for iot-core GraphQL subscriptions)
// ============================================================================

type ListenerPush = (item: DocChangeStreamEvent<DocDocument>, approxBytes: number) => void;

interface WatcherHandle {
  push: ListenerPush;
  pinnedId: string | null;
  close: () => void;
  fail: (err: Error) => void;
}

interface ChannelEntry {
  key: string;
  ns: string;
  collection: string;
  count: number;
  connected: boolean;
  unpinned: Set<ListenerPush>;
  byId: Map<string, Set<ListenerPush>>;
  watchers: Set<WatcherHandle>;
  abort: AbortController;
  ready: Promise<void>;
  resolveReady: () => void;
  rejectReady: (err: Error) => void;
  readySettled: boolean;
  closed: boolean;
}

/**
 * Per-collection SSE multiplexer matching iot-core's `change_subscriptions.js`
 * semantics:
 *   - Maintains at most ONE upstream SSE connection per `(ns, collection)`.
 *   - Parses each incoming SSE JSON event once and dispatches in O(1) to
 *     `byId.get(event.id)` + `unpinned` watchers.
 *   - Bounds every watcher's queue by event count and approximate bytes,
 *     collapsing overflow into a single `{ type: "resync" }` event.
 *   - Closes the upstream SSE stream immediately when the last local watcher
 *     exits (`return()` / `throw()` / `signal` abort).
 *   - Survives ~2-minute TimeStar reboots seamlessly via `RecoveryCoordinator`
 *     and guarantees `{ type: "resync" }` on every reconnect.
 */
export class DocChangeHub {
  private readonly channels = new Map<string, ChannelEntry>();
  private closed = false;

  constructor(
    private readonly transport: HttpTransport,
    private readonly coordinator: RecoveryCoordinator,
  ) {}

  activeChannelCount(): number {
    return this.channels.size;
  }

  subscriberCount(ns: string, collection: string): number {
    return this.channels.get(this.channelKey(ns, collection))?.count ?? 0;
  }

  private channelKey(ns: string, collection: string): string {
    return `${encodeURIComponent(ns)}\0${encodeURIComponent(collection)}`;
  }

  private createReadyGate(): {
    ready: Promise<void>;
    resolveReady: () => void;
    rejectReady: (err: Error) => void;
  } {
    let resolveReady!: () => void;
    let rejectReady!: (err: Error) => void;
    const ready = new Promise<void>((res, rej) => {
      resolveReady = res;
      rejectReady = rej;
    });
    // Prevent unhandled rejection if caller aborts before awaiting `ready`
    ready.catch(() => {});
    return { ready, resolveReady, rejectReady };
  }

  private resetReady(entry: ChannelEntry): void {
    // Never overwrite an unsettled readiness gate — pending `watch()` callers are
    // awaiting it and would deadlock if its resolve/reject references were dropped.
    if (!entry.readySettled) return;
    const gate = this.createReadyGate();
    entry.ready = gate.ready;
    entry.resolveReady = gate.resolveReady;
    entry.rejectReady = gate.rejectReady;
    entry.readySettled = false;
  }

  private broadcastResync(entry: ChannelEntry): void {
    entry.unpinned.forEach((push) => push(RESYNC_EVENT, 0));
    entry.byId.forEach((set) => set.forEach((push) => push(RESYNC_EVENT, 0)));
  }

  private dispatchEvent(entry: ChannelEntry, event: DocChangeEvent<DocDocument>, approxBytes: number): void {
    const wrapped: DocChangeStreamEvent<DocDocument> = { type: "change", event };
    entry.unpinned.forEach((push) => push(wrapped, approxBytes));
    entry.byId.get(event.id)?.forEach((push) => push(wrapped, approxBytes));
  }

  private failChannel(entry: ChannelEntry, err: Error): void {
    if (this.channels.get(entry.key) === entry) {
      this.channels.delete(entry.key);
    }
    entry.closed = true;
    entry.connected = false;
    entry.abort.abort();
    if (!entry.readySettled) {
      entry.readySettled = true;
      entry.rejectReady(err);
    }
    for (const w of Array.from(entry.watchers)) {
      w.fail(err);
    }
  }

  private startUpstream(entry: ChannelEntry, heartbeatTimeoutMs: number): void {
    const path = encodeDocPath(entry.ns, entry.collection);
    const signal = entry.abort.signal;

    const run = async () => {
      let reconnectAttempt = 0;
      let consecutive503 = 0;
      let probedFor503 = false;
      let probedForGateway = false;
      let hasConnectedOnce = false;

      while (!signal.aborted && !entry.closed) {
        if (this.coordinator.isRecovering()) {
          const ok = await waitForRecoveryOrAbort(this.coordinator, signal);
          if (!ok || entry.closed) break;
        }

        let opened: Awaited<ReturnType<HttpTransport["openStream"]>>;
        try {
          opened = await this.transport.openStream({
            method: "GET",
            path,
            headers: { Accept: "text/event-stream" },
            connectTimeoutMs: this.coordinator.config.connectTimeoutMs,
            signal,
          });
        } catch (err) {
          if (signal.aborted || entry.closed) break;
          const reason = err instanceof Error ? err.message : String(err);
          reconnectAttempt++;
          this.coordinator.reportFailure(reason);
          const ok = await waitForRecoveryOrAbort(this.coordinator, signal);
          if (!ok || entry.closed) break;
          continue;
        }

        const { status, headers, stream, req } = opened;
        if (status >= 400) {
          const errBody = await readAllBody(stream).catch(() => "");
          req.destroy();
          const err = parseJsonError(status, errBody);
          const isTransient = status === 502 || status === 503 || status === 504;
          if (!isTransient) {
            this.failChannel(entry, err);
            return;
          }
          reconnectAttempt++;
          if (status === 502 || status === 504) {
            consecutive503 = 0;
            if (!probedForGateway) {
              probedForGateway = true;
              this.coordinator.reportFailure(`HTTP ${status}`);
              const ok = await waitForRecoveryOrAbort(this.coordinator, signal);
              if (!ok || entry.closed) break;
            } else {
              const delayMs = Math.min(
                this.coordinator.config.initialBackoffMs * 2 ** Math.min(reconnectAttempt - 1, 6),
                DEFAULT_MAX_RECONNECT_DELAY_MS,
              );
              await sleepAbortable(delayMs, signal).catch(() => {});
            }
          } else {
            const parsedRetryAfterMs = parseRetryAfterMs(headers["retry-after"]);
            if (parsedRetryAfterMs !== null) {
              consecutive503 = 0;
              await sleepAbortable(Math.max(MIN_RETRY_AFTER_MS, parsedRetryAfterMs), signal).catch(() => {});
            } else {
              consecutive503++;
              if (consecutive503 >= 3 && !probedFor503) {
                probedFor503 = true;
                this.coordinator.reportFailure("HTTP 503 Service Unavailable");
                const ok = await waitForRecoveryOrAbort(this.coordinator, signal);
                if (!ok || entry.closed) break;
              } else {
                const delayMs = Math.min(
                  this.coordinator.config.initialBackoffMs * 2 ** Math.min(reconnectAttempt - 1, 6),
                  DEFAULT_MAX_RECONNECT_DELAY_MS,
                );
                await sleepAbortable(delayMs, signal).catch(() => {});
              }
            }
          }
          continue;
        }

        reconnectAttempt = 0;
        consecutive503 = 0;
        probedFor503 = false;
        probedForGateway = false;
        const wasReconnect = hasConnectedOnce;
        hasConnectedOnce = true;

        const markStreamReady = () => {
          if (entry.readySettled) return;
          entry.connected = true;
          entry.readySettled = true;
          entry.resolveReady();
        };

        let heartbeatTimer: ReturnType<typeof setTimeout> | null = null;
        let heartbeatExpired = false;
        const armHeartbeat = () => {
          if (heartbeatTimer !== null) clearTimeout(heartbeatTimer);
          if (heartbeatTimeoutMs > 0 && Number.isFinite(heartbeatTimeoutMs)) {
            heartbeatTimer = setTimeout(() => {
              heartbeatExpired = true;
              stream.destroy();
              req.destroy();
            }, heartbeatTimeoutMs);
          }
        };
        const onAbort = () => {
          if (heartbeatTimer !== null) clearTimeout(heartbeatTimer);
          stream.destroy();
          req.destroy();
        };
        signal.addEventListener("abort", onAbort, { once: true });

        try {
          armHeartbeat();
          const decoder = new StringDecoder("utf8");
          let buffer = "";
          let currentEvent = "";
          let currentData = "";

          for await (const rawChunk of stream) {
            armHeartbeat();
            buffer += decoder.write(rawChunk as Buffer);
            const { lines, rest } = splitSseLines(buffer);
            buffer = rest;

            for (const line of lines) {
              if (line.startsWith(":")) {
                // If an idle server sends `:heartbeat` without an opening `event: resync`,
                // unblock pending watchers instead of hanging indefinitely.
                if (!entry.readySettled) {
                  if (wasReconnect) this.broadcastResync(entry);
                  markStreamReady();
                }
                continue;
              }
              if (line.startsWith("event:")) {
                currentEvent = line.slice(6).trim();
              } else if (line.startsWith("data:")) {
                const payload = line.slice(5);
                if (currentData.length > 0) currentData += "\n";
                currentData += payload.startsWith(" ") ? payload.slice(1) : payload;
              } else if (line === "") {
                if (currentEvent === "resync") {
                  // Broadcast before resolving `entry.ready`: existing watchers get
                  // resync, while new watchers awaiting `entry.ready` still hold their
                  // initial [RESYNC_EVENT] queue which deduplicates cleanly.
                  this.broadcastResync(entry);
                  markStreamReady();
                } else if (currentEvent === "change" || currentEvent === "") {
                  if (currentData) {
                    const approxBytes = currentData.length;
                    try {
                      const parsed = JSON.parse(currentData);
                      if (parsed && parsed.resync === true) {
                        this.broadcastResync(entry);
                        markStreamReady();
                      } else if (parsed && typeof parsed.id === "string") {
                        if (!entry.readySettled) {
                          if (wasReconnect) {
                            this.broadcastResync(entry);
                          }
                          markStreamReady();
                        }
                        this.dispatchEvent(entry, parsed as DocChangeEvent<DocDocument>, approxBytes);
                      }
                    } catch {
                      // Skip unparseable event
                    }
                  }
                }
                currentEvent = "";
                currentData = "";
              }
            }
          }
          decoder.end();
        } catch (err) {
          if (!signal.aborted && !entry.closed) {
            const reason = err instanceof Error ? err.message : String(err);
            this.coordinator.reportFailure(reason);
          }
        } finally {
          if (heartbeatTimer !== null) {
            clearTimeout(heartbeatTimer);
            heartbeatTimer = null;
          }
          signal.removeEventListener("abort", onAbort);
          stream.destroy();
          req.destroy();
        }

        entry.connected = false;
        if (signal.aborted || entry.closed) break;

        // Reset `entry.ready` (if already settled) so any new watcher joining during
        // reconnect waits until the upstream SSE stream actually re-establishes.
        this.resetReady(entry);

        // Server closed the SSE stream or heartbeat watchdog fired.
        this.coordinator.reportFailure(
          heartbeatExpired
            ? `SSE heartbeat timeout after ${heartbeatTimeoutMs}ms`
            : "DocumentDB change stream closed by server",
        );
        const ok = await waitForRecoveryOrAbort(this.coordinator, signal);
        if (!ok || entry.closed) break;
      }

      if (!entry.readySettled) {
        entry.readySettled = true;
        entry.rejectReady(new TimestarError("Subscription closed before connecting", 0, "ABORTED"));
      }
    };

    void run();
  }

  private acquire(
    ns: string,
    collection: string,
    handle: WatcherHandle,
    heartbeatTimeoutMs: number,
  ): ChannelEntry {
    const key = this.channelKey(ns, collection);
    let entry = this.channels.get(key);
    if (!entry) {
      const gate = this.createReadyGate();
      entry = {
        key,
        ns,
        collection,
        count: 0,
        connected: false,
        unpinned: new Set(),
        byId: new Map(),
        watchers: new Set(),
        abort: new AbortController(),
        ready: gate.ready,
        resolveReady: gate.resolveReady,
        rejectReady: gate.rejectReady,
        readySettled: false,
        closed: false,
      };
      this.channels.set(key, entry);
      this.startUpstream(entry, heartbeatTimeoutMs);
    }

    entry.count++;
    entry.watchers.add(handle);
    if (handle.pinnedId === null) {
      entry.unpinned.add(handle.push);
    } else {
      let set = entry.byId.get(handle.pinnedId);
      if (!set) {
        set = new Set();
        entry.byId.set(handle.pinnedId, set);
      }
      set.add(handle.push);
    }
    return entry;
  }

  private release(entry: ChannelEntry, handle: WatcherHandle): void {
    if (!entry.watchers.delete(handle)) return;
    if (handle.pinnedId === null) {
      entry.unpinned.delete(handle.push);
    } else {
      const set = entry.byId.get(handle.pinnedId);
      set?.delete(handle.push);
      if (set && set.size === 0) entry.byId.delete(handle.pinnedId);
    }
    entry.count--;
    if (entry.count <= 0 && this.channels.get(entry.key) === entry) {
      this.channels.delete(entry.key);
      entry.closed = true;
      entry.abort.abort();
    }
  }

  /**
   * Watch a collection through the shared per-collection SSE multiplexer.
   * Resolves once the upstream SSE connection is established; the iterator's
   * first yielded value is `{ type: "resync" }`, followed by matching change
   * events (and `{ type: "resync" }` again on reconnect or queue overflow).
   */
  async watch<T = DocDocument>(
    ns: string,
    collection: string,
    options: DocWatchOptions<T> = {},
  ): Promise<AsyncIterableIterator<DocChangeStreamEvent<T>>> {
    if (this.closed) {
      throw new TimestarError("Client closed", 0, "CLIENT_CLOSED");
    }
    if (options.signal?.aborted) {
      throw new TimestarError("Subscription aborted", 0, "ABORTED", { cause: options.signal.reason });
    }

    const pinnedId = options.pinnedId ?? null;
    const accepts = options.accepts as ((event: DocChangeEvent<DocDocument>) => boolean) | undefined;
    const maxQueuedEvents = options.maxQueuedEvents ?? DEFAULT_MAX_QUEUED_EVENTS;
    const maxQueuedBytes = options.maxQueuedBytes ?? DEFAULT_MAX_QUEUED_BYTES;
    const heartbeatTimeoutMs = options.heartbeatTimeoutMs ?? DEFAULT_HEARTBEAT_TIMEOUT_MS;

    type QueueEntry = { item: DocChangeStreamEvent<T>; bytes: number };
    type NextWaiter = {
      resolve: (result: IteratorResult<DocChangeStreamEvent<T>>) => void;
      reject: (err: Error) => void;
    };
    let queue: QueueEntry[] = [{ item: RESYNC_EVENT as DocChangeStreamEvent<T>, bytes: 0 }];
    let queuedBytes = 0;
    const nextWaiters: NextWaiter[] = [];
    let terminalError: Error | null = null;
    let closed = false;

    let entry!: ChannelEntry;
    const close = () => {
      if (closed) return;
      closed = true;
      queue = [];
      queuedBytes = 0;
      options.signal?.removeEventListener("abort", close);
      if (entry) {
        this.release(entry, handle);
      }
      while (nextWaiters.length > 0) {
        nextWaiters.shift()!.resolve({ value: undefined, done: true });
      }
    };

    const fail = (err: Error) => {
      if (closed) return;
      closed = true;
      queue = [];
      queuedBytes = 0;
      options.signal?.removeEventListener("abort", close);
      if (entry) {
        this.release(entry, handle);
      }
      if (nextWaiters.length > 0) {
        const first = nextWaiters.shift()!;
        first.reject(err);
        while (nextWaiters.length > 0) {
          nextWaiters.shift()!.resolve({ value: undefined, done: true });
        }
      } else {
        terminalError = err;
      }
    };

    const push: ListenerPush = (rawItem, approxBytes) => {
      if (closed) return;
      if (rawItem.type === "change" && accepts) {
        let accepted = false;
        try {
          accepted = accepts(rawItem.event);
        } catch (predicateErr) {
          fail(predicateErr instanceof Error ? predicateErr : new Error(String(predicateErr)));
          return;
        }
        if (!accepted) return;
      }
      const item = rawItem as DocChangeStreamEvent<T>;

      if (nextWaiters.length > 0) {
        nextWaiters.shift()!.resolve({ value: item, done: false });
        return;
      }

      if (item.type === "resync") {
        // Deduplicate & supersede stale buffered events
        queue = [{ item: RESYNC_EVENT as DocChangeStreamEvent<T>, bytes: 0 }];
        queuedBytes = 0;
        return;
      }

      if (queue.length >= maxQueuedEvents || queuedBytes + approxBytes > maxQueuedBytes) {
        queue = [{ item: RESYNC_EVENT as DocChangeStreamEvent<T>, bytes: 0 }];
        queuedBytes = 0;
        return;
      }

      queue.push({ item, bytes: approxBytes });
      queuedBytes += approxBytes;
    };

    const handle: WatcherHandle = { push, pinnedId, close, fail };
    entry = this.acquire(ns, collection, handle, heartbeatTimeoutMs);

    options.signal?.addEventListener("abort", close, { once: true });

    // Wait for the upstream SSE connection to establish (respecting caller's signal)
    try {
      await new Promise<void>((resolve, reject) => {
        if (entry.connected) {
          resolve();
          return;
        }
        const onSignalAbort = () => {
          reject(new TimestarError("Subscription aborted", 0, "ABORTED", { cause: options.signal?.reason }));
        };
        options.signal?.addEventListener("abort", onSignalAbort, { once: true });
        entry.ready.then(
          () => {
            options.signal?.removeEventListener("abort", onSignalAbort);
            resolve();
          },
          (err) => {
            options.signal?.removeEventListener("abort", onSignalAbort);
            reject(err);
          },
        );
      });
    } catch (err) {
      close();
      throw err;
    }

    const iterator: AsyncIterableIterator<DocChangeStreamEvent<T>> = {
      next(): Promise<IteratorResult<DocChangeStreamEvent<T>>> {
        if (queue.length > 0) {
          const next = queue.shift()!;
          queuedBytes = Math.max(0, queuedBytes - next.bytes);
          return Promise.resolve({ value: next.item, done: false });
        }
        if (terminalError !== null) {
          const err = terminalError;
          terminalError = null;
          return Promise.reject(err);
        }
        if (closed) {
          return Promise.resolve({ value: undefined, done: true });
        }
        return new Promise<IteratorResult<DocChangeStreamEvent<T>>>((resolve, reject) => {
          nextWaiters.push({ resolve, reject });
        });
      },
      return(): Promise<IteratorResult<DocChangeStreamEvent<T>>> {
        close();
        return Promise.resolve({ value: undefined, done: true });
      },
      throw(err?: unknown): Promise<IteratorResult<DocChangeStreamEvent<T>>> {
        close();
        return Promise.reject(err);
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };

    return iterator;
  }

  close(): void {
    this.closed = true;
    const entries = Array.from(this.channels.values());
    this.channels.clear();
    for (const entry of entries) {
      entry.closed = true;
      entry.connected = false;
      entry.abort.abort();
      if (!entry.readySettled) {
        entry.readySettled = true;
        entry.rejectReady(new TimestarError("Client closed", 0, "CLIENT_CLOSED"));
      }
      for (const w of Array.from(entry.watchers)) {
        w.close();
      }
    }
  }
}
