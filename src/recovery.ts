import { TimestarError } from "./errors";
import { HttpResponse, HttpTransport, SendRequestOptions, TransportError } from "./transport";

export type RecoveryState = "healthy" | "recovering";

export interface RecoveryStateEvent {
  state: RecoveryState;
  previousState: RecoveryState;
  reason?: string;
  downtimeMs?: number;
  queuedRequests: number;
}

export interface RetryEvent {
  method: string;
  path: string;
  attempt: number;
  delayMs: number;
  reason: string;
  statusCode?: number;
}

export interface RetryOptions {
  /** Enable reboot wait-and-retry and congestion retries. Default: true. */
  enabled?: boolean;
  /**
   * Total wall-clock wait budget across server reboots and retries (ms).
   * Default: 180_000 (3 minutes — covers ~2-minute AWS TimeStar reboots).
   */
  maxWaitMs?: number;
  /** Per-attempt TCP connect timeout (ms) so dead task IPs fail fast. Default: 5_000. */
  connectTimeoutMs?: number;
  /** Initial backoff between recovery health probes / retries (ms). Default: 500. */
  initialBackoffMs?: number;
  /** Maximum backoff between recovery health probes / retries (ms). Default: 3_000. */
  maxBackoffMs?: number;
  /** Timeout for each single-flight GET /health probe during recovery (ms). Default: 3_000. */
  healthProbeTimeoutMs?: number;
  /** Maximum concurrent requests allowed to wait while recovering. Default: 1_000. */
  maxQueuedRequests?: number;
  /** Max queued waiters released concurrently after recovery (anti-thundering-herd). Default: 16. */
  recoveryConcurrency?: number;
  /** Retry idempotent operations on per-attempt request timeout. Default: true. */
  retryOnTimeout?: boolean;
  /** Observability callback fired on healthy <-> recovering transitions. */
  onStateChange?: (event: RecoveryStateEvent) => void;
  /** Observability callback fired before each retry wait. */
  onRetry?: (event: RetryEvent) => void;
}

export interface ResolvedRetryConfig {
  enabled: boolean;
  maxWaitMs: number;
  connectTimeoutMs: number;
  initialBackoffMs: number;
  maxBackoffMs: number;
  healthProbeTimeoutMs: number;
  maxQueuedRequests: number;
  recoveryConcurrency: number;
  retryOnTimeout: boolean;
  onStateChange?: (event: RecoveryStateEvent) => void;
  onRetry?: (event: RetryEvent) => void;
}

function finiteOr(value: number | undefined, fallback: number, min: number): number {
  if (value === undefined || !Number.isFinite(value)) return fallback;
  return Math.max(min, value);
}

export function resolveRetryConfig(
  retry: RetryOptions | undefined,
  legacyMaxRetryDelayMs: number | undefined,
): ResolvedRetryConfig {
  // Backward compatibility: if the caller passed legacy `maxRetryDelayMs` without
  // specifying `retry.maxWaitMs`, honor it directly (e.g. `maxRetryDelayMs: 0` disables retries).
  const rawMaxWait =
    retry?.maxWaitMs !== undefined
      ? retry.maxWaitMs
      : legacyMaxRetryDelayMs !== undefined
        ? legacyMaxRetryDelayMs
        : 180_000;
  const maxWaitMs =
    Number.isNaN(rawMaxWait) ? 180_000 : rawMaxWait === Infinity ? Infinity : Math.max(0, rawMaxWait);
  const initialBackoffMs = finiteOr(retry?.initialBackoffMs, 500, 10);
  const maxBackoffMs = Math.max(initialBackoffMs, finiteOr(retry?.maxBackoffMs, 3_000, 10));

  return {
    enabled: retry?.enabled ?? maxWaitMs > 0,
    maxWaitMs,
    connectTimeoutMs: finiteOr(retry?.connectTimeoutMs, 5_000, 100),
    initialBackoffMs,
    maxBackoffMs,
    healthProbeTimeoutMs: finiteOr(retry?.healthProbeTimeoutMs, 3_000, 100),
    maxQueuedRequests: finiteOr(retry?.maxQueuedRequests, 1_000, 0),
    recoveryConcurrency: Math.floor(finiteOr(retry?.recoveryConcurrency, 16, 1)),
    retryOnTimeout: retry?.retryOnTimeout ?? true,
    onStateChange: retry?.onStateChange,
    onRetry: retry?.onRetry,
  };
}

export interface ExecuteRequestOptions {
  method: string;
  path: string;
  body?: Buffer | Uint8Array | string | null;
  headers?: Record<string, string>;
  /** True when the server-side operation is safe to repeat after an ambiguous mid-flight drop. */
  idempotent: boolean;
  /** Explicitly permit retrying a non-idempotent operation even after bytes were transmitted. */
  retryNonIdempotent?: boolean;
  /** Per-attempt timeout override (ms). */
  timeoutMs?: number;
  /** Total wait/retry budget override (ms). */
  maxWaitMs?: number;
  /** Disable retries for this single call when false. */
  retry?: boolean;
  /** Caller cancellation signal (aborts both in-flight I/O and reboot waits immediately). */
  signal?: AbortSignal;
  /** Invoked per response chunk (e.g., byte budget accounting). */
  onBytes?: (byteLength: number) => void;
}

interface Waiter {
  resolve: () => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout> | null;
  signal?: AbortSignal;
  onAbort?: () => void;
}

const CONGESTION_BACKOFF_CAP_MS = 8_000;
const MAX_TIMEOUT_MS = 2_147_483_647;
const MIN_RETRY_AFTER_MS = 100;

function scheduleDeadlineTimer(deadlineMs: number, onExpire: () => void): { cancel: () => void } {
  if (!Number.isFinite(deadlineMs)) {
    return { cancel: () => {} };
  }
  let timer: ReturnType<typeof setTimeout> | null = null;
  let cancelled = false;
  const arm = (allowSync: boolean) => {
    if (cancelled) return;
    const rem = deadlineMs - Date.now();
    if (rem <= 0) {
      if (allowSync) {
        onExpire();
      } else {
        // Never invoke onExpire synchronously during initial setup before the caller
        // finishes registering the waiter and AbortSignal listener.
        timer = setTimeout(() => {
          timer = null;
          if (!cancelled) onExpire();
        }, 0);
      }
      return;
    }
    const step = Math.min(rem, MAX_TIMEOUT_MS);
    timer = setTimeout(() => {
      timer = null;
      if (cancelled) return;
      if (Date.now() >= deadlineMs) {
        onExpire();
      } else {
        arm(true);
      }
    }, step);
  };
  arm(false);
  return {
    cancel: () => {
      cancelled = true;
      if (timer !== null) {
        clearTimeout(timer);
        timer = null;
      }
    },
  };
}

export function parseRetryAfterMs(header: string | undefined): number | null {
  if (!header) return null;
  const trimmed = header.trim();
  if (/^\d+$/.test(trimmed)) return Number(trimmed) * 1000;
  const date = Date.parse(trimmed);
  if (!Number.isNaN(date)) return Math.max(0, date - Date.now());
  return null;
}

function jitteredDelay(baseMs: number, capMs: number, attempt: number): number {
  const raw = Math.min(baseMs * 2 ** Math.min(attempt, 10), capMs);
  // ±15% jitter so independent processes don't align their probes
  const factor = 0.85 + Math.random() * 0.3;
  return Math.max(1, Math.round(raw * factor));
}

function mapTransportError(err: TransportError): TimestarError {
  if (err.kind === "aborted") {
    if (err.sysCode === "CLIENT_CLOSED") {
      return new TimestarError("Client closed", 0, "CLIENT_CLOSED", { cause: err });
    }
    return new TimestarError("Request aborted", 0, "ABORTED", { cause: err });
  }
  if (err.kind === "timeout" || err.kind === "connect_timeout") {
    return new TimestarError(err.message || "Request timeout", 0, "TIMEOUT", {
      cause: err,
      retryable: true,
    });
  }
  return new TimestarError(err.message, 0, "CONNECTION_ERROR", {
    cause: err,
    retryable: true,
  });
}

/**
 * Shared client-wide recovery gate & retry engine.
 *
 * When TimeStar reboots (e.g. ~2 minutes on AWS ECS/EC2), the first request
 * that observes a transport failure transitions the coordinator into
 * `recovering`, flushes stale keep-alive sockets via `transport.destroyPool()`,
 * and launches ONE single-flight `/health` probe loop. All concurrent and
 * incoming requests queue cleanly up to their deadline (`maxWaitMs`, default
 * 180s) instead of hammering the dead host. Once `/health` returns 200, queued
 * waiters are released through a paced concurrency semaphore to prevent a
 * thundering herd on the freshly restarted server.
 */
export class RecoveryCoordinator {
  private state: RecoveryState = "healthy";
  private recoveringSinceMs = 0;
  private probeActive = false;
  private probeGeneration = 0;
  private probeAbort: AbortController | null = null;
  private probeTimer: ReturnType<typeof setTimeout> | null = null;
  private probeSleepResolve: (() => void) | null = null;
  private waiters: Array<{
    resolve: () => void;
    reject: (err: Error) => void;
    cancelTimer: () => void;
    signal?: AbortSignal;
    onAbort?: () => void;
  }> = [];
  private indefiniteWaiters: Waiter[] = [];
  private readonly closeAbort = new AbortController();
  private activeHealthCheck: Promise<boolean> | null = null;
  private closed = false;

  // Paced recovery release semaphore (active while draining post-recovery burst)
  private pacingActive = false;
  private pacingInFlight = 0;
  private pacingQueue: Array<{
    resolve: (release: () => void) => void;
    reject: (err: Error) => void;
    cancelTimer: () => void;
    signal?: AbortSignal;
    onAbort?: () => void;
  }> = [];

  constructor(
    private readonly transport: HttpTransport,
    private readonly defaultRequestTimeoutMs: number,
    public readonly config: ResolvedRetryConfig,
  ) {}

  getState(): RecoveryState {
    return this.state;
  }

  getQueuedCount(): number {
    return this.waiters.length + this.pacingQueue.length;
  }

  isRecovering(): boolean {
    return this.state === "recovering";
  }

  isClosed(): boolean {
    return this.closed;
  }

  /**
   * Abortable sleep cancelled immediately by either the caller's AbortSignal or
   * `coordinator.close()` (rejecting with `CLIENT_CLOSED`).
   */
  sleep(ms: number, signal?: AbortSignal): Promise<void> {
    if (this.closed) {
      return Promise.reject(new TimestarError("Client closed", 0, "CLIENT_CLOSED"));
    }
    if (signal?.aborted) {
      return Promise.reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal.reason }));
    }
    if (ms <= 0) return Promise.resolve();

    const closeSignal = this.closeAbort.signal;
    return new Promise<void>((resolve, reject) => {
      let settled = false;
      let timer: ReturnType<typeof setTimeout> | null = null;
      const cleanup = () => {
        if (timer !== null) {
          clearTimeout(timer);
          timer = null;
        }
        signal?.removeEventListener("abort", onAbort);
        closeSignal.removeEventListener("abort", onClose);
      };
      const onAbort = () => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal?.reason }));
      };
      const onClose = () => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(new TimestarError("Client closed", 0, "CLIENT_CLOSED"));
      };
      timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve();
      }, Math.min(ms, MAX_TIMEOUT_MS));
      signal?.addEventListener("abort", onAbort, { once: true });
      closeSignal.addEventListener("abort", onClose, { once: true });
    });
  }

  /**
   * Transition into `recovering` (if not already), flush stale sockets so DNS
   * is re-resolved, and ensure the single-flight `/health` prober is running.
   */
  reportFailure(reason: string): void {
    if (this.closed) return;
    if (this.state === "recovering") return;

    this.state = "recovering";
    this.recoveringSinceMs = Date.now();
    this.pacingActive = false;
    this.transport.destroyPool();

    // Pause any post-recovery pacing waiters and wake them with a no-op release so
    // they immediately re-check `state === "recovering"` and park in `waiters`.
    const paused = this.pacingQueue.splice(0, this.pacingQueue.length);
    for (const w of paused) {
      w.cancelTimer();
      if (w.signal && w.onAbort) {
        w.signal.removeEventListener("abort", w.onAbort);
      }
      w.resolve(() => {});
    }

    this.emitStateChange("recovering", "healthy", reason);
    this.startHealthProbeLoop();
  }

  /**
   * Wait until the server is healthy again, or reject if the deadline expires,
   * the caller's AbortSignal fires, the queue is full, or the client closes.
   */
  waitUntilReady(deadlineMs: number, signal?: AbortSignal): Promise<void> {
    if (this.closed) {
      return Promise.reject(new TimestarError("Client closed", 0, "CLIENT_CLOSED"));
    }
    if (signal?.aborted) {
      return Promise.reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal.reason }));
    }
    if (this.state === "healthy") {
      return Promise.resolve();
    }
    const remainingMs = deadlineMs - Date.now();
    if (remainingMs <= 0) {
      return Promise.reject(
        new TimestarError("Server unavailable: retry wait budget exceeded", 0, "SERVER_UNAVAILABLE", {
          retryable: true,
        }),
      );
    }
    if (this.waiters.length + this.pacingQueue.length >= this.config.maxQueuedRequests) {
      return Promise.reject(
        new TimestarError(
          `Recovery wait queue full (${this.config.maxQueuedRequests} queued requests)`,
          0,
          "QUEUE_FULL",
          { retryable: true },
        ),
      );
    }

    return new Promise<void>((resolve, reject) => {
      let settled = false;
      let timerHandle: { cancel: () => void } = { cancel: () => {} };
      const waiter = {
        resolve: () => {
          if (settled) return;
          settled = true;
          resolve();
        },
        reject: (err: Error) => {
          if (settled) return;
          settled = true;
          reject(err);
        },
        cancelTimer: () => timerHandle.cancel(),
        signal,
        onAbort: undefined as (() => void) | undefined,
      };
      const remove = (): boolean => {
        if (settled) return false;
        settled = true;
        const idx = this.waiters.indexOf(waiter);
        if (idx >= 0) this.waiters.splice(idx, 1);
        timerHandle.cancel();
        if (waiter.signal && waiter.onAbort) {
          waiter.signal.removeEventListener("abort", waiter.onAbort);
        }
        return true;
      };

      if (signal) {
        waiter.onAbort = () => {
          if (remove()) {
            reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal.reason }));
          }
        };
        signal.addEventListener("abort", waiter.onAbort, { once: true });
      }

      this.waiters.push(waiter);
      timerHandle = scheduleDeadlineTimer(deadlineMs, () => {
        if (remove()) {
          reject(
            new TimestarError("Server unavailable: retry wait budget exceeded", 0, "SERVER_UNAVAILABLE", {
              retryable: true,
            }),
          );
        }
      });
    });
  }

  /**
   * Wait until the server is healthy (used by SSE subscribers that want to
   * reconnect indefinitely until their AbortSignal fires or client closes).
   * Stored separately from HTTP `waiters` so SSE subscribers do not consume
   * `maxQueuedRequests` or skew post-recovery HTTP pacing.
   */
  waitUntilReadyIndefinite(signal?: AbortSignal): Promise<void> {
    if (this.closed) {
      return Promise.reject(new TimestarError("Client closed", 0, "CLIENT_CLOSED"));
    }
    if (signal?.aborted) {
      return Promise.reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal.reason }));
    }
    if (this.state === "healthy") {
      return Promise.resolve();
    }

    return new Promise<void>((resolve, reject) => {
      const waiter: Waiter = { resolve, reject, timer: null, signal };
      const remove = () => {
        const idx = this.indefiniteWaiters.indexOf(waiter);
        if (idx >= 0) this.indefiniteWaiters.splice(idx, 1);
        if (waiter.signal && waiter.onAbort) {
          waiter.signal.removeEventListener("abort", waiter.onAbort);
        }
      };
      if (signal) {
        waiter.onAbort = () => {
          remove();
          reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal.reason }));
        };
        signal.addEventListener("abort", waiter.onAbort, { once: true });
      }
      this.indefiniteWaiters.push(waiter);
    });
  }

  private acquireRecoverySlot(deadlineMs: number, signal?: AbortSignal): Promise<() => void> {
    if (!this.pacingActive || this.state !== "healthy") {
      return Promise.resolve(() => {});
    }
    if (this.pacingInFlight < this.config.recoveryConcurrency) {
      this.pacingInFlight++;
      return Promise.resolve(() => this.releaseRecoverySlot());
    }
    if (signal?.aborted) {
      return Promise.reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal.reason }));
    }
    const remainingMs = deadlineMs - Date.now();
    if (remainingMs <= 0) {
      return Promise.reject(
        new TimestarError("Server unavailable: retry wait budget exceeded", 0, "SERVER_UNAVAILABLE", {
          retryable: true,
        }),
      );
    }
    if (this.waiters.length + this.pacingQueue.length >= this.config.maxQueuedRequests) {
      return Promise.reject(
        new TimestarError(
          `Recovery wait queue full (${this.config.maxQueuedRequests} queued requests)`,
          0,
          "QUEUE_FULL",
          { retryable: true },
        ),
      );
    }

    return new Promise<() => void>((resolve, reject) => {
      let settled = false;
      let timerHandle: { cancel: () => void } = { cancel: () => {} };
      const waiter = {
        resolve: (release: () => void) => {
          if (settled) {
            release();
            return;
          }
          settled = true;
          resolve(release);
        },
        reject: (err: Error) => {
          if (settled) return;
          settled = true;
          reject(err);
        },
        cancelTimer: () => timerHandle.cancel(),
        signal,
        onAbort: undefined as (() => void) | undefined,
      };
      const remove = (): boolean => {
        if (settled) return false;
        settled = true;
        const idx = this.pacingQueue.indexOf(waiter);
        if (idx >= 0) this.pacingQueue.splice(idx, 1);
        timerHandle.cancel();
        if (waiter.signal && waiter.onAbort) {
          waiter.signal.removeEventListener("abort", waiter.onAbort);
        }
        return true;
      };

      if (signal) {
        waiter.onAbort = () => {
          if (remove()) {
            reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal.reason }));
          }
        };
        signal.addEventListener("abort", waiter.onAbort, { once: true });
      }

      this.pacingQueue.push(waiter);
      timerHandle = scheduleDeadlineTimer(deadlineMs, () => {
        if (remove()) {
          reject(
            new TimestarError("Server unavailable: retry wait budget exceeded", 0, "SERVER_UNAVAILABLE", {
              retryable: true,
            }),
          );
        }
      });
    });
  }

  private releaseRecoverySlot(): void {
    this.pacingInFlight = Math.max(0, this.pacingInFlight - 1);
    while (
      this.state === "healthy" &&
      this.pacingActive &&
      this.pacingQueue.length > 0 &&
      this.pacingInFlight < this.config.recoveryConcurrency
    ) {
      const next = this.pacingQueue.shift()!;
      next.cancelTimer();
      if (next.signal && next.onAbort) {
        next.signal.removeEventListener("abort", next.onAbort);
      }
      this.pacingInFlight++;
      next.resolve(() => this.releaseRecoverySlot());
    }
    if (this.pacingQueue.length === 0 && this.pacingInFlight === 0) {
      this.pacingActive = false;
    }
  }

  private startHealthProbeLoop(): void {
    if (this.probeActive || this.closed) return;
    this.probeActive = true;
    const gen = ++this.probeGeneration;

    const run = async () => {
      let attempt = 0;
      while (!this.closed && this.state === "recovering" && gen === this.probeGeneration) {
        const delayMs = jitteredDelay(
          this.config.initialBackoffMs,
          this.config.maxBackoffMs,
          attempt,
        );
        attempt++;

        await new Promise<void>((resolve) => {
          this.probeSleepResolve = resolve;
          this.probeTimer = setTimeout(() => {
            this.probeTimer = null;
            this.probeSleepResolve = null;
            resolve();
          }, delayMs);
        });
        if (this.closed || this.state !== "recovering" || gen !== this.probeGeneration) break;

        this.probeAbort = new AbortController();
        try {
          const res = await this.transport.sendOnce({
            method: "GET",
            path: "/health",
            timeoutMs: this.config.healthProbeTimeoutMs,
            connectTimeoutMs: Math.min(this.config.connectTimeoutMs, this.config.healthProbeTimeoutMs),
            signal: this.probeAbort.signal,
            usePool: false,
          });
          if (res.status === 200 && gen === this.probeGeneration) {
            this.markRecovered();
            return;
          }
        } catch {
          // Server still down; continue probing with capped backoff.
        } finally {
          this.probeAbort = null;
        }
      }
      if (gen === this.probeGeneration) {
        this.probeActive = false;
      }
    };

    void run().finally(() => {
      if (gen === this.probeGeneration) {
        this.probeActive = false;
      }
    });
  }

  private markRecovered(): void {
    if (this.state !== "recovering") return;
    const downtimeMs = Date.now() - this.recoveringSinceMs;
    const queuedCount = this.waiters.length;
    this.state = "healthy";
    this.probeGeneration++;
    this.probeActive = false;

    if (queuedCount > this.config.recoveryConcurrency) {
      this.pacingActive = true;
    }

    const toWake = this.waiters.splice(0, this.waiters.length);
    for (const w of toWake) {
      w.cancelTimer();
      if (w.signal && w.onAbort) {
        w.signal.removeEventListener("abort", w.onAbort);
      }
      w.resolve();
    }
    const toWakeIndef = this.indefiniteWaiters.splice(0, this.indefiniteWaiters.length);
    for (const w of toWakeIndef) {
      if (w.signal && w.onAbort) {
        w.signal.removeEventListener("abort", w.onAbort);
      }
      w.resolve();
    }

    this.emitStateChange("healthy", "recovering", undefined, downtimeMs, queuedCount);
  }

  /**
   * Single-flight quick /health probe shared across concurrent timeouts, bound to
   * `closeAbort` (so one caller's AbortSignal cannot cancel another's probe) and
   * raced per-caller against `deadlineMs` and `signal`.
   */
  private quickHealthCheck(deadlineMs: number, signal?: AbortSignal): Promise<boolean> {
    if (this.closed) {
      return Promise.reject(new TimestarError("Client closed", 0, "CLIENT_CLOSED"));
    }
    if (signal?.aborted) {
      return Promise.reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal.reason }));
    }
    if (!this.activeHealthCheck) {
      const probe = this.transport
        .sendOnce({
          method: "GET",
          path: "/health",
          timeoutMs: this.config.healthProbeTimeoutMs,
          connectTimeoutMs: Math.min(this.config.connectTimeoutMs, this.config.healthProbeTimeoutMs),
          signal: this.closeAbort.signal,
          usePool: false,
        })
        .then((res) => res.status === 200)
        .catch(() => false)
        .finally(() => {
          if (this.activeHealthCheck === probe) {
            this.activeHealthCheck = null;
          }
        });
      this.activeHealthCheck = probe;
    }
    const probePromise = this.activeHealthCheck;
    return new Promise<boolean>((resolve, reject) => {
      let done = false;
      let deadlineHandle: { cancel: () => void } = { cancel: () => {} };
      const closeSignal = this.closeAbort.signal;
      const cleanup = () => {
        deadlineHandle.cancel();
        signal?.removeEventListener("abort", onAbort);
        closeSignal.removeEventListener("abort", onClose);
      };
      const onAbort = () => {
        if (done) return;
        done = true;
        cleanup();
        reject(new TimestarError("Request aborted", 0, "ABORTED", { cause: signal?.reason }));
      };
      const onClose = () => {
        if (done) return;
        done = true;
        cleanup();
        reject(new TimestarError("Client closed", 0, "CLIENT_CLOSED"));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      closeSignal.addEventListener("abort", onClose, { once: true });
      deadlineHandle = scheduleDeadlineTimer(deadlineMs, () => {
        if (done) return;
        done = true;
        cleanup();
        // Deadline expired while probing -> treat as healthy=false caller timeout below
        resolve(false);
      });
      probePromise.then((ok) => {
        if (done) return;
        done = true;
        cleanup();
        if (this.closed) {
          reject(new TimestarError("Client closed", 0, "CLIENT_CLOSED"));
        } else {
          resolve(ok);
        }
      });
    });
  }

  private emitStateChange(
    state: RecoveryState,
    previousState: RecoveryState,
    reason?: string,
    downtimeMs?: number,
    queuedRequests = this.getQueuedCount(),
  ): void {
    if (!this.config.onStateChange) return;
    try {
      this.config.onStateChange({ state, previousState, reason, downtimeMs, queuedRequests });
    } catch {
      // Never let user telemetry callbacks break client state transitions.
    }
  }

  emitRetry(event: RetryEvent): void {
    if (!this.config.onRetry) return;
    try {
      this.config.onRetry(event);
    } catch {
      // Ignore callback errors.
    }
  }

  /**
   * Execute an HTTP request through the recovery coordinator with reboot wait,
   * congestion Retry-After handling, and pre-send vs. post-send idempotency rules.
   */
  async execute(opts: ExecuteRequestOptions): Promise<HttpResponse> {
    const rawMaxWait = opts.maxWaitMs ?? this.config.maxWaitMs;
    const maxWaitMs = Number.isNaN(rawMaxWait) ? this.config.maxWaitMs : Math.max(0, rawMaxWait);
    const retryEnabled = (opts.retry ?? this.config.enabled) && maxWaitMs > 0;
    const requestTimeoutMs = opts.timeoutMs ?? this.defaultRequestTimeoutMs;
    const startTime = Date.now();
    const deadline = Number.isFinite(maxWaitMs) ? startTime + maxWaitMs : Infinity;
    let congestionWaitedMs = 0;
    let consecutiveNoHeader503 = 0;
    let probedFor503 = false;
    let probedForGateway = false;
    let gatewayRetries = 0;
    let lastRetryableResponse: HttpResponse | null = null;
    let lastRetryableError: TimestarError | null = null;

    for (let attempt = 0; ; attempt++) {
      if (opts.signal?.aborted) {
        throw new TimestarError("Request aborted", 0, "ABORTED", { cause: opts.signal.reason });
      }

      if (retryEnabled && this.state === "recovering") {
        try {
          await this.waitUntilReady(deadline, opts.signal);
        } catch (waitErr) {
          if (waitErr instanceof TimestarError && waitErr.code === "SERVER_UNAVAILABLE" && lastRetryableResponse) {
            return lastRetryableResponse;
          }
          throw waitErr;
        }
      }

      let releaseSlot: () => void = () => {};
      if (retryEnabled) {
        try {
          releaseSlot = await this.acquireRecoverySlot(deadline, opts.signal);
        } catch (slotErr) {
          if (slotErr instanceof TimestarError && slotErr.code === "SERVER_UNAVAILABLE" && lastRetryableResponse) {
            return lastRetryableResponse;
          }
          throw slotErr;
        }
      }

      // Guard against a double-failure that transitioned back to `recovering`
      // while we were waiting for a pacing slot.
      if (retryEnabled && this.state === "recovering") {
        releaseSlot();
        continue;
      }

      // Do not launch a doomed micro-timeout retry after the wait budget has already elapsed.
      if (attempt > 0 && Date.now() >= deadline) {
        releaseSlot();
        if (lastRetryableResponse) return lastRetryableResponse;
        if (lastRetryableError) throw lastRetryableError;
        throw new TimestarError("Server unavailable: retry wait budget exceeded", 0, "SERVER_UNAVAILABLE", {
          retryable: true,
        });
      }

      let attemptBytes = 0;
      const wrappedOnBytes = opts.onBytes
        ? (byteLength: number) => {
            attemptBytes += byteLength;
            opts.onBytes!(byteLength);
          }
        : undefined;
      const refundAttemptBytes = () => {
        if (opts.onBytes && attemptBytes > 0) {
          const toRefund = attemptBytes;
          attemptBytes = 0;
          try {
            opts.onBytes(-toRefund);
          } catch {
            // Never mask transport/retry control flow on refund
          }
        }
      };

      let res: HttpResponse;
      try {
        const remainingMs = Number.isFinite(deadline) ? Math.max(100, deadline - Date.now()) : requestTimeoutMs;
        const attemptTimeoutMs =
          attempt === 0 || !retryEnabled
            ? requestTimeoutMs
            : requestTimeoutMs > 0 && Number.isFinite(deadline)
              ? Math.min(requestTimeoutMs, remainingMs)
              : requestTimeoutMs > 0
                ? requestTimeoutMs
                : Number.isFinite(deadline)
                  ? remainingMs
                  : 0;
        const connectTimeoutMs =
          attemptTimeoutMs > 0
            ? Math.min(this.config.connectTimeoutMs, attemptTimeoutMs)
            : this.config.connectTimeoutMs;

        const sendOpts: SendRequestOptions = {
          method: opts.method,
          path: opts.path,
          body: opts.body,
          headers: opts.headers,
          timeoutMs: attemptTimeoutMs,
          connectTimeoutMs,
          signal: opts.signal,
          onBytes: wrappedOnBytes,
          usePool: true,
        };
        res = await this.transport.sendOnce(sendOpts);
      } catch (err) {
        releaseSlot();

        if (!(err instanceof TransportError)) {
          throw err;
        }
        if (err.kind === "caller_error") {
          throw err.causeError ?? err;
        }
        if (err.kind === "aborted") {
          throw mapTransportError(err);
        }

        if (!retryEnabled) {
          throw mapTransportError(err);
        }

        if (err.kind === "timeout" && !this.config.retryOnTimeout) {
          throw mapTransportError(err);
        }

        // Non-idempotent mutations MUST NOT be re-sent if bytes may have reached the server.
        if (err.sent && !opts.idempotent && !opts.retryNonIdempotent) {
          throw new TimestarError(
            `Connection lost after sending non-idempotent ${opts.method} ${opts.path}: ${err.message}`,
            0,
            "AMBIGUOUS_WRITE_ERROR",
            { cause: err, retryable: false },
          );
        }

        if (Date.now() >= deadline) {
          throw mapTransportError(err);
        }

        if (
          err.kind === "connect_timeout" ||
          err.kind === "connection_error" ||
          err.kind === "socket_closed"
        ) {
          refundAttemptBytes();
          lastRetryableError = mapTransportError(err);
          this.reportFailure(err.message);
          this.emitRetry({
            method: opts.method,
            path: opts.path,
            attempt: attempt + 1,
            delayMs: this.config.initialBackoffMs,
            reason: err.message,
          });
          await this.waitUntilReady(deadline, opts.signal);
          continue;
        }

        // Per-attempt response timeout: distinguish a blackholed/rebooted server
        // (e.g. AWS ECS task crash / ENI detach leaving half-open sockets) from
        // a genuinely slow query against a healthy server via a single-flight
        // unpooled /health check (without prematurely nuking the healthy pool).
        if (this.state === "recovering") {
          refundAttemptBytes();
          lastRetryableError = mapTransportError(err);
          await this.waitUntilReady(deadline, opts.signal);
          continue;
        }
        const healthy = await this.quickHealthCheck(deadline, opts.signal);
        if (this.closed) {
          throw new TimestarError("Client closed", 0, "CLIENT_CLOSED");
        }
        if (opts.signal?.aborted) {
          throw new TimestarError("Request aborted", 0, "ABORTED", { cause: opts.signal.reason });
        }
        if (healthy || Date.now() >= deadline) {
          // Server is healthy (slow query) or wait budget elapsed while probing.
          throw mapTransportError(err);
        }

        refundAttemptBytes();
        lastRetryableError = mapTransportError(err);
        this.reportFailure(err.message);
        this.emitRetry({
          method: opts.method,
          path: opts.path,
          attempt: attempt + 1,
          delayMs: this.config.initialBackoffMs,
          reason: err.message,
        });
        await this.waitUntilReady(deadline, opts.signal);
        continue;
      }

      releaseSlot();

      // --- HTTP status evaluation ---
      if (res.status === 503 && retryEnabled) {
        lastRetryableResponse = res;
        const retryAfterHeader = res.headers["retry-after"];
        const parsedRetryAfterMs = parseRetryAfterMs(retryAfterHeader);

        if (parsedRetryAfterMs !== null) {
          consecutiveNoHeader503 = 0;
          const retryAfterMs = Math.max(MIN_RETRY_AFTER_MS, parsedRetryAfterMs);
          // Congestion backpressure: honor Retry-After without gating other healthy endpoints.
          if (congestionWaitedMs + retryAfterMs > maxWaitMs || Date.now() + retryAfterMs > deadline) {
            return res;
          }
          this.emitRetry({
            method: opts.method,
            path: opts.path,
            attempt: attempt + 1,
            delayMs: retryAfterMs,
            reason: "HTTP 503 Retry-After",
            statusCode: 503,
          });
          await this.sleep(retryAfterMs, opts.signal);
          congestionWaitedMs += retryAfterMs;
          continue;
        }

        // 503 without Retry-After (e.g. shutting down / ALB backend unavailable).
        // First two retries use exponential backoff directly (preserving congestion
        // behavior without probing /health); on the 3rd consecutive 503, escalate once
        // to the single-flight /health prober. If /health reports 200 while this
        // specific endpoint keeps returning 503, fall back to per-request capped
        // backoff instead of repeatedly nuking the keep-alive pool.
        consecutiveNoHeader503++;
        if (consecutiveNoHeader503 >= 3 && !probedFor503) {
          if (Date.now() >= deadline) {
            return res;
          }
          probedFor503 = true;
          this.reportFailure("HTTP 503 Service Unavailable");
          this.emitRetry({
            method: opts.method,
            path: opts.path,
            attempt: attempt + 1,
            delayMs: this.config.initialBackoffMs,
            reason: "HTTP 503 Service Unavailable",
            statusCode: 503,
          });
          try {
            await this.waitUntilReady(deadline, opts.signal);
          } catch (waitErr) {
            if (waitErr instanceof TimestarError && waitErr.code === "SERVER_UNAVAILABLE") {
              return res;
            }
            throw waitErr;
          }
          continue;
        }

        const backoffMs = Math.min(
          this.config.initialBackoffMs * 2 ** Math.min(consecutiveNoHeader503 - 1, 6),
          CONGESTION_BACKOFF_CAP_MS,
        );
        if (congestionWaitedMs + backoffMs > maxWaitMs || Date.now() + backoffMs > deadline) {
          return res;
        }
        this.emitRetry({
          method: opts.method,
          path: opts.path,
          attempt: attempt + 1,
          delayMs: backoffMs,
          reason: "HTTP 503 Service Unavailable",
          statusCode: 503,
        });
        await this.sleep(backoffMs, opts.signal);
        congestionWaitedMs += backoffMs;
        continue;
      }

      if ((res.status === 502 || res.status === 504) && retryEnabled) {
        // Gateway errors during AWS reboot/restart. Only retry when idempotent
        // (or explicitly opted in), since 502/504 can occur after request transmission.
        if (!opts.idempotent && !opts.retryNonIdempotent) {
          return res;
        }
        if (Date.now() >= deadline) {
          return res;
        }
        lastRetryableResponse = res;
        if (!probedForGateway) {
          probedForGateway = true;
          this.reportFailure(`HTTP ${res.status}`);
          this.emitRetry({
            method: opts.method,
            path: opts.path,
            attempt: attempt + 1,
            delayMs: this.config.initialBackoffMs,
            reason: `HTTP ${res.status}`,
            statusCode: res.status,
          });
          try {
            await this.waitUntilReady(deadline, opts.signal);
          } catch (waitErr) {
            if (waitErr instanceof TimestarError && waitErr.code === "SERVER_UNAVAILABLE") {
              return res;
            }
            throw waitErr;
          }
          continue;
        }
        gatewayRetries++;
        const backoffMs = Math.min(
          this.config.initialBackoffMs * 2 ** Math.min(gatewayRetries - 1, 6),
          CONGESTION_BACKOFF_CAP_MS,
        );
        if (Date.now() + backoffMs > deadline) {
          return res;
        }
        this.emitRetry({
          method: opts.method,
          path: opts.path,
          attempt: attempt + 1,
          delayMs: backoffMs,
          reason: `HTTP ${res.status}`,
          statusCode: res.status,
        });
        await this.sleep(backoffMs, opts.signal);
        continue;
      }

      return res;
    }
  }

  close(): void {
    this.closed = true;
    this.closeAbort.abort();
    this.probeGeneration++;
    this.probeActive = false;
    if (this.probeTimer !== null) {
      clearTimeout(this.probeTimer);
      this.probeTimer = null;
    }
    if (this.probeSleepResolve) {
      const r = this.probeSleepResolve;
      this.probeSleepResolve = null;
      r();
    }
    if (this.probeAbort) {
      this.probeAbort.abort();
      this.probeAbort = null;
    }
    const err = new TimestarError("Client closed", 0, "CLIENT_CLOSED");
    for (const w of this.waiters.splice(0)) {
      w.cancelTimer();
      if (w.signal && w.onAbort) w.signal.removeEventListener("abort", w.onAbort);
      w.reject(err);
    }
    for (const w of this.indefiniteWaiters.splice(0)) {
      if (w.signal && w.onAbort) w.signal.removeEventListener("abort", w.onAbort);
      w.reject(err);
    }
    for (const w of this.pacingQueue.splice(0)) {
      w.cancelTimer();
      if (w.signal && w.onAbort) w.signal.removeEventListener("abort", w.onAbort);
      w.reject(err);
    }
    this.pacingActive = false;
    this.pacingInFlight = 0;
  }
}
