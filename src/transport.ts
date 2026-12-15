import * as http from "http";
import * as https from "https";
import type * as net from "net";

export interface HttpResponse {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
}

export type TransportErrorKind =
  | "connect_timeout"
  | "timeout"
  | "aborted"
  | "connection_error"
  | "socket_closed"
  | "caller_error";

export class TransportError extends Error {
  constructor(
    message: string,
    public readonly kind: TransportErrorKind,
    /**
     * True if the socket connected and request bytes were flushed to it before
     * the failure occurred (meaning the server may have executed the request).
     */
    public readonly sent: boolean,
    public readonly sysCode?: string,
    public readonly causeError?: unknown,
  ) {
    super(message, causeError !== undefined ? { cause: causeError } : undefined);
    this.name = "TransportError";
  }
}

export interface SendRequestOptions {
  method: string;
  path: string;
  body?: Buffer | Uint8Array | string | null;
  headers?: Record<string, string>;
  timeoutMs: number;
  connectTimeoutMs: number;
  signal?: AbortSignal;
  /** Invoked for each response chunk; if it throws, the request is aborted and that error propagates. */
  onBytes?: (byteLength: number) => void;
  /** Set false (e.g. for health probes) to bypass the keep-alive pool and open a fresh TCP socket. */
  usePool?: boolean;
}

export interface StreamResponse {
  status: number;
  headers: Record<string, string>;
  stream: http.IncomingMessage;
  req: http.ClientRequest;
}

export interface OpenStreamOptions {
  method: string;
  path: string;
  body?: Buffer | Uint8Array | string | null;
  headers?: Record<string, string>;
  connectTimeoutMs: number;
  signal?: AbortSignal;
}

export interface HttpTransportConfig {
  protocol: "http:" | "https:";
  host: string;
  port: number;
  authToken?: string;
  maxSockets?: number;
  keepAliveMs?: number;
}

function normalizeHeaders(raw: http.IncomingHttpHeaders): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw)) {
    if (v === undefined) continue;
    out[k.toLowerCase()] = Array.isArray(v) ? v.join(", ") : v;
  }
  return out;
}

function isPreConnectSysError(code: string | undefined): boolean {
  return (
    code === "ECONNREFUSED" ||
    code === "ENOTFOUND" ||
    code === "EAI_AGAIN" ||
    code === "EHOSTUNREACH" ||
    code === "ENETUNREACH" ||
    code === "ENETDOWN" ||
    code === "EADDRNOTAVAIL"
  );
}

/**
 * Tuned HTTP/1.1 keep-alive transport built on Node's native http/https module.
 *
 * Advantages over global fetch():
 *   - Dedicated per-client connection pool with agent.destroy() on server reboot
 *     (flushes dead sockets and forces fresh AWS Cloud Map DNS resolution).
 *   - Exact pre-send vs. post-send tracking (socket 'connect' + req 'finish')
 *     for safe idempotency enforcement on non-idempotent mutations.
 *   - Separate connectTimeoutMs vs. per-attempt requestTimeoutMs.
 *   - Zero Web Streams / Headers / ArrayBuffer copy overhead + TCP_NODELAY.
 */
export class HttpTransport {
  private readonly protocol: "http:" | "https:";
  private readonly host: string;
  private readonly port: number;
  private readonly authToken?: string;
  private readonly maxSockets: number;
  private readonly keepAliveMs: number;
  private agent: http.Agent | https.Agent;
  private readonly retiredAgents = new Set<http.Agent | https.Agent>();
  private readonly activeClosers = new Set<() => void>();
  private closed = false;

  constructor(config: HttpTransportConfig) {
    this.protocol = config.protocol;
    this.host = config.host;
    this.port = config.port;
    this.authToken = config.authToken;
    this.maxSockets = config.maxSockets ?? 64;
    this.keepAliveMs = config.keepAliveMs ?? 10_000;
    this.agent = this.createAgent();
  }

  private createAgent(): http.Agent | https.Agent {
    const opts: http.AgentOptions = {
      keepAlive: true,
      keepAliveMsecs: this.keepAliveMs,
      maxSockets: this.maxSockets,
      scheduling: "lifo",
    };
    return this.protocol === "https:" ? new https.Agent(opts) : new http.Agent(opts);
  }

  private pruneRetiredAgents(): void {
    for (const retired of this.retiredAgents) {
      const hasActive = Object.values(retired.sockets).some((s) => s && s.length > 0);
      const hasQueued = Object.values(retired.requests).some((r) => r && r.length > 0);
      if (!hasActive && !hasQueued) {
        retired.destroy();
        this.retiredAgents.delete(retired);
      }
    }
  }

  /**
   * Evict all idle pooled keep-alive sockets and rotate the agent (e.g. when a
   * reboot is detected so subsequent connections re-resolve DNS and never reuse
   * half-open sockets) without killing unrelated active in-flight sockets.
   */
  destroyPool(): void {
    if (this.closed) return;
    const oldAgent = this.agent;
    // Ensure sockets completing on the retired agent are closed once any queued
    // requests on it finish, without killing sockets just assigned to queued requests.
    (oldAgent as unknown as { keepAlive: boolean }).keepAlive = false;
    const schedulePrune = () => this.pruneRetiredAgents();
    for (const sockets of Object.values(oldAgent.sockets)) {
      if (!sockets) continue;
      for (const sock of Array.from(sockets)) {
        sock.once("close", schedulePrune);
      }
    }
    oldAgent.on("free", (sock: net.Socket) => {
      if (!sock.destroyed) {
        sock.once("close", schedulePrune);
      } else {
        queueMicrotask(schedulePrune);
      }
    });
    for (const sockets of Object.values(oldAgent.freeSockets)) {
      if (!sockets) continue;
      for (const sock of Array.from(sockets)) {
        sock.destroy();
      }
    }
    this.retiredAgents.add(oldAgent);
    this.pruneRetiredAgents();
    this.agent = this.createAgent();
  }

  close(): void {
    this.closed = true;
    for (const closer of Array.from(this.activeClosers)) {
      closer();
    }
    this.activeClosers.clear();
    this.agent.destroy();
    for (const retired of this.retiredAgents) {
      retired.destroy();
    }
    this.retiredAgents.clear();
  }

  private buildHeaders(
    extra: Record<string, string> | undefined,
    bodyBuf: Buffer | null,
    usePool: boolean,
  ): Record<string, string> {
    const headers: Record<string, string> = {};
    if (this.authToken) {
      headers["Authorization"] = `Bearer ${this.authToken}`;
    }
    if (extra) {
      for (const [k, v] of Object.entries(extra)) {
        headers[k] = v;
      }
    }
    if (bodyBuf !== null) {
      headers["Content-Length"] = String(bodyBuf.byteLength);
    }
    if (!usePool) {
      headers["Connection"] = "close";
    }
    return headers;
  }

  sendOnce(opts: SendRequestOptions): Promise<HttpResponse> {
    if (this.closed) {
      return Promise.reject(
        new TransportError("Client closed", "aborted", false, "CLIENT_CLOSED"),
      );
    }
    if (opts.signal?.aborted) {
      return Promise.reject(
        new TransportError("Request aborted", "aborted", false, "ABORT_ERR", opts.signal.reason),
      );
    }

    const usePool = opts.usePool !== false;
    let bodyBuf: Buffer | null = null;
    if (opts.body !== undefined && opts.body !== null) {
      if (Buffer.isBuffer(opts.body)) {
        bodyBuf = opts.body;
      } else if (typeof opts.body === "string") {
        bodyBuf = Buffer.from(opts.body, "utf-8");
      } else {
        bodyBuf = Buffer.from(opts.body.buffer, opts.body.byteOffset, opts.body.byteLength);
      }
    }

    const headers = this.buildHeaders(opts.headers, bodyBuf, usePool);
    const mod = this.protocol === "https:" ? https : http;

    return new Promise<HttpResponse>((resolve, reject) => {
      let settled = false;
      let socketAssigned = false;
      let socketConnected = false;
      let bytesSent = false;
      let gotResponse = false;
      let connectTimer: ReturnType<typeof setTimeout> | null = null;
      let attemptTimer: ReturnType<typeof setTimeout> | null = null;
      let activeRes: http.IncomingMessage | null = null;

      const clearTimers = () => {
        if (connectTimer !== null) {
          clearTimeout(connectTimer);
          connectTimer = null;
        }
        if (attemptTimer !== null) {
          clearTimeout(attemptTimer);
          attemptTimer = null;
        }
      };

      const cleanup = () => {
        clearTimers();
        this.activeClosers.delete(onTransportClose);
        if (opts.signal) {
          opts.signal.removeEventListener("abort", onAbort);
        }
      };

      const finishResolve = (res: HttpResponse) => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(res);
      };

      const finishReject = (err: TransportError) => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(err);
      };

      const req = mod.request({
        hostname: this.host,
        port: this.port,
        path: opts.path,
        method: opts.method,
        headers,
        agent: usePool ? this.agent : false,
      });

      const onTransportClose = () => {
        const err = new TransportError("Client closed", "aborted", bytesSent, "CLIENT_CLOSED");
        finishReject(err);
        req.destroy();
        activeRes?.destroy();
      };
      this.activeClosers.add(onTransportClose);

      const onAbort = () => {
        const err = new TransportError(
          "Request aborted",
          "aborted",
          bytesSent,
          "ABORT_ERR",
          opts.signal?.reason,
        );
        finishReject(err);
        req.destroy();
        activeRes?.destroy();
      };

      if (opts.signal) {
        opts.signal.addEventListener("abort", onAbort, { once: true });
      }

      if (opts.timeoutMs > 0 && Number.isFinite(opts.timeoutMs)) {
        attemptTimer = setTimeout(() => {
          const err = new TransportError(
            `Request timeout after ${opts.timeoutMs}ms`,
            socketAssigned && !socketConnected ? "connect_timeout" : "timeout",
            bytesSent,
            "ETIMEDOUT",
          );
          finishReject(err);
          req.destroy();
          activeRes?.destroy();
        }, opts.timeoutMs);
      }

      req.on("socket", (socket: net.Socket) => {
        if (settled) {
          socket.destroy();
          return;
        }
        socketAssigned = true;
        socket.setNoDelay(true);
        if (!socket.connecting) {
          socketConnected = true;
          return;
        }
        if (opts.connectTimeoutMs > 0 && Number.isFinite(opts.connectTimeoutMs)) {
          connectTimer = setTimeout(() => {
            if (socketConnected || settled) return;
            const err = new TransportError(
              `Connect timeout after ${opts.connectTimeoutMs}ms`,
              "connect_timeout",
              false,
              "ETIMEDOUT",
            );
            finishReject(err);
            req.destroy();
          }, opts.connectTimeoutMs);
        }
        const onConnect = () => {
          if (connectTimer !== null) {
            clearTimeout(connectTimer);
            connectTimer = null;
          }
          socketConnected = true;
        };
        if (this.protocol === "https:") {
          socket.once("secureConnect", onConnect);
        } else {
          socket.once("connect", onConnect);
        }
      });

      req.on("finish", () => {
        if (socketConnected) {
          bytesSent = true;
        }
      });

      req.on("response", (res: http.IncomingMessage) => {
        if (settled) {
          res.destroy();
          return;
        }
        gotResponse = true;
        bytesSent = true;
        activeRes = res;
        if (connectTimer !== null) {
          clearTimeout(connectTimer);
          connectTimer = null;
        }

        const statusCode = res.statusCode ?? 0;
        const chunks: Buffer[] = [];
        let totalLen = 0;

        res.on("data", (chunk: Buffer) => {
          if (settled) return;
          if (opts.onBytes && statusCode < 400) {
            try {
              opts.onBytes(chunk.byteLength);
            } catch (callerErr) {
              finishReject(
                new TransportError(
                  callerErr instanceof Error ? callerErr.message : String(callerErr),
                  "caller_error",
                  true,
                  undefined,
                  callerErr,
                ),
              );
              req.destroy();
              res.destroy();
              return;
            }
          }
          chunks.push(chunk);
          totalLen += chunk.byteLength;
        });

        res.on("end", () => {
          if (settled) return;
          if (!res.complete) {
            finishReject(
              new TransportError(
                "Response stream terminated prematurely",
                "socket_closed",
                true,
                "ECONNRESET",
              ),
            );
            return;
          }
          const body =
            chunks.length === 0
              ? Buffer.alloc(0)
              : chunks.length === 1
                ? chunks[0]
                : Buffer.concat(chunks, totalLen);
          finishResolve({
            status: res.statusCode ?? 0,
            headers: normalizeHeaders(res.headers),
            body,
          });
        });

        res.on("aborted", () => {
          finishReject(
            new TransportError(
              "Response aborted by peer",
              "socket_closed",
              true,
              "ECONNRESET",
            ),
          );
        });

        res.on("error", (err: NodeJS.ErrnoException) => {
          finishReject(
            new TransportError(
              `Response error: ${err.message}`,
              "socket_closed",
              true,
              err.code,
              err,
            ),
          );
        });
      });

      req.on("error", (err: NodeJS.ErrnoException) => {
        const sysCode = err.code;
        // Pre-connect system errors (ECONNREFUSED, ENOTFOUND, etc.) never transmitted bytes.
        // Also, a reset on a reused idle keep-alive socket before any response arrived means
        // the peer closed the idle socket before reading the new request — still mark
        // `sent = bytesSent && !isPreConnectSysError(sysCode)` so non-idempotent ops stay conservative.
        const wasSent = !isPreConnectSysError(sysCode) && (bytesSent || gotResponse);
        const kind: TransportErrorKind =
          sysCode === "ECONNRESET" || sysCode === "EPIPE"
            ? "socket_closed"
            : "connection_error";
        finishReject(
          new TransportError(
            `Connection error: ${err.message}`,
            kind,
            wasSent,
            sysCode,
            err,
          ),
        );
      });

      if (bodyBuf !== null && bodyBuf.byteLength > 0) {
        req.end(bodyBuf);
      } else {
        req.end();
      }
    });
  }

  /**
   * Open a long-lived streaming HTTP response (used by SSE /subscribe and
   * /docdb/.../subscribe). Uses a dedicated unpooled socket with TCP_NODELAY.
   */
  openStream(opts: OpenStreamOptions): Promise<StreamResponse> {
    if (this.closed) {
      return Promise.reject(
        new TransportError("Client closed", "aborted", false, "CLIENT_CLOSED"),
      );
    }
    if (opts.signal?.aborted) {
      return Promise.reject(
        new TransportError("Request aborted", "aborted", false, "ABORT_ERR", opts.signal.reason),
      );
    }

    let bodyBuf: Buffer | null = null;
    if (opts.body !== undefined && opts.body !== null) {
      if (Buffer.isBuffer(opts.body)) {
        bodyBuf = opts.body;
      } else if (typeof opts.body === "string") {
        bodyBuf = Buffer.from(opts.body, "utf-8");
      } else {
        bodyBuf = Buffer.from(opts.body.buffer, opts.body.byteOffset, opts.body.byteLength);
      }
    }

    const headers = this.buildHeaders(opts.headers, bodyBuf, false);
    const mod = this.protocol === "https:" ? https : http;

    return new Promise<StreamResponse>((resolve, reject) => {
      let settled = false;
      let connectTimer: ReturnType<typeof setTimeout> | null = null;

      const clearConnectTimer = () => {
        if (connectTimer !== null) {
          clearTimeout(connectTimer);
          connectTimer = null;
        }
      };

      const cleanupBeforeResolve = () => {
        clearConnectTimer();
        this.activeClosers.delete(onTransportClose);
        if (opts.signal) {
          opts.signal.removeEventListener("abort", onAbort);
        }
      };

      const req = mod.request({
        hostname: this.host,
        port: this.port,
        path: opts.path,
        method: opts.method,
        headers,
        agent: false,
      });

      const onTransportClose = () => {
        if (settled) return;
        settled = true;
        cleanupBeforeResolve();
        req.destroy();
        reject(new TransportError("Client closed", "aborted", false, "CLIENT_CLOSED"));
      };
      this.activeClosers.add(onTransportClose);

      const onAbort = () => {
        if (settled) return;
        settled = true;
        cleanupBeforeResolve();
        req.destroy();
        reject(new TransportError("Request aborted", "aborted", false, "ABORT_ERR", opts.signal?.reason));
      };

      if (opts.signal) {
        opts.signal.addEventListener("abort", onAbort, { once: true });
      }

      if (opts.connectTimeoutMs > 0 && Number.isFinite(opts.connectTimeoutMs)) {
        connectTimer = setTimeout(() => {
          if (settled) return;
          settled = true;
          cleanupBeforeResolve();
          req.destroy();
          reject(
            new TransportError(
              `Connect timeout after ${opts.connectTimeoutMs}ms`,
              "connect_timeout",
              false,
              "ETIMEDOUT",
            ),
          );
        }, opts.connectTimeoutMs);
      }

      req.on("socket", (socket: net.Socket) => {
        socket.setNoDelay(true);
      });

      req.on("response", (res: http.IncomingMessage) => {
        if (settled) {
          res.destroy();
          return;
        }
        settled = true;
        cleanupBeforeResolve();
        // Prevent uncaughtException if socket resets before caller enters `for await`,
        // while keeping `res.errored` intact so async iteration still observes errors.
        res.on("error", () => {});
        // Keep open SSE streams registered so transport.close() tears them down cleanly.
        const onStreamClose = () => {
          res.destroy();
          req.destroy();
        };
        const unregister = () => {
          this.activeClosers.delete(onStreamClose);
        };
        this.activeClosers.add(onStreamClose);
        res.once("close", unregister);
        req.once("close", unregister);
        resolve({
          status: res.statusCode ?? 0,
          headers: normalizeHeaders(res.headers),
          stream: res,
          req,
        });
      });

      req.on("error", (err: NodeJS.ErrnoException) => {
        if (settled) return;
        settled = true;
        cleanupBeforeResolve();
        reject(
          new TransportError(
            `Connection error: ${err.message}`,
            err.code === "ECONNRESET" || err.code === "EPIPE" ? "socket_closed" : "connection_error",
            false,
            err.code,
            err,
          ),
        );
      });

      if (bodyBuf !== null && bodyBuf.byteLength > 0) {
        req.end(bodyBuf);
      } else {
        req.end();
      }
    });
  }
}
