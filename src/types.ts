import type { ProtoQueryResponse } from "./proto";
import type { RetryOptions, RecoveryState, RecoveryStateEvent, RetryEvent } from "./recovery";

export type { RetryOptions, RecoveryState, RecoveryStateEvent, RetryEvent };

// ============================================================================
// Common per-request options
// ============================================================================

export interface RequestOptions {
  /** AbortSignal to cancel the request (including any pending reboot wait). */
  signal?: AbortSignal;
  /** Per-attempt HTTP timeout override (ms). */
  timeoutMs?: number;
  /** Total wait/retry budget override across reboots/congestion (ms). */
  maxWaitMs?: number;
  /** Set false to disable retries for this single request. */
  retry?: boolean;
}

// ============================================================================
// Write API
// ============================================================================

/** Explicit typed field — use when auto-detection isn't sufficient (e.g., forcing int64 for whole numbers). */
export interface WriteField {
  doubleValues?: number[];
  boolValues?: boolean[];
  stringValues?: string[];
  int64Values?: Array<number | bigint>;
}

/** A field value: scalar, typed array, or plain array (auto-detected). */
export type FieldValue =
  | number
  | boolean
  | string
  | bigint
  | number[]
  | boolean[]
  | string[]
  | bigint[]
  | WriteField;

export interface WritePoint {
  measurement: string;
  tags?: Record<string, string>;
  fields: Record<string, FieldValue>;
  timestamps: Array<number | bigint>;
}

export interface WriteRequest {
  writes: WritePoint[];
}

export interface WriteResponse {
  /** "success", "partial" (some points/fields failed — see errors), or "error". */
  status: string;
  /**
   * Number of FIELD-points written: fields x timestamps per point.
   * A point with 3 fields and 10 timestamps counts as 30.
   */
  pointsWritten: number;
  failedWrites: number;
  /** Per-point/per-field error messages (capped by the server, currently at 10). */
  errors: string[];
}

// ============================================================================
// Query API
// ============================================================================

export interface QueryOptions extends RequestOptions {
  startTime?: number | bigint;
  endTime?: number | bigint;
  aggregationInterval?: string;
  /**
   * Bucket-grid alignment for interval queries.
   * "start" (client default): buckets anchored at startTime.
   * "epoch": server's canonical epoch-aligned grid.
   */
  bucketAlignment?: "epoch" | "start";
  /**
   * When true, boolean fields aggregate arithmetically as 1.0/0.0 and return as number[].
   */
  booleansAsNumeric?: boolean;
  /**
   * When true, timestamps and int64 values are returned as bigint[] with exact 64-bit precision.
   */
  precise?: boolean;
}

export interface QueryRawOptions extends QueryOptions {
  /** Invoked for each response byte chunk (useful for query byte-budget enforcement). */
  onBytes?: (byteLength: number) => void;
}

export interface QueryRawResponse {
  /** Raw protobuf bytes returned by TimeStar /query (timestamps & values still compressed). */
  body: Buffer;
  /** Decoded protobuf envelope (compressed arrays remain zero-copy views into `body`). */
  response: ProtoQueryResponse;
}

export interface FieldData {
  timestamps: Array<number | bigint>;
  values: number[] | bigint[] | boolean[] | string[];
}

export interface SeriesResult {
  measurement: string;
  tags: Record<string, string>;
  groupTags?: string[];
  fields: Record<string, FieldData>;
}

export interface QueryStatistics {
  seriesCount: number;
  pointCount: number;
  executionTimeMs: number;
  shardsQueried: number[];
  failedSeriesCount: number;
  truncated: boolean;
  truncationReason: string;
}

export interface QueryResponse {
  status: string;
  series: SeriesResult[];
  statistics: QueryStatistics;
  errorCode?: string;
  errorMessage?: string;
}

// ============================================================================
// Delete API
// ============================================================================

export interface DeleteRequestItem {
  series?: string;
  measurement?: string;
  tags?: Record<string, string>;
  field?: string;
  fields?: string[];
  startTime?: number | bigint;
  endTime?: number | bigint;
}

export interface DeleteResponse {
  status: string;
  deletedCount: number;
  totalRequests: number;
  errorMessage?: string;
}

// ============================================================================
// Metadata API
// ============================================================================

export interface MeasurementsOptions extends RequestOptions {
  prefix?: string;
  limit?: number;
  offset?: number;
}

export interface MeasurementsResponse {
  status: string;
  measurements: string[];
  total: number;
}

export interface TagsOptions extends RequestOptions {
  tag?: string;
}

export interface TagsResponse {
  status: string;
  measurement: string;
  tags: Record<string, string[]>;
}

export interface FieldInfo {
  name: string;
  type: string;
}

export interface FieldsResponse {
  status: string;
  measurement: string;
  fields: FieldInfo[];
}

export interface TagCardinality {
  tagKey: string;
  estimatedCount: number;
}

export interface CardinalityResponse {
  status: string;
  measurement: string;
  estimatedSeriesCount: number;
  tagCardinalities: TagCardinality[];
}

// ============================================================================
// Retention API
// ============================================================================

export type DownsampleMethod = "avg" | "min" | "max" | "sum" | "latest";

export interface DownsamplePolicy {
  after: string;
  interval: string;
  method: DownsampleMethod;
  /** Per-field aggregation method overrides (TimeStar >= 1.5). */
  fieldMethods?: Record<string, DownsampleMethod>;
}

export interface RetentionPolicy {
  measurement: string;
  ttl: string;
  ttlNanos?: number;
  downsample?: DownsamplePolicy;
  /** Ordered cascade of downsampling tiers, finest first (TimeStar >= 1.5). */
  downsampleTiers?: DownsamplePolicy[];
}

export interface RetentionGetResponse {
  status: string;
  policy: RetentionPolicy;
}

// ============================================================================
// Streaming / Subscribe API
// ============================================================================

export interface StreamQueryEntry {
  query: string;
  label: string;
}

export interface SubscribeRequest {
  query?: string;
  queries?: StreamQueryEntry[];
  formula?: string;
  startTime?: number | bigint;
  backfill?: boolean;
  aggregationInterval?: string;
  /** Cancellation signal for closing the SSE stream. */
  signal?: AbortSignal;
  /** Automatically wait for server recovery and reconnect on drop/reboot. Default: false (preserves v1.4 behavior). */
  autoReconnect?: boolean;
  /** Heartbeat idle timeout (ms) before treating the SSE connection as dead. Default: 60_000. */
  heartbeatTimeoutMs?: number;
}

export interface StreamingDataPoint {
  measurement: string;
  field: string;
  tags: Record<string, string>;
  timestamp: number | bigint;
  value: number | boolean | string | bigint;
}

export interface StreamingBatch {
  points: StreamingDataPoint[];
  sequenceId: number;
  label: string;
  isDrop: boolean;
  droppedCount: number;
}

export interface SubscriptionStats {
  id: number;
  measurement: string;
  scopes: Record<string, string>;
  fields: string[];
  label: string;
  handlerShard: number;
  queueDepth: number;
  queueCapacity: number;
  droppedPoints: number;
  eventsSent: number;
}

export interface SubscriptionsResponse {
  status: string;
  subscriptions: SubscriptionStats[];
}

// ============================================================================
// Derived Query API
// ============================================================================

export interface DerivedQueryOptions extends RequestOptions {
  startTime: number | bigint;
  endTime: number | bigint;
  aggregationInterval?: string;
  /** Opt-in multi-series evaluation (returns per-group results in `series`). */
  multiSeries?: boolean;
  /** When true, return bigint[] timestamps with exact 64-bit precision. */
  precise?: boolean;
}

export interface DerivedQueryStatistics {
  pointCount: number;
  executionTimeMs: number;
  subQueriesExecuted: number;
  pointsDroppedDueToAlignment: number;
  groupCount?: number;
}

export interface DerivedSeries {
  groupTags: string[];
  timestamps: Array<number | bigint>;
  values: number[];
}

export interface DerivedQueryResponse {
  status: string;
  timestamps: Array<number | bigint>;
  values: number[];
  formula: string;
  statistics: DerivedQueryStatistics;
  /** Present when `multiSeries: true` was requested. */
  series?: DerivedSeries[];
  errorCode?: string;
  errorMessage?: string;
}

// ============================================================================
// Anomaly Detection
// ============================================================================

export type AnomalyAlgorithm = "basic" | "robust" | "agile";
export type AnomalySeasonality = "hourly" | "daily" | "weekly";

export interface AnomalySeriesPiece {
  piece: "raw" | "upper" | "lower" | "scores" | "ratings";
  groupTags: string[];
  values: number[];
  alertValue?: number;
  hasAlert: boolean;
}

export interface AnomalyStatistics {
  algorithm: string;
  bounds: number;
  seasonality: string;
  anomalyCount: number;
  totalPoints: number;
  executionTimeMs: number;
  declinedSeriesCount?: number;
}

export interface AnomalyResponse {
  status: string;
  times: Array<number | bigint>;
  series: AnomalySeriesPiece[];
  statistics: AnomalyStatistics;
  errorMessage?: string;
}

// ============================================================================
// Forecast
// ============================================================================

export type ForecastAlgorithm = "linear" | "seasonal";

export interface ForecastSeriesPiece {
  piece: "past" | "forecast" | "upper" | "lower";
  groupTags: string[];
  values: number[];
}

export interface ForecastStatistics {
  algorithm: string;
  deviations: number;
  seasonality: string;
  slope: number;
  intercept: number;
  rSquared: number;
  residualStdDev: number;
  historicalPoints: number;
  forecastPoints: number;
  seriesCount: number;
  executionTimeMs: number;
  declinedSeriesCount?: number;
}

export interface ForecastResponse {
  status: string;
  times: Array<number | bigint>;
  forecastStartIndex: number;
  series: ForecastSeriesPiece[];
  statistics: ForecastStatistics;
  errorMessage?: string;
}

// ============================================================================
// Health
// ============================================================================

export interface HealthResponse {
  status: string;
}

// ============================================================================
// DocumentDB API (/docdb/{ns}/{collection}/...)
// ============================================================================

export type DocObject = Record<string, unknown>;

export interface DocDocument {
  id: string;
  [key: string]: unknown;
}

export type DocQueryOperator = {
  $eq?: unknown;
  $ne?: unknown;
  $gt?: number | string;
  $gte?: number | string;
  $lt?: number | string;
  $lte?: number | string;
  $all?: unknown[];
};

/** Mongo-style dotted-path query object (`{}` matches all documents). */
export type DocQueryFilter = Record<string, unknown>;

export interface DocUpdateOperators {
  $set?: Record<string, unknown>;
  $unset?: Record<string, unknown>;
  $inc?: Record<string, number>;
  $mul?: Record<string, number>;
  $rename?: Record<string, string>;
  $min?: Record<string, number | string>;
  $max?: Record<string, number | string>;
  $currentDate?: Record<string, true | { type?: "date" | "timestamp" }>;
  $push?: Record<string, unknown>;
  $addToSet?: Record<string, unknown>;
  $pop?: Record<string, 1 | -1>;
  $pull?: Record<string, unknown>;
  $pullAll?: Record<string, unknown[]>;
  [topLevelField: string]: unknown;
}

export interface DocInsertOptions extends RequestOptions {
  /**
   * Assign a client-side UUID v4 when a document has no non-empty string `id`.
   * Default: true — makes inserts 100% idempotent (upserts) across mid-flight
   * reconnects and matches iot-core's DocumentDbInserter semantics.
   */
  clientGeneratedIds?: boolean;
  /**
   * If true and `clientGeneratedIds` generates an `id`, write it directly onto
   * the caller's document object; otherwise shallow-clone before adding `id`.
   * Default: false.
   */
  mutateId?: boolean;
  /**
   * Optional byte-size chunking limit for `insertMany` (useful for large bulk
   * migrations approaching TimeStar's `docstore.max_body_bytes`, default 32 MiB).
   * When omitted, all documents are sent in a single atomic request.
   */
  maxBatchBytes?: number;
}

export interface DocQueryOptions extends RequestOptions {
  /** Maximum number of documents to return (pagination). */
  limit?: number;
  /** Resume strictly after this document id (pass previous `result.next`). */
  after?: string;
  /** Include query execution plan and examined counters in the response. */
  explain?: boolean;
  /** Invoked per response chunk (e.g., byte-budget accounting). */
  onBytes?: (byteLength: number) => void;
}

export interface DocUpdateOptions extends RequestOptions {
  /**
   * Allow retrying non-idempotent update operators (`$inc`, `$mul`, `$push`,
   * `$pop`, `$rename`, `$currentDate`) even if the connection dropped after
   * request bytes were sent. Default: false (pre-send failures like ECONNREFUSED
   * or 503 always retry safely regardless of this flag).
   */
  retryNonIdempotent?: boolean;
}

export interface DocDeleteOptions extends RequestOptions {
  /** Allow retrying delete on ambiguous post-send socket drops. Default: true (delete is idempotent on store state). */
  retryNonIdempotent?: boolean;
}

export interface DocWriteResult<T = DocDocument> {
  status: string;
  documents: T[];
  count: number;
  written: number;
}

export interface DocQueryExplain {
  route: "id" | "scan" | "index" | string;
  index?: string;
  examined: number;
  examinedBytes: number;
  returned: number;
}

export interface DocQueryResult<T = DocDocument> {
  status: string;
  documents: T[];
  count: number;
  next?: string;
  explain?: DocQueryExplain;
}

export interface DocIndexInfo {
  path: string;
  state: "building" | "ready" | "dropping" | string;
  automatic: boolean;
  createdAt: number;
  lastUsedAt: number;
  entries: number;
  uses: number;
}

export interface DocIndexUsage {
  path: string;
  examined: number;
  matched: number;
  scans: number;
  recommended: boolean;
}

export interface DocIndexesResponse {
  status: string;
  mode: "off" | "advise" | "auto" | string;
  tracked: boolean;
  approxDocuments: number;
  approxBytes: number;
  indexes: DocIndexInfo[];
  usage: DocIndexUsage[];
}

export type DocChangeOperation = "INSERT" | "UPDATE" | "DELETE";

export interface DocChangeEvent<T = DocDocument> {
  seq: number;
  changedAt: number;
  operation: DocChangeOperation;
  id: string;
  previousKnown: boolean;
  documentTruncated: boolean;
  previousTruncated: boolean;
  document: T | null;
  previous: T | null;
}

export type DocChangeStreamEvent<T = DocDocument> =
  | { type: "resync" }
  | { type: "change"; event: DocChangeEvent<T> };

export interface DocSubscribeOptions {
  signal?: AbortSignal;
  /** Idle timeout (ms) without data or `:heartbeat` before reconnecting. Default: 60_000. */
  heartbeatTimeoutMs?: number;
  /** Reconnect automatically across disconnects and server reboots. Default: true. */
  autoReconnect?: boolean;
  /** Maximum delay between reconnect attempts when coordinator is healthy (ms). Default: 5_000. */
  maxReconnectDelayMs?: number;
  /** Called before each reconnect attempt. */
  onReconnect?: (attempt: number, reason: string) => void;
}

export interface DocWatchOptions<T = DocDocument> {
  signal?: AbortSignal;
  /** Only dispatch changes for this exact document id (O(1) lookup). */
  pinnedId?: string | null;
  /** Optional synchronous predicate run before queueing (e.g., query matcher). */
  accepts?: (event: DocChangeEvent<T>) => boolean;
  /** Max buffered events per watcher before collapsing to a `resync` event. Default: 1_000. */
  maxQueuedEvents?: number;
  /** Max approximate buffered bytes per watcher before collapsing to `resync`. Default: 4 MiB. */
  maxQueuedBytes?: number;
  /** Upstream SSE heartbeat timeout (ms). Default: 60_000. */
  heartbeatTimeoutMs?: number;
}

// ============================================================================
// Client Options
// ============================================================================

export interface TimestarClientOptions {
  host?: string;
  port?: number;
  /** Transport protocol ("http" or "https"). Default: "http". */
  protocol?: "http" | "https";
  authToken?: string;
  /** @deprecated The client always uses protobuf for TSDB endpoints. Ignored. */
  useProtobuf?: boolean;
  /** Per-attempt HTTP request timeout (ms). Default: 30_000. */
  requestTimeoutMs?: number;
  /**
   * Default for QueryOptions.precise: when true, timestamps and int64 values
   * are returned as bigint[] (exact 64-bit) instead of number[].
   */
  precise?: boolean;
  /**
   * Legacy total retry budget (ms) for 503 congestion retries.
   * Superseded by `retry.maxWaitMs` (default 180_000 ms for reboot resilience);
   * when provided without `retry.maxWaitMs`, it sets the total wait budget
   * directly (including 0 to disable retries) for full v1.4 compatibility.
   */
  maxRetryDelayMs?: number;
  /**
   * Reboot resilience and retry configuration. Enabled by default with a
   * 180_000 ms (3-minute) wait budget so requests wait and recover cleanly
   * across ~2-minute AWS TimeStar reboots instead of immediately dropping.
   */
  retry?: RetryOptions;
  /** Max concurrent keep-alive sockets per client. Default: 64. */
  maxSockets?: number;
  /** TCP keep-alive probe interval (ms). Default: 10_000. */
  keepAliveMs?: number;
  /** Default bucket-grid alignment for interval queries ("start" or "epoch"). Default: "start". */
  bucketAlignment?: "epoch" | "start";
  /** Default booleansAsNumeric for queries. Default: false. */
  booleansAsNumeric?: boolean;
}
