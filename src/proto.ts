import * as protobuf from "protobufjs";
import * as path from "path";

let rootPromise: Promise<protobuf.Root> | null = null;
let loadedRoot: protobuf.Root | null = null;

function getRoot(): Promise<protobuf.Root> {
  if (!rootPromise) {
    const protoPath = path.resolve(__dirname, "..", "proto", "timestar.proto");
    rootPromise = protobuf
      .load(protoPath)
      .then((root) => {
        loadedRoot = root;
        return root;
      })
      .catch((err) => {
        rootPromise = null;
        throw err;
      });
  }
  return rootPromise;
}

export interface AsyncProtoCodec<T = unknown> {
  encode(message: T): Promise<Uint8Array>;
  decode(buffer: Uint8Array): Promise<T>;
  /** Synchronous fast path available once init() has resolved. */
  encodeSync(message: T): Uint8Array;
  /** Synchronous fast path available once init() has resolved. */
  decodeSync(buffer: Uint8Array): T;
  /** Synchronous decode preserving exact 64-bit integer values as decimal strings. */
  decodeSyncPrecise(buffer: Uint8Array): T;
}

const DECODE_OPTIONS: protobuf.IConversionOptions = {
  longs: Number,
  defaults: true,
  arrays: true,
  objects: true,
};

const DECODE_PRECISE_OPTIONS: protobuf.IConversionOptions = {
  longs: String,
  defaults: true,
  arrays: true,
  objects: true,
};

function makeCodec<T = unknown>(typeName: string): AsyncProtoCodec<T> {
  let cachedType: protobuf.Type | null = null;
  let typePromise: Promise<protobuf.Type> | null = null;

  const lookupSync = (): protobuf.Type | null => {
    if (cachedType) return cachedType;
    if (loadedRoot) {
      cachedType = loadedRoot.lookupType(`timestar_pb.${typeName}`);
      return cachedType;
    }
    return null;
  };

  const getTypeOnce = (): Promise<protobuf.Type> => {
    if (cachedType) return Promise.resolve(cachedType);
    if (!typePromise) {
      typePromise = getRoot()
        .then((root) => {
          cachedType = root.lookupType(`timestar_pb.${typeName}`);
          return cachedType;
        })
        .catch((err) => {
          typePromise = null;
          throw err;
        });
    }
    return typePromise;
  };

  return {
    encodeSync(message: T): Uint8Array {
      const type = lookupSync();
      if (!type) {
        throw new Error(`Protobuf codec ${typeName} not initialized — call init() first`);
      }
      return type.encode(message as Record<string, unknown>).finish();
    },
    decodeSync(buffer: Uint8Array): T {
      const type = lookupSync();
      if (!type) {
        throw new Error(`Protobuf codec ${typeName} not initialized — call init() first`);
      }
      const decoded = type.decode(buffer);
      return type.toObject(decoded, DECODE_OPTIONS) as T;
    },
    decodeSyncPrecise(buffer: Uint8Array): T {
      const type = lookupSync();
      if (!type) {
        throw new Error(`Protobuf codec ${typeName} not initialized — call init() first`);
      }
      const decoded = type.decode(buffer);
      return type.toObject(decoded, DECODE_PRECISE_OPTIONS) as T;
    },
    async encode(message: T): Promise<Uint8Array> {
      const type = lookupSync() ?? (await getTypeOnce());
      return type.encode(message as Record<string, unknown>).finish();
    },
    async decode(buffer: Uint8Array): Promise<T> {
      const type = lookupSync() ?? (await getTypeOnce());
      const decoded = type.decode(buffer);
      return type.toObject(decoded, DECODE_OPTIONS) as T;
    },
  };
}

// Proto message interfaces (camelCase as decoded by protobufjs)

export interface ProtoWriteField {
  doubleValues?: { values?: number[]; compressedAlp?: Uint8Array };
  boolValues?: { values?: boolean[]; compressedRle?: Uint8Array };
  stringValues?: { values?: string[]; compressedZstd?: Uint8Array; count?: number };
  int64Values?: { values?: Array<number | string | Long>; compressedFfor?: Uint8Array };
}

export interface ProtoWritePoint {
  measurement: string;
  tags?: Record<string, string>;
  fields?: Record<string, ProtoWriteField>;
  timestamps?: Array<number | string | Long>;
  compressedTimestamps?: Uint8Array;
}

export interface ProtoWriteRequest {
  writes: ProtoWritePoint[];
}

export interface ProtoWriteResponse {
  status: string;
  pointsWritten: number;
  failedWrites: number;
  errors: string[];
}

export interface ProtoQueryRequest {
  query: string;
  startTime?: number | string;
  endTime?: number | string;
  aggregationInterval?: string;
  bucketAlignment?: string;
  booleansAsNumeric?: boolean;
}

export interface ProtoFieldData {
  timestamps: number[];
  compressedTimestamps?: Uint8Array;
  doubleValues?: { values?: number[]; compressedAlp?: Uint8Array };
  int64Values?: { values?: number[]; compressedFfor?: Uint8Array };
  boolValues?: { values?: boolean[]; compressedRle?: Uint8Array };
  stringValues?: { values?: string[]; compressedZstd?: Uint8Array; count?: number };
}

export interface ProtoSeriesResult {
  measurement: string;
  tags: Record<string, string>;
  fields: Record<string, ProtoFieldData>;
}

export interface ProtoQueryStatistics {
  seriesCount: number;
  pointCount: number;
  executionTimeMs: number;
  shardsQueried: number[];
  failedSeriesCount: number;
  truncated: boolean;
  truncationReason: string;
}

export interface ProtoQueryResponse {
  status: string;
  series: ProtoSeriesResult[];
  statistics: ProtoQueryStatistics;
  errorCode: string;
  errorMessage: string;
}

export interface ProtoDeleteRequest {
  series?: string;
  measurement?: string;
  tags?: Record<string, string>;
  field?: string;
  fields?: string[];
  startTime?: number | string;
  endTime?: number | string;
}

export interface ProtoBatchDeleteRequest {
  deletes: ProtoDeleteRequest[];
}

export interface ProtoDeleteResponse {
  status: string;
  deletedCount: number;
  totalRequests: number;
  errorMessage: string;
}

export interface ProtoMeasurementsRequest {
  prefix?: string;
  limit?: number;
  offset?: number;
}

export interface ProtoMeasurementsResponse {
  status: string;
  measurements: string[];
  total: number;
}

export interface ProtoTagsRequest {
  measurement: string;
  tag?: string;
}

export interface ProtoTagValues {
  values: string[];
}

export interface ProtoTagsResponse {
  status: string;
  measurement: string;
  tags: Record<string, ProtoTagValues>;
}

export interface ProtoFieldInfo {
  name: string;
  type: string;
}

export interface ProtoFieldsRequest {
  measurement: string;
  tagFilters?: Record<string, string>;
}

export interface ProtoFieldsResponse {
  status: string;
  measurement: string;
  fields: ProtoFieldInfo[];
}

export interface ProtoCardinalityRequest {
  measurement: string;
}

export interface ProtoTagCardinality {
  tagKey: string;
  estimatedCount: number;
}

export interface ProtoCardinalityResponse {
  status: string;
  measurement: string;
  estimatedSeriesCount: number;
  tagCardinalities: ProtoTagCardinality[];
}

export interface ProtoDownsamplePolicy {
  after: string;
  afterNanos?: number;
  interval: string;
  intervalNanos?: number;
  method: string;
  fieldMethods?: Record<string, string>;
}

export interface ProtoRetentionPutRequest {
  measurement: string;
  ttl: string;
  downsample?: ProtoDownsamplePolicy;
  downsampleTiers?: ProtoDownsamplePolicy[];
}

export interface ProtoRetentionGetRequest {
  measurement: string;
}

export interface ProtoRetentionGetResponse {
  status: string;
  policy: {
    measurement: string;
    ttl: string;
    ttlNanos: number;
    downsample?: ProtoDownsamplePolicy;
    downsampleTiers?: ProtoDownsamplePolicy[];
  };
}

export interface ProtoRetentionDeleteRequest {
  measurement: string;
}

export interface ProtoSubscribeRequest {
  query?: string;
  queries?: Array<{ query: string; label: string }>;
  formula?: string;
  startTime?: number | string;
  backfill?: boolean;
  aggregationInterval?: string;
}

export interface ProtoSubscriptionsResponse {
  status: string;
  subscriptions: Array<{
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
  }>;
}

export interface ProtoDerivedSubQuery {
  name: string;
  query: string;
}

export interface ProtoDerivedQueryRequest {
  queries: ProtoDerivedSubQuery[];
  formula: string;
  startTime?: number | string;
  endTime?: number | string;
  aggregationInterval?: string;
  multiSeries?: boolean;
}

export interface ProtoDerivedSeries {
  groupTags: string[];
  timestamps: number[];
  values: number[];
  compressedTimestamps?: Uint8Array;
  compressedValues?: Uint8Array;
}

export interface ProtoDerivedQueryResponse {
  status: string;
  timestamps: number[];
  values: number[];
  formula: string;
  statistics: {
    pointCount: number;
    executionTimeMs: number;
    subQueriesExecuted: number;
    pointsDroppedDueToAlignment: number;
    groupCount?: number;
  };
  errorCode: string;
  errorMessage: string;
  compressedTimestamps?: Uint8Array;
  compressedValues?: Uint8Array;
  series?: ProtoDerivedSeries[];
}

export interface ProtoAnomalyResponse {
  status: string;
  times: number[];
  compressedTimes?: Uint8Array;
  series: Array<{
    piece: string;
    groupTags: string[];
    values: number[];
    compressedValues?: Uint8Array;
    alertValue: number;
    hasAlert: boolean;
  }>;
  statistics: {
    algorithm: string;
    bounds: number;
    seasonality: string;
    anomalyCount: number;
    totalPoints: number;
    executionTimeMs: number;
    declinedSeriesCount?: number;
  };
  errorMessage: string;
}

export interface ProtoForecastResponse {
  status: string;
  times: number[];
  compressedTimes?: Uint8Array;
  forecastStartIndex: number;
  series: Array<{
    piece: string;
    groupTags: string[];
    values: number[];
    compressedValues?: Uint8Array;
  }>;
  statistics: {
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
  };
  errorMessage: string;
}

export interface ProtoHealthResponse {
  status: string;
}

type Long = number;

export const codecs = {
  // Write
  WriteRequest: makeCodec<ProtoWriteRequest>("WriteRequest"),
  WriteResponse: makeCodec<ProtoWriteResponse>("WriteResponse"),

  // Query
  QueryRequest: makeCodec<ProtoQueryRequest>("QueryRequest"),
  QueryResponse: makeCodec<ProtoQueryResponse>("QueryResponse"),

  // Delete
  DeleteRequest: makeCodec<ProtoDeleteRequest>("DeleteRequest"),
  BatchDeleteRequest: makeCodec<ProtoBatchDeleteRequest>("BatchDeleteRequest"),
  DeleteResponse: makeCodec<ProtoDeleteResponse>("DeleteResponse"),

  // Metadata
  MeasurementsRequest: makeCodec<ProtoMeasurementsRequest>("MeasurementsRequest"),
  MeasurementsResponse: makeCodec<ProtoMeasurementsResponse>("MeasurementsResponse"),
  TagsRequest: makeCodec<ProtoTagsRequest>("TagsRequest"),
  TagsResponse: makeCodec<ProtoTagsResponse>("TagsResponse"),
  FieldsRequest: makeCodec<ProtoFieldsRequest>("FieldsRequest"),
  FieldsResponse: makeCodec<ProtoFieldsResponse>("FieldsResponse"),
  CardinalityRequest: makeCodec<ProtoCardinalityRequest>("CardinalityRequest"),
  CardinalityResponse: makeCodec<ProtoCardinalityResponse>("CardinalityResponse"),

  // Retention
  RetentionPutRequest: makeCodec<ProtoRetentionPutRequest>("RetentionPutRequest"),
  RetentionGetRequest: makeCodec<ProtoRetentionGetRequest>("RetentionGetRequest"),
  RetentionGetResponse: makeCodec<ProtoRetentionGetResponse>("RetentionGetResponse"),
  RetentionDeleteRequest: makeCodec<ProtoRetentionDeleteRequest>("RetentionDeleteRequest"),

  // Streaming
  SubscribeRequest: makeCodec<ProtoSubscribeRequest>("SubscribeRequest"),
  SubscriptionsResponse: makeCodec<ProtoSubscriptionsResponse>("SubscriptionsResponse"),
  StreamingBatch: makeCodec<{
    points: Array<{
      measurement: string;
      field: string;
      tags: Record<string, string>;
      timestamp: number;
      value: { doubleValue?: number; boolValue?: boolean; stringValue?: string; int64Value?: number };
    }>;
    sequenceId: number;
    label: string;
    isDrop: boolean;
    droppedCount: number;
  }>("StreamingBatch"),

  // Derived
  DerivedQueryRequest: makeCodec<ProtoDerivedQueryRequest>("DerivedQueryRequest"),
  DerivedQueryResponse: makeCodec<ProtoDerivedQueryResponse>("DerivedQueryResponse"),

  // Anomaly / Forecast
  AnomalyResponse: makeCodec<ProtoAnomalyResponse>("AnomalyResponse"),
  ForecastResponse: makeCodec<ProtoForecastResponse>("ForecastResponse"),

  // Health
  HealthResponse: makeCodec<ProtoHealthResponse>("HealthResponse"),
  StatusResponse: makeCodec<{ status: string; message: string; code: string }>("StatusResponse"),
  Empty: makeCodec<Record<string, never>>("Empty"),
};

/** Whether protobuf definitions have finished loading (enables sync codec path). */
export function isInitialized(): boolean {
  return loadedRoot !== null;
}

/** Pre-load the proto file so subsequent encode/decode calls are synchronous and fast. */
export async function init(): Promise<void> {
  await getRoot();
}
