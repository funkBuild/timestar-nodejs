export { TimestarClient, TimestarError } from "./client";
export type { TimestarErrorOptions } from "./errors";
export { DocDbClient, DocCollection, isIdempotentDocUpdate } from "./docdb";
export { DocChangeHub } from "./docdb_subscriptions";
export { RecoveryCoordinator } from "./recovery";
export { codecs, init as initProto, isInitialized as isProtoInitialized } from "./proto";
export type {
  AsyncProtoCodec,
  ProtoQueryResponse,
  ProtoSeriesResult,
  ProtoFieldData,
  ProtoQueryStatistics,
} from "./proto";
export {
  countFforValues,
  compressTimestamps,
  decompressTimestamps,
  decompressTimestampsBigInt,
  decompressTimestampsView,
  decompressTimestampsHalves,
  compressDoubles,
  decompressDoubles,
  decompressDoublesView,
  compressIntegers,
  decompressIntegers,
  decompressIntegersBigInt,
  decompressIntegersView,
  compressBooleans,
  decompressBooleans,
  decompressBooleansRaw,
  compressStrings,
  decompressStrings,
} from "./compression";
export type {
  // Client & retry options
  TimestarClientOptions,
  RequestOptions,
  RetryOptions,
  RecoveryState,
  RecoveryStateEvent,
  RetryEvent,

  // Write
  FieldValue,
  WriteField,
  WritePoint,
  WriteRequest,
  WriteResponse,

  // Query
  QueryOptions,
  QueryRawOptions,
  QueryRawResponse,
  FieldData,
  SeriesResult,
  QueryStatistics,
  QueryResponse,

  // Delete
  DeleteRequestItem,
  DeleteResponse,

  // Metadata
  MeasurementsOptions,
  MeasurementsResponse,
  TagsOptions,
  TagsResponse,
  FieldInfo,
  FieldsResponse,
  TagCardinality,
  CardinalityResponse,

  // Retention
  DownsampleMethod,
  DownsamplePolicy,
  RetentionPolicy,
  RetentionGetResponse,

  // Streaming
  StreamQueryEntry,
  SubscribeRequest,
  StreamingDataPoint,
  StreamingBatch,
  SubscriptionStats,
  SubscriptionsResponse,

  // Derived
  DerivedQueryOptions,
  DerivedQueryStatistics,
  DerivedSeries,
  DerivedQueryResponse,

  // Anomaly
  AnomalyAlgorithm,
  AnomalySeasonality,
  AnomalySeriesPiece,
  AnomalyStatistics,
  AnomalyResponse,

  // Forecast
  ForecastAlgorithm,
  ForecastSeriesPiece,
  ForecastStatistics,
  ForecastResponse,

  // Health
  HealthResponse,

  // DocumentDB
  DocObject,
  DocDocument,
  DocQueryOperator,
  DocQueryFilter,
  DocUpdateOperators,
  DocInsertOptions,
  DocQueryOptions,
  DocUpdateOptions,
  DocDeleteOptions,
  DocWriteResult,
  DocQueryExplain,
  DocQueryResult,
  DocIndexInfo,
  DocIndexUsage,
  DocIndexesResponse,
  DocChangeOperation,
  DocChangeEvent,
  DocChangeStreamEvent,
  DocSubscribeOptions,
  DocWatchOptions,
} from "./types";
