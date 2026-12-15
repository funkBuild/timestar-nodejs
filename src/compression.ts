// Wrapper around the native compression addon.

import * as path from "path";

interface NativeAddon {
  timestampEncode(buf: Buffer): Buffer;
  timestampDecode(buf: Buffer, count: number): Buffer;
  integerEncode(buf: Buffer): Buffer;
  integerDecode(buf: Buffer, count: number): Buffer;
  doubleEncode(buf: Buffer): Buffer;
  doubleDecode(buf: Buffer): Buffer;
  boolEncode(buf: Buffer): Buffer;
  boolDecode(buf: Buffer, count: number): Buffer;
  stringEncode(values: string[]): Buffer;
  stringDecode(buf: Buffer): string[];
}

let addon: NativeAddon | null = null;

function getAddon(): NativeAddon {
  if (!addon) {
    const addonPath = path.resolve(__dirname, "..", "native", "build", "Release", "timestar_compression.node");
    addon = require(addonPath) as NativeAddon;
  }
  return addon;
}

function asBuffer(data: Uint8Array): Buffer {
  if (Buffer.isBuffer(data)) return data;
  return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
}

// ============================================================================
// FFOR header inspection
// ============================================================================

/**
 * Count the total number of values encoded in an FFOR-compressed blob by
 * scanning its 16-byte block headers (zero decompression).
 */
export function countFforValues(compressed: Uint8Array): number {
  if (compressed.length < 16) return 0;
  let total = 0;
  let offset = 0;
  while (offset + 16 <= compressed.length) {
    const lo = compressed[offset] | (compressed[offset + 1] << 8);
    const blockCount = lo & 0x7ff;
    if (blockCount > 1024) break;

    const bw = ((lo >> 11) & 0x7f) | ((compressed[offset + 2] & 0x3) << 5);
    if (bw > 64) break;
    const excCountLo = (compressed[offset + 2] >> 2) | (compressed[offset + 3] << 6);
    const excCount = excCountLo & 0x3ff;
    if (excCount > blockCount) break;

    const packedWords = bw === 0 ? 0 : (blockCount * bw + 63) >>> 6;
    const excPosWords = excCount > 0 ? (excCount + 3) >>> 2 : 0;
    const blockBytes = 16 + (packedWords + excPosWords + excCount) * 8;
    if (offset + blockBytes > compressed.length) break;

    total += blockCount;
    offset += blockBytes;
  }
  return total;
}

// ============================================================================
// uint64/int64 <-> number conversion helpers
// ============================================================================

const TWO_32 = 0x1_0000_0000;

function u64ToNumber(lo: number, hi: number): number {
  return hi * TWO_32 + lo;
}

function i64ToNumber(lo: number, hiSigned: number): number {
  return hiSigned * TWO_32 + lo;
}

// ============================================================================
// Timestamp compression (delta-of-delta + zigzag + FFOR)
// ============================================================================

export function compressTimestamps(timestamps: Array<number | bigint>): Buffer {
  if (timestamps.length === 0) return Buffer.alloc(0);
  const buf = Buffer.allocUnsafe(timestamps.length * 8);
  const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  for (let i = 0; i < timestamps.length; i++) {
    const ts = timestamps[i];
    if (typeof ts === "bigint") {
      view.setBigUint64(i * 8, BigInt.asUintN(64, ts), true);
    } else {
      const t = Math.trunc(ts);
      view.setUint32(i * 8, t >>> 0, true);
      view.setUint32(i * 8 + 4, Math.floor(t / TWO_32), true);
    }
  }
  return getAddon().timestampEncode(buf);
}

/**
 * Decode FFOR timestamps straight into a zero-copy BigUint64Array view over the
 * native decode buffer (no per-element JS BigInt allocation unless indexed).
 */
export function decompressTimestampsView(compressed: Uint8Array, count?: number): BigUint64Array {
  const n = count ?? countFforValues(compressed);
  if (n === 0 || compressed.length === 0) return new BigUint64Array(0);
  const decoded = getAddon().timestampDecode(asBuffer(compressed), n);
  if (decoded.byteLength === 0) return new BigUint64Array(0);
  const elemCount = decoded.byteLength / 8;
  if (decoded.byteOffset % 8 === 0) {
    return new BigUint64Array(decoded.buffer, decoded.byteOffset, elemCount);
  }
  const copy = new Uint8Array(decoded.byteLength);
  copy.set(decoded);
  return new BigUint64Array(copy.buffer, 0, elemCount);
}

/**
 * Decode FFOR timestamps straight into a zero-copy Uint32Array of little-endian
 * (lo, hi) 32-bit pairs — useful for scanning millions of ns timestamps with
 * zero BigInt allocations (matches iot-core encoded_query.js).
 */
export function decompressTimestampsHalves(compressed: Uint8Array, count?: number): Uint32Array {
  const n = count ?? countFforValues(compressed);
  if (n === 0 || compressed.length === 0) return new Uint32Array(0);
  const decoded = getAddon().timestampDecode(asBuffer(compressed), n);
  if (decoded.byteLength === 0) return new Uint32Array(0);
  const u32Count = decoded.byteLength / 4;
  if (decoded.byteOffset % 4 === 0) {
    return new Uint32Array(decoded.buffer, decoded.byteOffset, u32Count);
  }
  const copy = new Uint8Array(decoded.byteLength);
  copy.set(decoded);
  return new Uint32Array(copy.buffer, 0, u32Count);
}

export function decompressTimestamps(compressed: Uint8Array, count: number): number[] {
  if (count === 0 || compressed.length === 0) return [];
  const decoded = getAddon().timestampDecode(asBuffer(compressed), count);
  if (decoded.byteLength === 0) return [];
  const actual = decoded.byteLength / 8;
  const view = new DataView(decoded.buffer, decoded.byteOffset, decoded.byteLength);
  const result: number[] = new Array(actual);
  for (let i = 0; i < actual; i++) {
    result[i] = u64ToNumber(view.getUint32(i * 8, true), view.getUint32(i * 8 + 4, true));
  }
  return result;
}

export function decompressTimestampsBigInt(compressed: Uint8Array, count: number): bigint[] {
  if (count === 0 || compressed.length === 0) return [];
  const decoded = getAddon().timestampDecode(asBuffer(compressed), count);
  if (decoded.byteLength === 0) return [];
  const actual = decoded.byteLength / 8;
  const view = new DataView(decoded.buffer, decoded.byteOffset, decoded.byteLength);
  const result: bigint[] = new Array(actual);
  for (let i = 0; i < actual; i++) {
    result[i] = view.getBigUint64(i * 8, true);
  }
  return result;
}

// ============================================================================
// Double compression (ALP)
// ============================================================================

export function compressDoubles(values: number[] | Float64Array): Buffer {
  if (values.length === 0) return Buffer.alloc(0);
  if (values instanceof Float64Array) {
    return getAddon().doubleEncode(Buffer.from(values.buffer, values.byteOffset, values.byteLength));
  }
  const f64 = new Float64Array(values.length);
  for (let i = 0; i < values.length; i++) f64[i] = values[i];
  return getAddon().doubleEncode(Buffer.from(f64.buffer, f64.byteOffset, f64.byteLength));
}

/**
 * Decode ALP doubles straight into a zero-copy Float64Array view over the
 * native decode buffer.
 */
export function decompressDoublesView(compressed: Uint8Array): Float64Array {
  if (compressed.length === 0) return new Float64Array(0);
  const decoded = getAddon().doubleDecode(asBuffer(compressed));
  if (decoded.byteLength === 0) return new Float64Array(0);
  const elemCount = decoded.byteLength / 8;
  if (decoded.byteOffset % 8 === 0) {
    return new Float64Array(decoded.buffer, decoded.byteOffset, elemCount);
  }
  const copy = new Uint8Array(decoded.byteLength);
  copy.set(decoded);
  return new Float64Array(copy.buffer, 0, elemCount);
}

export function decompressDoubles(compressed: Uint8Array): number[] {
  if (compressed.length === 0) return [];
  const f64 = decompressDoublesView(compressed);
  const result = new Array<number>(f64.length);
  for (let i = 0; i < f64.length; i++) result[i] = f64[i];
  return result;
}

// ============================================================================
// Integer compression (zigzag + FFOR)
// ============================================================================

export function compressIntegers(values: Array<number | bigint>): Buffer {
  if (values.length === 0) return Buffer.alloc(0);
  const buf = Buffer.allocUnsafe(values.length * 8);
  const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    if (typeof v === "bigint") {
      view.setBigInt64(i * 8, BigInt.asIntN(64, v), true);
    } else {
      const t = Math.trunc(v);
      view.setUint32(i * 8, t >>> 0, true);
      view.setInt32(i * 8 + 4, Math.floor(t / TWO_32), true);
    }
  }
  return getAddon().integerEncode(buf);
}

/**
 * Decode FFOR int64 values straight into a zero-copy BigInt64Array view.
 */
export function decompressIntegersView(compressed: Uint8Array, count?: number): BigInt64Array {
  const n = count ?? countFforValues(compressed);
  if (n === 0 || compressed.length === 0) return new BigInt64Array(0);
  const decoded = getAddon().integerDecode(asBuffer(compressed), n);
  if (decoded.byteLength === 0) return new BigInt64Array(0);
  const elemCount = decoded.byteLength / 8;
  if (decoded.byteOffset % 8 === 0) {
    return new BigInt64Array(decoded.buffer, decoded.byteOffset, elemCount);
  }
  const copy = new Uint8Array(decoded.byteLength);
  copy.set(decoded);
  return new BigInt64Array(copy.buffer, 0, elemCount);
}

export function decompressIntegers(compressed: Uint8Array, count: number): number[] {
  if (count === 0 || compressed.length === 0) return [];
  const decoded = getAddon().integerDecode(asBuffer(compressed), count);
  if (decoded.byteLength === 0) return [];
  const actual = decoded.byteLength / 8;
  const view = new DataView(decoded.buffer, decoded.byteOffset, decoded.byteLength);
  const result: number[] = new Array(actual);
  for (let i = 0; i < actual; i++) {
    result[i] = i64ToNumber(view.getUint32(i * 8, true), view.getInt32(i * 8 + 4, true));
  }
  return result;
}

export function decompressIntegersBigInt(compressed: Uint8Array, count: number): bigint[] {
  if (count === 0 || compressed.length === 0) return [];
  const decoded = getAddon().integerDecode(asBuffer(compressed), count);
  if (decoded.byteLength === 0) return [];
  const actual = decoded.byteLength / 8;
  const view = new DataView(decoded.buffer, decoded.byteOffset, decoded.byteLength);
  const result: bigint[] = new Array(actual);
  for (let i = 0; i < actual; i++) {
    result[i] = view.getBigInt64(i * 8, true);
  }
  return result;
}

// ============================================================================
// Boolean compression (RLE)
// ============================================================================

export function compressBooleans(values: boolean[]): Buffer {
  if (values.length === 0) return Buffer.alloc(0);
  const buf = Buffer.allocUnsafe(values.length);
  for (let i = 0; i < values.length; i++) buf[i] = values[i] ? 1 : 0;
  return getAddon().boolEncode(buf);
}

/**
 * Decode RLE booleans straight into a zero-copy Uint8Array (0/1 bytes).
 */
export function decompressBooleansRaw(compressed: Uint8Array, count: number): Uint8Array {
  if (count === 0 || compressed.length === 0) return new Uint8Array(0);
  return getAddon().boolDecode(asBuffer(compressed), count);
}

export function decompressBooleans(compressed: Uint8Array, count: number): boolean[] {
  if (count === 0 || compressed.length === 0) return [];
  const decoded = getAddon().boolDecode(asBuffer(compressed), count);
  const result: boolean[] = new Array(decoded.length);
  for (let i = 0; i < decoded.length; i++) result[i] = decoded[i] !== 0;
  return result;
}

// ============================================================================
// String compression (zstd)
// ============================================================================

export function compressStrings(values: string[]): Buffer {
  if (values.length === 0) return Buffer.alloc(0);
  return getAddon().stringEncode(values);
}

export function decompressStrings(compressed: Uint8Array): string[] {
  if (compressed.length === 0) return [];
  return getAddon().stringDecode(asBuffer(compressed));
}
