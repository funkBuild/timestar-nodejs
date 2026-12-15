import { describe, it, expect } from "vitest";
import {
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
} from "../src/compression";

// ============================================================================
// FFOR Timestamp Compression
// ============================================================================

describe("FFOR Timestamps", () => {
  it("roundtrips constant-interval timestamps", () => {
    const now = Date.now() * 1e6;
    const ts = Array.from({ length: 1000 }, (_, i) => now + i * 1e9);
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 1000);

    expect(decompressed).toHaveLength(1000);
    for (let i = 0; i < 1000; i++) {
      expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
    }
    // Constant interval should compress very well
    expect(compressed.length).toBeLessThan(ts.length * 8 / 10);
  });

  it("roundtrips jittered timestamps", () => {
    const now = Date.now() * 1e6;
    const ts = Array.from({ length: 500 }, (_, i) =>
      now + i * 1e9 + Math.floor(Math.random() * 1000)
    );
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 500);

    expect(decompressed).toHaveLength(500);
    for (let i = 0; i < 500; i++) {
      expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
    }
  });

  it("handles single value", () => {
    const ts = [1000000000];
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 1);
    expect(decompressed).toHaveLength(1);
    expect(Math.abs(ts[0] - decompressed[0])).toBeLessThan(2);
  });

  it("handles empty array", () => {
    const compressed = compressTimestamps([]);
    expect(compressed.length).toBe(0);
    const decompressed = decompressTimestamps(compressed, 0);
    expect(decompressed).toHaveLength(0);
  });

  it("handles multi-block (>1024 values)", () => {
    const now = Date.now() * 1e6;
    const ts = Array.from({ length: 2000 }, (_, i) => now + i * 1e9);
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 2000);
    expect(decompressed).toHaveLength(2000);
    for (let i = 0; i < 2000; i++) {
      expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
    }
  });
});

// ============================================================================
// FFOR Integer Compression
// ============================================================================

describe("FFOR Integers", () => {
  it("roundtrips small positive/negative integers", () => {
    const vals = Array.from({ length: 100 }, (_, i) => i - 50);
    const compressed = compressIntegers(vals);
    const decompressed = decompressIntegers(compressed, 100);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips large range integers", () => {
    const vals = Array.from({ length: 100 }, (_, i) =>
      Math.floor(Math.random() * 1000000) - 500000
    );
    const compressed = compressIntegers(vals);
    const decompressed = decompressIntegers(compressed, 100);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips all-identical values", () => {
    const vals = Array.from({ length: 500 }, () => 42);
    const compressed = compressIntegers(vals);
    const decompressed = decompressIntegers(compressed, 500);
    expect(decompressed).toEqual(vals);
  });

  it("achieves compression on typical data", () => {
    const vals = Array.from({ length: 1000 }, (_, i) =>
      Math.floor(Math.random() * 1000) - 500
    );
    const compressed = compressIntegers(vals);
    expect(compressed.length).toBeLessThan(vals.length * 8);
  });
});

// ============================================================================
// ALP Float Compression
// ============================================================================

describe("ALP Doubles", () => {
  it("roundtrips sensor-like decimal data losslessly", () => {
    const vals = Array.from({ length: 1000 }, (_, i) => 22.5 + (i % 10) * 0.1);
    const compressed = compressDoubles(vals);
    const decompressed = decompressDoubles(compressed);

    expect(decompressed).toHaveLength(1000);
    for (let i = 0; i < 1000; i++) {
      expect(decompressed[i]).toBe(vals[i]);
    }
    // Decimal sensor data should compress well with ALP
    expect(compressed.length).toBeLessThan(vals.length * 8 / 2);
  });

  it("roundtrips random doubles", () => {
    const vals = Array.from({ length: 100 }, () => Math.random() * 1000);
    const compressed = compressDoubles(vals);
    const decompressed = decompressDoubles(compressed);

    expect(decompressed).toHaveLength(100);
    for (let i = 0; i < 100; i++) {
      // ALP_RD fallback may be used but should still be lossless
      expect(decompressed[i]).toBe(vals[i]);
    }
  });

  it("handles special values: NaN, Infinity, -Infinity", () => {
    const vals = [NaN, Infinity, -Infinity, 0, -0, 42.5, 1e-10, 1e15];
    const compressed = compressDoubles(vals);
    const decompressed = decompressDoubles(compressed);

    expect(decompressed).toHaveLength(vals.length);
    expect(isNaN(decompressed[0])).toBe(true);
    expect(decompressed[1]).toBe(Infinity);
    expect(decompressed[2]).toBe(-Infinity);
    expect(decompressed[3]).toBe(0);
    // -0 check: 1/-0 === -Infinity
    expect(1 / decompressed[4]).toBe(-Infinity);
    expect(decompressed[5]).toBe(42.5);
  });

  it("handles empty array", () => {
    const compressed = compressDoubles([]);
    expect(compressed.length).toBe(0);
    const decompressed = decompressDoubles(compressed);
    expect(decompressed).toHaveLength(0);
  });

  it("handles single value", () => {
    const vals = [3.14];
    const compressed = compressDoubles(vals);
    const decompressed = decompressDoubles(compressed);
    expect(decompressed).toEqual(vals);
  });
});

// ============================================================================
// Boolean RLE Compression
// ============================================================================

describe("Boolean RLE", () => {
  it("roundtrips long runs", () => {
    const vals = [
      ...Array(500).fill(true),
      ...Array(300).fill(false),
      ...Array(200).fill(true),
    ];
    const compressed = compressBooleans(vals);
    const decompressed = decompressBooleans(compressed, 1000);

    expect(decompressed).toEqual(vals);
    // Long runs should compress extremely well
    expect(compressed.length).toBeLessThan(20);
  });

  it("roundtrips alternating values", () => {
    const vals = Array.from({ length: 100 }, (_, i) => i % 2 === 0);
    const compressed = compressBooleans(vals);
    const decompressed = decompressBooleans(compressed, 100);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips all-true", () => {
    const vals = Array(1000).fill(true);
    const compressed = compressBooleans(vals);
    const decompressed = decompressBooleans(compressed, 1000);
    expect(decompressed).toEqual(vals);
    expect(compressed.length).toBeLessThan(10);
  });

  it("roundtrips all-false", () => {
    const vals = Array(1000).fill(false);
    const compressed = compressBooleans(vals);
    const decompressed = decompressBooleans(compressed, 1000);
    expect(decompressed).toEqual(vals);
  });

  it("handles single value", () => {
    expect(decompressBooleans(compressBooleans([true]), 1)).toEqual([true]);
    expect(decompressBooleans(compressBooleans([false]), 1)).toEqual([false]);
  });

  it("handles empty array", () => {
    const compressed = compressBooleans([]);
    expect(compressed.length).toBe(0);
    const decompressed = decompressBooleans(compressed, 0);
    expect(decompressed).toHaveLength(0);
  });
});

// ============================================================================
// String zstd Compression
// ============================================================================

describe("String zstd", () => {
  it("roundtrips low-cardinality strings", () => {
    const vals = Array.from({ length: 100 }, (_, i) => "sensor_" + (i % 5));
    const compressed = compressStrings(vals);
    const decompressed = decompressStrings(compressed);
    expect(decompressed).toEqual(vals);
    // Low cardinality should compress well
    const rawSize = vals.reduce((a, s) => a + s.length, 0);
    expect(compressed.length).toBeLessThan(rawSize);
  });

  it("roundtrips high-cardinality strings", () => {
    const vals = Array.from({ length: 100 }, (_, i) => "unique_value_" + i);
    const compressed = compressStrings(vals);
    const decompressed = decompressStrings(compressed);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips empty strings", () => {
    const vals = ["", "", ""];
    const compressed = compressStrings(vals);
    const decompressed = decompressStrings(compressed);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips unicode strings", () => {
    const vals = ["こんにちは", "世界", "🌍🌎🌏"];
    const compressed = compressStrings(vals);
    const decompressed = decompressStrings(compressed);
    expect(decompressed).toEqual(vals);
  });

  it("handles empty array", () => {
    const compressed = compressStrings([]);
    expect(compressed.length).toBe(0);
    const decompressed = decompressStrings(compressed);
    expect(decompressed).toHaveLength(0);
  });

  it("handles single string", () => {
    const vals = ["hello world"];
    const compressed = compressStrings(vals);
    const decompressed = decompressStrings(compressed);
    expect(decompressed).toEqual(vals);
  });
});

// ============================================================================
// Compression Ratio Verification
// ============================================================================

describe("Compression Ratios", () => {
  it("FFOR achieves >50x on constant-interval timestamps", () => {
    const now = Date.now() * 1e6;
    const ts = Array.from({ length: 1000 }, (_, i) => now + i * 1e9);
    const compressed = compressTimestamps(ts);
    const ratio = (ts.length * 8) / compressed.length;
    console.log(`  FFOR constant timestamps: ${ts.length * 8} -> ${compressed.length} bytes (${ratio.toFixed(1)}x)`);
    expect(ratio).toBeGreaterThan(50);
  });

  it("ALP achieves >5x on decimal sensor data", () => {
    const vals = Array.from({ length: 1000 }, (_, i) => 22.5 + (i % 10) * 0.1);
    const compressed = compressDoubles(vals);
    const ratio = (vals.length * 8) / compressed.length;
    console.log(`  ALP decimal data: ${vals.length * 8} -> ${compressed.length} bytes (${ratio.toFixed(1)}x)`);
    expect(ratio).toBeGreaterThan(5);
  });

  it("Bool RLE achieves >100x on long runs", () => {
    const vals = [...Array(500).fill(true), ...Array(500).fill(false)];
    const compressed = compressBooleans(vals);
    const ratio = vals.length / compressed.length;
    console.log(`  Bool RLE runs: ${vals.length} -> ${compressed.length} bytes (${ratio.toFixed(1)}x)`);
    expect(ratio).toBeGreaterThan(100);
  });
});

// ============================================================================
// readFforTotalCount verification (indirect via compress/decompress roundtrip)
// ============================================================================

describe("readFforTotalCount verification", () => {
  const now = Date.now() * 1e6;

  it("roundtrips N=1 timestamps", () => {
    const ts = [now];
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 1);
    expect(decompressed).toHaveLength(1);
    expect(Math.abs(ts[0] - decompressed[0])).toBeLessThan(2);
  });

  it("roundtrips N=500 timestamps", () => {
    const ts = Array.from({ length: 500 }, (_, i) => now + i * 1e9);
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 500);
    expect(decompressed).toHaveLength(500);
    for (let i = 0; i < 500; i++) {
      expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
    }
  });

  it("roundtrips N=1024 timestamps (exactly one block)", () => {
    const ts = Array.from({ length: 1024 }, (_, i) => now + i * 1e9);
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 1024);
    expect(decompressed).toHaveLength(1024);
    for (let i = 0; i < 1024; i++) {
      expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
    }
  });

  it("roundtrips N=1025 timestamps (one full block + 1-element tail)", () => {
    const ts = Array.from({ length: 1025 }, (_, i) => now + i * 1e9);
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 1025);
    expect(decompressed).toHaveLength(1025);
    for (let i = 0; i < 1025; i++) {
      expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
    }
  });

  it("roundtrips N=2048 timestamps (exactly two blocks)", () => {
    const ts = Array.from({ length: 2048 }, (_, i) => now + i * 1e9);
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 2048);
    expect(decompressed).toHaveLength(2048);
    for (let i = 0; i < 2048; i++) {
      expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
    }
  });
});

// ============================================================================
// Extreme integer values
// ============================================================================

describe("Extreme integer values", () => {
  it("roundtrips boundary integers including MAX_SAFE_INTEGER and MIN_SAFE_INTEGER", () => {
    const vals = [0, 1, -1, 2147483647, -2147483648, Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER];
    const compressed = compressIntegers(vals);
    const decompressed = decompressIntegers(compressed, vals.length);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips 100 alternating MAX_SAFE_INTEGER and MIN_SAFE_INTEGER", () => {
    const vals = Array.from({ length: 100 }, (_, i) =>
      i % 2 === 0 ? Number.MAX_SAFE_INTEGER : Number.MIN_SAFE_INTEGER
    );
    const compressed = compressIntegers(vals);
    const decompressed = decompressIntegers(compressed, 100);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips 100 identical -2147483648 values", () => {
    const vals = Array.from({ length: 100 }, () => -2147483648);
    const compressed = compressIntegers(vals);
    const decompressed = decompressIntegers(compressed, 100);
    expect(decompressed).toEqual(vals);
  });
});

// ============================================================================
// Deterministic ALP_RD trigger
// ============================================================================

describe("Deterministic ALP_RD trigger", () => {
  it("roundtrips irrational multiples of PI losslessly via ALP_RD", () => {
    const vals = Array.from({ length: 300 }, (_, i) => Math.PI * (i + 1));
    const compressed = compressDoubles(vals);
    const decompressed = decompressDoubles(compressed);

    expect(decompressed).toHaveLength(300);
    for (let i = 0; i < 300; i++) {
      expect(decompressed[i]).toBe(vals[i]);
    }
  });
});

// ============================================================================
// Block boundary tests (1024 = one full block, 1025 = full block + 1 tail)
// ============================================================================

describe("Block boundary tests", () => {
  const now = Date.now() * 1e6;

  describe("timestamps", () => {
    it("roundtrips exactly 1024 values (one full block)", () => {
      const ts = Array.from({ length: 1024 }, (_, i) => now + i * 1e9);
      const compressed = compressTimestamps(ts);
      const decompressed = decompressTimestamps(compressed, 1024);
      expect(decompressed).toHaveLength(1024);
      for (let i = 0; i < 1024; i++) {
        expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
      }
    });

    it("roundtrips exactly 1025 values (full block + 1-element tail)", () => {
      const ts = Array.from({ length: 1025 }, (_, i) => now + i * 1e9);
      const compressed = compressTimestamps(ts);
      const decompressed = decompressTimestamps(compressed, 1025);
      expect(decompressed).toHaveLength(1025);
      for (let i = 0; i < 1025; i++) {
        expect(Math.abs(ts[i] - decompressed[i])).toBeLessThan(2);
      }
    });
  });

  describe("integers", () => {
    it("roundtrips exactly 1024 values (one full block)", () => {
      const vals = Array.from({ length: 1024 }, (_, i) => i - 512);
      const compressed = compressIntegers(vals);
      const decompressed = decompressIntegers(compressed, 1024);
      expect(decompressed).toEqual(vals);
    });

    it("roundtrips exactly 1025 values (full block + 1-element tail)", () => {
      const vals = Array.from({ length: 1025 }, (_, i) => i - 512);
      const compressed = compressIntegers(vals);
      const decompressed = decompressIntegers(compressed, 1025);
      expect(decompressed).toEqual(vals);
    });
  });

  describe("doubles", () => {
    it("roundtrips exactly 1024 values (one full block)", () => {
      const vals = Array.from({ length: 1024 }, (_, i) => 22.5 + (i % 10) * 0.1);
      const compressed = compressDoubles(vals);
      const decompressed = decompressDoubles(compressed);
      expect(decompressed).toHaveLength(1024);
      for (let i = 0; i < 1024; i++) {
        expect(decompressed[i]).toBe(vals[i]);
      }
    });

    it("roundtrips exactly 1025 values (full block + 1-element tail)", () => {
      const vals = Array.from({ length: 1025 }, (_, i) => 22.5 + (i % 10) * 0.1);
      const compressed = compressDoubles(vals);
      const decompressed = decompressDoubles(compressed);
      expect(decompressed).toHaveLength(1025);
      for (let i = 0; i < 1025; i++) {
        expect(decompressed[i]).toBe(vals[i]);
      }
    });
  });
});

// ============================================================================
// 64-bit precision (Q2/C1/C2)
//
// The number-returning decoders combine two uint32 reads instead of allocating
// a BigInt per element. These tests pin the required invariant: the result is
// value-identical to Number(bigint) for EVERY 64-bit value, including the
// nearest-even rounding beyond 2^53. The bigint decoders must be exact.
// ============================================================================

describe("64-bit precision", () => {
  // Deterministic 32-bit LCG for reproducible property tests
  function makeLcg(seed: number) {
    let s = seed >>> 0;
    return () => {
      s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
      return s;
    };
  }

  const U64_BOUNDARIES: bigint[] = [
    0n, 1n, 2n, 127n, 128n,
    2n ** 31n - 1n, 2n ** 31n, 2n ** 32n - 1n, 2n ** 32n, 2n ** 32n + 1n,
    2n ** 53n - 1n, 2n ** 53n, 2n ** 53n + 1n, 2n ** 53n + 2n, 2n ** 53n + 3n,
    2n ** 60n + 12345n,
    1_700_000_000_000_000_001n, // realistic ns timestamp, not representable as double
    2n ** 63n - 1n, 2n ** 63n, 2n ** 63n + 1n, 2n ** 64n - 1n,
  ];

  const I64_BOUNDARIES: bigint[] = [
    0n, 1n, -1n, 127n, -128n,
    2n ** 31n - 1n, -(2n ** 31n), 2n ** 32n - 1n, -(2n ** 32n),
    2n ** 53n - 1n, 2n ** 53n + 1n, -(2n ** 53n) - 1n, -(2n ** 53n) - 3n,
    2n ** 60n + 12345n, -(2n ** 60n) - 12345n,
    2n ** 63n - 1n, -(2n ** 63n),
  ];

  it("uint64 decode-as-number is value-identical to Number(bigint) at boundaries", () => {
    const compressed = compressTimestamps(U64_BOUNDARIES);
    const asNumbers = decompressTimestamps(compressed, U64_BOUNDARIES.length);
    for (let i = 0; i < U64_BOUNDARIES.length; i++) {
      expect(asNumbers[i]).toBe(Number(U64_BOUNDARIES[i]));
    }
  });

  it("int64 decode-as-number is value-identical to Number(bigint) at boundaries", () => {
    const compressed = compressIntegers(I64_BOUNDARIES);
    const asNumbers = decompressIntegers(compressed, I64_BOUNDARIES.length);
    for (let i = 0; i < I64_BOUNDARIES.length; i++) {
      expect(asNumbers[i]).toBe(Number(I64_BOUNDARIES[i]));
    }
  });

  it("property: random uint64 values decode-as-number identically to Number(bigint)", () => {
    const rng = makeLcg(0xC0FFEE);
    const vals: bigint[] = Array.from({ length: 4096 }, () => {
      // Vary magnitude: mask hi word by a random bit width to hit all ranges
      const hi = BigInt(rng() >>> (rng() % 33));
      return (hi << 32n) | BigInt(rng());
    });
    const asNumbers = decompressTimestamps(compressTimestamps(vals), vals.length);
    const asBigints = decompressTimestampsBigInt(compressTimestamps(vals), vals.length);
    for (let i = 0; i < vals.length; i++) {
      expect(asNumbers[i]).toBe(Number(vals[i]));
      expect(asBigints[i]).toBe(vals[i]);
    }
  });

  it("property: random int64 values decode-as-number identically to Number(bigint)", () => {
    const rng = makeLcg(0xDECAF);
    const vals: bigint[] = Array.from({ length: 4096 }, () => {
      const hi = BigInt(rng() >>> (rng() % 33));
      const u = (hi << 32n) | BigInt(rng());
      return BigInt.asIntN(64, u);
    });
    const asNumbers = decompressIntegers(compressIntegers(vals), vals.length);
    const asBigints = decompressIntegersBigInt(compressIntegers(vals), vals.length);
    for (let i = 0; i < vals.length; i++) {
      expect(asNumbers[i]).toBe(Number(vals[i]));
      expect(asBigints[i]).toBe(vals[i]);
    }
  });

  it("bigint int64 write values beyond 2^53 round-trip exactly (C1)", () => {
    const vals = [2n ** 60n + 12345n, -(2n ** 60n) - 12345n, 2n ** 63n - 1n, -(2n ** 63n), 42n];
    const decoded = decompressIntegersBigInt(compressIntegers(vals), vals.length);
    expect(decoded).toEqual(vals);
  });

  it("bigint timestamps beyond 2^53 round-trip exactly (C2)", () => {
    const ts = Array.from({ length: 500 }, (_, i) => 1_700_000_000_000_000_001n + BigInt(i) * 60_000_000_001n);
    const decoded = decompressTimestampsBigInt(compressTimestamps(ts), ts.length);
    expect(decoded).toEqual(ts);
  });

  it("number write path encodes identically to bigint write path (W2)", () => {
    // 2^60-magnitude doubles are spaced 256 apart; use representable offsets
    const base = 2 ** 60;
    const nums = [base, base + 256, base + 512, base + 1024];
    const bigs = nums.map(BigInt); // exact: each is representable
    expect(Buffer.compare(compressTimestamps(nums), compressTimestamps(bigs))).toBe(0);

    const inums = [-1, -4294967296, -9007199254740991, 9007199254740991, 0, 12345];
    const ibigs = inums.map(BigInt);
    expect(Buffer.compare(compressIntegers(inums), compressIntegers(ibigs))).toBe(0);
  });

  it("mixed number/bigint timestamp arrays encode consistently", () => {
    const mixed: Array<number | bigint> = [1_600_000_000_000_000, 1_600_000_060_000_000n, 1_600_000_120_000_000];
    const allBig = mixed.map((v) => BigInt(v));
    expect(Buffer.compare(compressTimestamps(mixed), compressTimestamps(allBig))).toBe(0);
  });
});

// ============================================================================
// Single-scalar verification
// ============================================================================

describe("Single-scalar verification", () => {
  it("roundtrips single double", () => {
    const vals = [42.5];
    const compressed = compressDoubles(vals);
    const decompressed = decompressDoubles(compressed);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips single integer zero", () => {
    const vals = [0];
    const compressed = compressIntegers(vals);
    const decompressed = decompressIntegers(compressed, 1);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips single negative integer", () => {
    const vals = [-1];
    const compressed = compressIntegers(vals);
    const decompressed = decompressIntegers(compressed, 1);
    expect(decompressed).toEqual(vals);
  });

  it("roundtrips single timestamp", () => {
    const ts = [Date.now() * 1e6];
    const compressed = compressTimestamps(ts);
    const decompressed = decompressTimestamps(compressed, 1);
    expect(decompressed).toHaveLength(1);
    expect(Math.abs(ts[0] - decompressed[0])).toBeLessThan(2);
  });

  it("roundtrips single boolean true", () => {
    const compressed = compressBooleans([true]);
    const decompressed = decompressBooleans(compressed, 1);
    expect(decompressed).toEqual([true]);
  });

  it("roundtrips single boolean false", () => {
    const compressed = compressBooleans([false]);
    const decompressed = decompressBooleans(compressed, 1);
    expect(decompressed).toEqual([false]);
  });

  it("roundtrips single string", () => {
    const vals = ["hello"];
    const compressed = compressStrings(vals);
    const decompressed = decompressStrings(compressed);
    expect(decompressed).toEqual(vals);
  });
});

// ============================================================================
// Upgraded v1.5 native encoder/decoder coverage & typed-array views
// ============================================================================

describe("v1.5 native codec coverage & zero-copy views", () => {
  it("FFOR roundtrips across every bit-width 1..64 (including bw=57 and 58..63)", () => {
    for (let bw = 1; bw <= 63; bw++) {
      const mask = (1n << BigInt(bw)) - 1n;
      const vals: bigint[] = [];
      let cur = 1000n;
      for (let i = 0; i < 130; i++) {
        // Construct deltas spanning exact bit-width bw
        const step = (BigInt(i * 37 + 1) * (mask / 131n + 1n)) & mask;
        cur = BigInt.asUintN(64, cur + step);
        vals.push(cur);
      }
      const compressed = compressTimestamps(vals);
      expect(countFforValues(compressed)).toBe(vals.length);
      const view = decompressTimestampsView(compressed);
      expect(view.length).toBe(vals.length);
      for (let i = 0; i < vals.length; i++) {
        expect(view[i]).toBe(vals[i]);
      }
    }
  });

  it("ALP emits SCHEME_ALP_DELTA on smooth decimal ramps and roundtrips losslessly across multiple blocks", () => {
    const vals = Array.from({ length: 2500 }, (_, i) => Math.round((20.0 + Math.sin(i / 40) * 5.0) * 100) / 100);
    const compressed = compressDoubles(vals);
    // Header word1 byte 4 is scheme: SCHEME_ALP_DELTA === 2
    const scheme = compressed[12];
    expect(scheme).toBe(2);
    const view = decompressDoublesView(compressed);
    expect(view.length).toBe(vals.length);
    for (let i = 0; i < vals.length; i++) {
      expect(view[i]).toBe(vals[i]);
    }
  });

  it("ALP_RD handles high-cardinality / float32-widened streams and specials losslessly", () => {
    const f32 = new Float32Array(2100);
    for (let i = 0; i < f32.length; i++) f32[i] = Math.sin(i * 0.123456) * 1e5 + Math.PI * i;
    const vals = Array.from(f32);
    vals[0] = NaN;
    vals[512] = Infinity;
    vals[1024] = -Infinity;
    vals[1536] = -0;
    const compressed = compressDoubles(vals);
    const decoded = decompressDoubles(compressed);
    expect(decoded.length).toBe(vals.length);
    expect(Number.isNaN(decoded[0])).toBe(true);
    expect(decoded[512]).toBe(Infinity);
    expect(decoded[1024]).toBe(-Infinity);
    expect(Object.is(decoded[1536], -0)).toBe(true);
    for (let i = 1; i < vals.length; i++) {
      if (i === 512 || i === 1024 || i === 1536) continue;
      expect(decoded[i]).toBe(vals[i]);
    }
  });

  it("zero-copy typed-array views match array decoders for timestamps, integers, doubles, and booleans", () => {
    const ts = Array.from({ length: 2050 }, (_, i) => 1_700_000_000_000_000_001n + BigInt(i) * 1_000_000_000n);
    const tsComp = compressTimestamps(ts);
    const tsView = decompressTimestampsView(tsComp);
    const tsHalves = decompressTimestampsHalves(tsComp);
    expect(tsView.length).toBe(ts.length);
    expect(tsHalves.length).toBe(ts.length * 2);
    for (let i = 0; i < ts.length; i++) {
      expect(tsView[i]).toBe(ts[i]);
      const reconstructed = (BigInt(tsHalves[2 * i + 1]) << 32n) | BigInt(tsHalves[2 * i]);
      expect(reconstructed).toBe(ts[i]);
    }

    const ints = Array.from({ length: 1500 }, (_, i) => BigInt(i - 750) * 100_000_000_003n);
    const intComp = compressIntegers(ints);
    const intView = decompressIntegersView(intComp);
    expect(intView.length).toBe(ints.length);
    for (let i = 0; i < ints.length; i++) expect(intView[i]).toBe(ints[i]);

    const bools = Array.from({ length: 1200 }, (_, i) => i % 5 < 2);
    const boolRaw = decompressBooleansRaw(compressBooleans(bools), bools.length);
    expect(boolRaw.length).toBe(bools.length);
    for (let i = 0; i < bools.length; i++) expect(boolRaw[i] !== 0).toBe(bools[i]);
  });

  it("strings handle multi-byte UTF-8 and >128 byte strings (multi-byte varints)", () => {
    const longStr = "🚀".repeat(60) + "a".repeat(300);
    const vals = ["", longStr, "short", longStr, "こんにちは世界".repeat(30), ""];
    const compressed = compressStrings(vals);
    expect(decompressStrings(compressed)).toEqual(vals);
  });

  it("defends against malformed / OOM-crafted native inputs, unaligned buffers, and empty string blocks", () => {
    // Empty string array produces valid empty roundtrip
    const emptyStrs = compressStrings([]);
    expect(decompressStrings(emptyStrs)).toEqual([]);

    // Crafted tiny FFOR buffer with huge expected_count must cap cleanly instead of OOMing
    expect(decompressTimestamps(Buffer.alloc(16), 1_000_000_000)).toEqual([]);
    expect(() => decompressTimestamps(Buffer.alloc(16), -5)).toThrow();
    expect(() => decompressIntegers(Buffer.alloc(16), -1)).toThrow();

    // Unaligned Uint8Array view into a larger ArrayBuffer still roundtrips cleanly
    const rawDoubles = new Float64Array([1.25, 2.5, 3.75, 5.0]);
    const padded = new Uint8Array(rawDoubles.byteLength + 3);
    padded.set(new Uint8Array(rawDoubles.buffer), 3);
    const unalignedComp = compressDoubles(Array.from(rawDoubles));
    const unalignedView = new Uint8Array(unalignedComp.byteLength + 1);
    unalignedView.set(unalignedComp, 1);
    expect(decompressDoubles(unalignedView.subarray(1))).toEqual([1.25, 2.5, 3.75, 5.0]);

    // Crafted tiny bool RLE buffer with huge count must cap cleanly instead of OOMing
    expect(decompressBooleans(Buffer.from([0x01, 0x05]), 1_000_000_000)).toEqual([true, true, true, true, true]);
    expect(() => decompressBooleans(Buffer.from([0x01, 0x05]), -1)).toThrow();

    // Crafted string block with absurd count header (> MAX_UNCOMPRESSED_SIZE) must reject before allocation
    const badStrHeader = Buffer.alloc(16);
    badStrHeader.writeUInt32LE(0x7fffffff, 0); // count
    badStrHeader.writeUInt32LE(0, 4); // uncompressed_size
    expect(() => decompressStrings(badStrHeader)).toThrow();

    // Truncated ALP block header claiming large count with no payload must reject before allocation
    const badAlp = Buffer.alloc(16);
    badAlp.writeBigUInt64LE(1024n, 0); // count = 1024
    badAlp.writeBigUInt64LE(0n, 8); // scheme = 0, bit_width = 0
    // Provide a valid-looking header but truncated second block
    const badAlp2 = Buffer.alloc(20);
    badAlp2.writeBigUInt64LE(1024n, 0);
    badAlp2.writeBigUInt64LE(BigInt(64) << 40n, 8); // bit_width = 64 requires 8192 bytes
    expect(() => decompressDoubles(badAlp2)).toThrow();
  });

  it("never produces detached ArrayBuffers on empty/short native outputs and handles fractional/corrupt edge cases", () => {
    // Valid empty ALP stream (16-byte header: ALP_MAGIC=0x414C5001, total_values=0, num_blocks=0, scheme=0)
    const emptyAlp = Buffer.alloc(16);
    emptyAlp.writeUInt32LE(0x414c5001, 0);
    expect(decompressDoubles(emptyAlp)).toEqual([]);
    const emptyAlpView = decompressDoublesView(emptyAlp);
    expect(emptyAlpView.length).toBe(0);
    expect(emptyAlpView.buffer.detached).toBe(false);

    // Unknown ALP scheme even with num_blocks=0 must throw
    const badSchemeAlp = Buffer.alloc(16);
    badSchemeAlp.writeUInt32LE(0x414c5001, 0);
    badSchemeAlp[12] = 99;
    expect(() => decompressDoubles(badSchemeAlp)).toThrow();

    // Short (<16 byte) FFOR payload with count > 0 must not crash with detached ArrayBuffer
    const shortFfor = Buffer.from([1, 2, 3, 4]);
    expect(decompressTimestamps(shortFfor, 5)).toEqual([]);
    expect(decompressTimestampsBigInt(shortFfor, 5)).toEqual([]);
    expect(decompressTimestampsView(shortFfor, 5).length).toBe(0);
    expect(decompressTimestampsHalves(shortFfor, 5).length).toBe(0);
    expect(decompressIntegers(shortFfor, 5)).toEqual([]);
    expect(decompressIntegersBigInt(shortFfor, 5)).toEqual([]);
    expect(decompressIntegersView(shortFfor, 5).length).toBe(0);

    // 1-byte header-only BoolRLE payload must not return detached ArrayBuffer
    const hdrOnlyBool = Buffer.from([0x01]);
    const rawBool = decompressBooleansRaw(hdrOnlyBool, 5);
    expect(rawBool.length).toBe(0);
    expect(rawBool.buffer.detached).toBe(false);

    // Negative fractional integer must truncate toward zero (not corrupt by -2^32)
    const fracComp = compressIntegers([-4294967296.5, -1.9, 1.9]);
    expect(decompressIntegers(fracComp, 3)).toEqual([-4294967296, -1, 1]);

    // countFforValues must validate block header & payload length before adding blockCount
    const truncFfor = Buffer.alloc(16);
    truncFfor.writeUInt32LE(1024 | (10 << 11), 0); // claims 1024 vals at bw=10 (needs 1296 bytes)
    expect(countFforValues(truncFfor)).toBe(0);
    const corruptFfor = Buffer.alloc(16);
    corruptFfor.writeUInt32LE(2047 | (127 << 11), 0);
    expect(countFforValues(corruptFfor)).toBe(0);
  });
});
