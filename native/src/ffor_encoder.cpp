// FFOR timestamp/integer encoder & decoder — synced with timestar v1.6.2
// (integer_encoder_ffor.cpp):
//   - 4-bank bit-width histogram (eliminates store-to-load forwarding stalls)
//   - Uninitialized output growth + no pre-zeroing memset before ffor_pack_u64
//   - Symbolic zero-delta block decode fast path (constant-interval progressions)
//   - Unaligned-safe word reads via Slice::readWordBytes

#include <napi.h>
#include "ts_buffer.hpp"
#include "napi_buffer_util.hpp"
#include "alp_ffor.hpp"

#if defined(_MSC_VER)
#include <intrin.h>
#endif

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <stdexcept>
#include <vector>

namespace {

constexpr size_t BLOCK_SIZE = 1024;

inline uint64_t zigzagEncode(int64_t x) noexcept {
    return (static_cast<uint64_t>(x) << 1) ^ static_cast<uint64_t>(x >> 63);
}

inline int64_t zigzagDecode(uint64_t y) noexcept {
    return static_cast<int64_t>((y >> 1) ^ -(y & 0x1));
}

inline uint8_t bitWidth64(uint64_t x) noexcept {
    if (x == 0) return 0;
#if defined(_MSC_VER)
    unsigned long idx = 0;
    _BitScanReverse64(&idx, x);
    return static_cast<uint8_t>(idx + 1);
#else
    return static_cast<uint8_t>(64 - __builtin_clzll(x));
#endif
}

inline void writeBlockHeader(ts::Buffer& buf, uint16_t block_count, uint8_t bw, uint16_t exc_count, uint64_t base) {
    const uint64_t w0 = static_cast<uint64_t>(block_count) |
                        (static_cast<uint64_t>(bw) << 11) |
                        (static_cast<uint64_t>(exc_count) << 18);
    buf.appendWord(w0);
    buf.appendWord(base);
}

struct BlockHeader {
    uint16_t block_count;
    uint8_t bw;
    uint16_t exc_count;
    uint64_t base;
};

inline BlockHeader readBlockHeader(ts::Slice& s) {
    const uint64_t w0 = s.readWord();
    const uint64_t base = s.readWord();
    return {
        static_cast<uint16_t>(w0 & 0x7FF),
        static_cast<uint8_t>((w0 >> 11) & 0x7F),
        static_cast<uint16_t>((w0 >> 18) & 0x3FF),
        base
    };
}

struct FFORScratch {
    std::vector<uint64_t> zigzag = std::vector<uint64_t>(BLOCK_SIZE);
    std::vector<uint64_t> clean = std::vector<uint64_t>(BLOCK_SIZE);
    std::vector<uint16_t> exc_positions;
    std::vector<uint64_t> exc_values;
    std::vector<uint64_t> int_zigzag;

    FFORScratch() {
        exc_positions.reserve(256);
        exc_values.reserve(256);
    }
};

static FFORScratch& getScratch() {
    static thread_local FFORScratch s;
    return s;
}

void encodeBlock(const uint64_t* values, size_t count, ts::Buffer& buf, uint64_t min_val, uint64_t max_val) {
    if (min_val == max_val) {
        writeBlockHeader(buf, static_cast<uint16_t>(count), 0, 0, min_val);
        return;
    }

    const uint8_t bw_full = bitWidth64(max_val - min_val);

    // 4-bank histogram eliminates store-to-load forwarding stalls on sorted runs
    std::array<uint16_t, 65> h0{}, h1{}, h2{}, h3{};
    size_t hi = 0;
    for (; hi + 4 <= count; hi += 4) {
        h0[bitWidth64(values[hi] - min_val)]++;
        h1[bitWidth64(values[hi + 1] - min_val)]++;
        h2[bitWidth64(values[hi + 2] - min_val)]++;
        h3[bitWidth64(values[hi + 3] - min_val)]++;
    }
    for (; hi < count; ++hi) {
        h0[bitWidth64(values[hi] - min_val)]++;
    }
    std::array<uint16_t, 65> bw_hist;
    for (size_t k = 0; k < 65; ++k) {
        bw_hist[k] = static_cast<uint16_t>(h0[k] + h1[k] + h2[k] + h3[k]);
    }

    std::array<uint16_t, 65> suffix{};
    for (int k = 63; k >= 0; --k) {
        suffix[k] = static_cast<uint16_t>(suffix[k + 1] + bw_hist[k + 1]);
    }

    const uint32_t max_exc = static_cast<uint32_t>(count / 4);
    size_t best_size = SIZE_MAX;
    uint8_t best_bw = bw_full;

    for (uint8_t cand = 0; cand <= bw_full; ++cand) {
        const uint32_t exc = suffix[cand];
        if (exc > max_exc) continue;
        const size_t ffor_bytes = alp::ffor_packed_words(count, cand) * 8;
        const size_t exc_pos_bytes = (exc > 0) ? (static_cast<size_t>(exc + 3) / 4) * 8 : 0;
        const size_t exc_val_bytes = static_cast<size_t>(exc) * 8;
        const size_t total = 16 + ffor_bytes + exc_pos_bytes + exc_val_bytes;
        if (total < best_size) { best_size = total; best_bw = cand; }
    }

    // No-exception fast path: pack straight from values, no pre-zeroing needed
    if (suffix[best_bw] == 0) {
        writeBlockHeader(buf, static_cast<uint16_t>(count), best_bw, 0, min_val);
        const size_t packed_words = alp::ffor_packed_words(count, best_bw);
        if (packed_words > 0) {
            uint8_t* dest = buf.grow_uninit(packed_words * sizeof(uint64_t));
            alp::ffor_pack_u64(values, count, min_val, best_bw, dest);
        }
        return;
    }

    // Exception path
    const uint64_t threshold = (best_bw >= 64) ? UINT64_MAX : (best_bw == 0) ? 0 : (1ULL << best_bw) - 1;
    auto& sc = getScratch();
    sc.exc_positions.clear();
    sc.exc_values.clear();
    sc.clean.resize(count);

    for (size_t i = 0; i < count; ++i) {
        const uint64_t delta = values[i] - min_val;
        if (delta > threshold) {
            sc.exc_positions.push_back(static_cast<uint16_t>(i));
            sc.exc_values.push_back(values[i]);
            sc.clean[i] = min_val;
        } else {
            sc.clean[i] = values[i];
        }
    }

    const uint16_t actual_exc = static_cast<uint16_t>(sc.exc_positions.size());
    writeBlockHeader(buf, static_cast<uint16_t>(count), best_bw, actual_exc, min_val);

    const size_t packed_words = alp::ffor_packed_words(count, best_bw);
    if (packed_words > 0) {
        uint8_t* dest = buf.grow_uninit(packed_words * sizeof(uint64_t));
        alp::ffor_pack_u64(sc.clean.data(), count, min_val, best_bw, dest);
    }

    if (actual_exc > 0) {
        const size_t pos_words = (actual_exc + 3) / 4;
        for (size_t w = 0; w < pos_words; ++w) {
            uint64_t word = 0;
            for (size_t j = 0; j < 4; ++j) {
                const size_t idx = w * 4 + j;
                if (idx < actual_exc) word |= static_cast<uint64_t>(sc.exc_positions[idx]) << (j * 16);
            }
            buf.appendWord(word);
        }
        buf.append(sc.exc_values.data(), actual_exc * sizeof(uint64_t));
    }
}

struct DecodedBlock {
    size_t count;
    bool zeroDelta;
};

DecodedBlock decodeBlockInto(ts::Slice& s, uint64_t* out) {
    const auto hdr = readBlockHeader(s);
    if (hdr.bw > 64) throw std::runtime_error("Corrupt FFOR block: bw > 64");
    if (hdr.block_count > BLOCK_SIZE) throw std::runtime_error("Corrupt FFOR block: count > BLOCK_SIZE");
    if (hdr.exc_count > hdr.block_count) throw std::runtime_error("Corrupt FFOR block: exc > count");

    // Symbolic zero-delta block: no payload or exceptions, every delta-of-delta is 0
    if (hdr.bw == 0 && hdr.base == 0 && hdr.exc_count == 0) {
        return {hdr.block_count, true};
    }

    if (hdr.bw == 0) {
        std::fill_n(out, hdr.block_count, hdr.base);
    } else {
        const size_t packed_words = alp::ffor_packed_words(hdr.block_count, hdr.bw);
        const uint8_t* packed_ptr = s.readWordBytes(packed_words);
        alp::ffor_unpack_u64(packed_ptr, hdr.block_count, hdr.base, hdr.bw, out);
    }

    if (hdr.exc_count > 0) {
        const size_t pos_words = (hdr.exc_count + 3) / 4;
        const uint8_t* pos_ptr = s.readWordBytes(pos_words);
        const uint8_t* val_ptr = s.readWordBytes(hdr.exc_count);
        for (size_t w = 0; w < pos_words; ++w) {
            uint64_t word;
            std::memcpy(&word, pos_ptr + w * 8, 8);
            const size_t base_idx = w * 4;
            const size_t remaining = hdr.exc_count - base_idx;
            const size_t cnt = remaining < 4 ? remaining : 4;
            for (size_t j = 0; j < cnt; ++j) {
                const uint16_t pos = static_cast<uint16_t>((word >> (j * 16)) & 0xFFFF);
                if (pos >= hdr.block_count) throw std::runtime_error("Corrupt FFOR: exc pos out of range");
                uint64_t val;
                std::memcpy(&val, val_ptr + (base_idx + j) * 8, 8);
                out[pos] = val;
            }
        }
    }
    return {hdr.block_count, false};
}

// Timestamp encode: delta-of-delta + zigzag + FFOR
ts::Buffer fforEncode(const uint64_t* values, size_t sz) {
    ts::Buffer buf;
    if (sz == 0) return buf;

    const size_t num_blocks = (sz + BLOCK_SIZE - 1) / BLOCK_SIZE;
    auto& scratch = getScratch();
    scratch.zigzag.resize(BLOCK_SIZE);

    buf.reserve(num_blocks * (16 + BLOCK_SIZE * 4));
    size_t val_idx = 0;

    for (size_t b = 0; b < num_blocks; ++b) {
        const size_t block_count = std::min(BLOCK_SIZE, sz - b * BLOCK_SIZE);
        uint64_t block_min = UINT64_MAX, block_max = 0;
        size_t zz_idx = 0;

        if (val_idx == 0) {
            uint64_t zz = values[0];
            scratch.zigzag[0] = zz;
            block_min = zz; block_max = zz;
            zz_idx = 1; val_idx = 1;

            if (zz_idx < block_count && val_idx < sz) {
                const uint64_t udelta = values[1] - values[0];
                zz = zigzagEncode(static_cast<int64_t>(udelta));
                scratch.zigzag[1] = zz;
                if (zz < block_min) block_min = zz;
                if (zz > block_max) block_max = zz;
                zz_idx = 2; val_idx = 2;
            }
        }

        uint64_t* const zz_out = scratch.zigzag.data();
        for (; zz_idx < block_count && val_idx < sz; ++zz_idx, ++val_idx) {
            const uint64_t d1 = values[val_idx] - values[val_idx - 1];
            const uint64_t d2 = values[val_idx - 1] - values[val_idx - 2];
            const uint64_t D = d1 - d2;
            const uint64_t zz = zigzagEncode(static_cast<int64_t>(D));
            zz_out[zz_idx] = zz;
            if (zz < block_min) block_min = zz;
            if (zz > block_max) block_max = zz;
        }

        if (block_min > block_max) { block_min = block_max = 0; }
        encodeBlock(zz_out, block_count, buf, block_min, block_max);
    }
    return buf;
}

// Pre-scan FFOR block headers to determine exact decodable value count <= expected_count
// (prevents upfront multi-hundred-MB allocation on crafted inputs with huge expected_count).
size_t countDecodableFforValues(const uint8_t* data, size_t len, size_t expected_count) {
    ts::Slice scan(data, len);
    size_t total = 0;
    while (total < expected_count && scan.remaining() >= 16) {
        const auto h = readBlockHeader(scan);
        if (h.block_count > BLOCK_SIZE) throw std::runtime_error("FFOR: block_count exceeds limit");
        if (h.bw > 64) throw std::runtime_error("FFOR: invalid bit width");
        if (h.exc_count > h.block_count) throw std::runtime_error("FFOR: exc_count exceeds block_count");
        const size_t packed_words = alp::ffor_packed_words(h.block_count, h.bw);
        const size_t pos_words = h.exc_count > 0 ? (h.exc_count * 2 + 7) / 8 : 0;
        const size_t payload_bytes = (packed_words + pos_words + h.exc_count) * 8;
        if (scan.remaining() < payload_bytes) throw std::runtime_error("FFOR: truncated block payload");
        scan.skip(payload_bytes);
        const size_t rem = expected_count - total;
        total += (h.block_count >= rem) ? rem : h.block_count;
    }
    return total;
}

// Decode with delta-of-delta reconstruction for timestamps (with symbolic zero-delta fast path).
ts::Buffer fforDecode(const uint8_t* data, size_t len, size_t expected_count) {
    if (expected_count == 0 || len < 16) return ts::Buffer();
    const size_t actual_count = countDecodableFforValues(data, len, expected_count);
    if (actual_count == 0) return ts::Buffer();
    expected_count = actual_count;

    ts::Slice s(data, len);
    ts::Buffer out(expected_count * sizeof(uint64_t));
    uint64_t* const values = reinterpret_cast<uint64_t*>(out.grow_uninit(expected_count * sizeof(uint64_t)));
    size_t write_idx = 0;

    alignas(64) uint64_t blockBuf[BLOCK_SIZE];
    uint64_t last_decoded = 0;
    uint64_t delta = 0;
    size_t global_idx = 0;

    while (write_idx < expected_count && s.remaining() >= 16) {
        const auto block = decodeBlockInto(s, blockBuf);
        const size_t remaining = expected_count - write_idx;
        const size_t block_count = std::min(block.count, remaining);

        if (block.zeroDelta) {
            if (global_idx == 0) last_decoded = 0;
            if (global_idx < 2) delta = 0;
            uint64_t* dst = values + write_idx;
            uint64_t cur = last_decoded;
            const uint64_t step = delta;
            for (size_t i = 0; i < block_count; ++i) {
                cur += step;
                dst[i] = cur;
            }
            last_decoded = cur;
            write_idx += block_count;
            global_idx += block_count;
            continue;
        }

        size_t local_i = 0;
        if (global_idx == 0 && local_i < block_count) {
            last_decoded = blockBuf[0];
            values[write_idx++] = last_decoded;
            local_i = 1;
            global_idx = 1;
        }
        if (global_idx == 1 && local_i < block_count) {
            delta = static_cast<uint64_t>(zigzagDecode(blockBuf[local_i]));
            last_decoded += delta;
            values[write_idx++] = last_decoded;
            ++local_i;
            global_idx = 2;
        }

        uint64_t* dst = values + write_idx;
        size_t out_i = 0;
        for (; local_i + 3 < block_count; local_i += 4, out_i += 4) {
            const uint64_t dd0 = static_cast<uint64_t>(zigzagDecode(blockBuf[local_i]));
            const uint64_t dd1 = static_cast<uint64_t>(zigzagDecode(blockBuf[local_i + 1]));
            const uint64_t dd2 = static_cast<uint64_t>(zigzagDecode(blockBuf[local_i + 2]));
            const uint64_t dd3 = static_cast<uint64_t>(zigzagDecode(blockBuf[local_i + 3]));
            delta += dd0; last_decoded += delta; dst[out_i] = last_decoded;
            delta += dd1; last_decoded += delta; dst[out_i + 1] = last_decoded;
            delta += dd2; last_decoded += delta; dst[out_i + 2] = last_decoded;
            delta += dd3; last_decoded += delta; dst[out_i + 3] = last_decoded;
        }
        for (; local_i < block_count; ++local_i, ++out_i) {
            delta += static_cast<uint64_t>(zigzagDecode(blockBuf[local_i]));
            last_decoded += delta;
            dst[out_i] = last_decoded;
        }
        write_idx += out_i;
        global_idx += out_i;
    }
    if (write_idx != expected_count) out.resize(write_idx * sizeof(uint64_t));
    return out;
}

// Integer encode: zigzag first, then delta-of-delta + FFOR (matches server's IntegerEncoder).
ts::Buffer integerEncode(const int64_t* values, size_t sz) {
    if (sz == 0) return ts::Buffer();

    auto& scratch = getScratch();
    struct IntScratchTrimGuard {
        std::vector<uint64_t>& vec;
        ~IntScratchTrimGuard() {
            constexpr size_t kMaxRetainedElems = 4 * 1024 * 1024;
            if (vec.capacity() > kMaxRetainedElems) {
                std::vector<uint64_t>().swap(vec);
            }
        }
    } trimGuard{scratch.int_zigzag};

    scratch.int_zigzag.resize(sz);
    uint64_t* const zz = scratch.int_zigzag.data();
    for (size_t i = 0; i < sz; ++i) {
        zz[i] = zigzagEncode(values[i]);
    }
    return fforEncode(zz, sz);
}

// Integer decode: delta-of-delta FFOR decode, then in-place zigzag decode.
ts::Buffer integerDecode(const uint8_t* data, size_t len, size_t expected_count) {
    auto decoded = fforDecode(data, len, expected_count);
    uint64_t* const ptr = reinterpret_cast<uint64_t*>(decoded.data());
    const size_t n = decoded.size() / sizeof(uint64_t);
    for (size_t i = 0; i < n; ++i) {
        const uint64_t y = ptr[i];
        ptr[i] = (y >> 1) ^ -(y & 0x1);
    }
    return decoded;
}

} // anonymous namespace

static bool parseNonNegativeCount(Napi::Env env, Napi::Value val, size_t& out) {
    if (!val.IsNumber()) {
        Napi::TypeError::New(env, "Expected non-negative integer count").ThrowAsJavaScriptException();
        return false;
    }
    const double d = val.As<Napi::Number>().DoubleValue();
    if (!std::isfinite(d) || d < 0 || d > static_cast<double>(UINT32_MAX)) {
        Napi::RangeError::New(env, "count must be a non-negative uint32").ThrowAsJavaScriptException();
        return false;
    }
    out = static_cast<size_t>(d);
    return true;
}

static Napi::Value TimestampEncode(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 1 || !info[0].IsBuffer()) {
            Napi::TypeError::New(env, "Expected Buffer of uint64 values").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        auto buf = info[0].As<Napi::Buffer<uint8_t>>();
        const size_t byte_len = buf.Length();
        if (byte_len % 8 != 0) {
            Napi::TypeError::New(env, "Buffer length must be multiple of 8").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        const size_t count = byte_len / 8;
        const uint64_t* values = nullptr;
        std::vector<uint64_t> alignedCopy;
        if (count > 0) {
            if (reinterpret_cast<uintptr_t>(buf.Data()) % alignof(uint64_t) == 0) {
                values = reinterpret_cast<const uint64_t*>(buf.Data());
            } else {
                alignedCopy.resize(count);
                std::memcpy(alignedCopy.data(), buf.Data(), byte_len);
                values = alignedCopy.data();
            }
        }

        return ts::toNapiBuffer(env, fforEncode(values, count));
    } catch (const Napi::Error& e) {
        e.ThrowAsJavaScriptException();
        return env.Undefined();
    } catch (const std::exception& e) {
        if (!env.IsExceptionPending()) {
            Napi::Error::New(env, e.what()).ThrowAsJavaScriptException();
        }
        return env.Undefined();
    }
}

static Napi::Value TimestampDecode(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 2 || !info[0].IsBuffer() || !info[1].IsNumber()) {
            Napi::TypeError::New(env, "Expected (Buffer, count)").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        auto buf = info[0].As<Napi::Buffer<uint8_t>>();
        size_t count = 0;
        if (!parseNonNegativeCount(env, info[1], count)) return env.Undefined();

        return ts::toNapiBuffer(env, fforDecode(buf.Data(), buf.Length(), count));
    } catch (const Napi::Error& e) {
        e.ThrowAsJavaScriptException();
        return env.Undefined();
    } catch (const std::exception& e) {
        if (!env.IsExceptionPending()) {
            Napi::Error::New(env, e.what()).ThrowAsJavaScriptException();
        }
        return env.Undefined();
    }
}

static Napi::Value IntegerEncode(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 1 || !info[0].IsBuffer()) {
            Napi::TypeError::New(env, "Expected Buffer of int64 values").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        auto buf = info[0].As<Napi::Buffer<uint8_t>>();
        const size_t byte_len = buf.Length();
        if (byte_len % 8 != 0) {
            Napi::TypeError::New(env, "Buffer length must be multiple of 8").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        const size_t count = byte_len / 8;
        const int64_t* values = nullptr;
        std::vector<int64_t> alignedCopy;
        if (count > 0) {
            if (reinterpret_cast<uintptr_t>(buf.Data()) % alignof(int64_t) == 0) {
                values = reinterpret_cast<const int64_t*>(buf.Data());
            } else {
                alignedCopy.resize(count);
                std::memcpy(alignedCopy.data(), buf.Data(), byte_len);
                values = alignedCopy.data();
            }
        }

        return ts::toNapiBuffer(env, integerEncode(values, count));
    } catch (const Napi::Error& e) {
        e.ThrowAsJavaScriptException();
        return env.Undefined();
    } catch (const std::exception& e) {
        if (!env.IsExceptionPending()) {
            Napi::Error::New(env, e.what()).ThrowAsJavaScriptException();
        }
        return env.Undefined();
    }
}

static Napi::Value IntegerDecode(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 2 || !info[0].IsBuffer() || !info[1].IsNumber()) {
            Napi::TypeError::New(env, "Expected (Buffer, count)").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        auto buf = info[0].As<Napi::Buffer<uint8_t>>();
        size_t count = 0;
        if (!parseNonNegativeCount(env, info[1], count)) return env.Undefined();

        return ts::toNapiBuffer(env, integerDecode(buf.Data(), buf.Length(), count));
    } catch (const Napi::Error& e) {
        e.ThrowAsJavaScriptException();
        return env.Undefined();
    } catch (const std::exception& e) {
        if (!env.IsExceptionPending()) {
            Napi::Error::New(env, e.what()).ThrowAsJavaScriptException();
        }
        return env.Undefined();
    }
}

Napi::Object InitFFOR(Napi::Env env, Napi::Object exports) {
    exports.Set("timestampEncode", Napi::Function::New(env, TimestampEncode));
    exports.Set("timestampDecode", Napi::Function::New(env, TimestampDecode));
    exports.Set("integerEncode", Napi::Function::New(env, IntegerEncode));
    exports.Set("integerDecode", Napi::Function::New(env, IntegerDecode));
    return exports;
}
