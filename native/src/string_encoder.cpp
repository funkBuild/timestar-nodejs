// String zstd encoder & decoder — synced with timestar v1.6.2 (string_encoder.cpp)
// plus zero-intermediate-std::string N-API encoding & decoding:
//   - Thread-local staging buffers with RAII high-water trim
//   - Direct JS string -> tlUncompBuf via napi_get_value_string_utf8
//   - Direct tlDecompBuf -> JS string via napi_create_string_utf8 (batched HandleScopes)
//   - Inline readVarIntFast with 1-byte (< 128) fast path

#include <napi.h>
#include "ts_buffer.hpp"
#include "napi_buffer_util.hpp"

#include <zstd.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

static constexpr uint32_t STRG_MAGIC = 0x53545247;
static constexpr uint32_t MAX_UNCOMPRESSED_SIZE = 256 * 1024 * 1024;
static constexpr size_t MAX_RETAINED_SCRATCH = 32 * 1024 * 1024;

struct ZstdCCtxDeleter { void operator()(ZSTD_CCtx* p) const { ZSTD_freeCCtx(p); } };
struct ZstdDCtxDeleter { void operator()(ZSTD_DCtx* p) const { ZSTD_freeDCtx(p); } };

static ZSTD_CCtx* getThreadCCtx() {
    static thread_local std::unique_ptr<ZSTD_CCtx, ZstdCCtxDeleter> ctx(ZSTD_createCCtx());
    if (!ctx) throw std::runtime_error("StringEncoder: failed to allocate ZSTD_CCtx");
    return ctx.get();
}
static ZSTD_DCtx* getThreadDCtx() {
    static thread_local std::unique_ptr<ZSTD_DCtx, ZstdDCtxDeleter> ctx(ZSTD_createDCtx());
    if (!ctx) throw std::runtime_error("StringEncoder: failed to allocate ZSTD_DCtx");
    return ctx.get();
}

static thread_local ts::Buffer tlUncompBuf;
static thread_local ts::Buffer tlCompBuf;
static thread_local ts::Buffer tlDecompBuf;

struct BufferScratchTrimGuard {
    ts::Buffer& buf;
    size_t maxCap;
    ~BufferScratchTrimGuard() {
        if (buf.capacity() > maxCap) {
            buf.clear();
            buf.shrink_to_fit();
        }
    }
};

inline size_t varIntSize(uint32_t v) noexcept {
    if (v < 0x80) return 1;
    if (v < 0x4000) return 2;
    if (v < 0x200000) return 3;
    if (v < 0x10000000) return 4;
    return 5;
}

inline uint8_t* writeVarIntPtr(uint8_t* dst, uint32_t value) noexcept {
    if (value < 0x80) {
        *dst++ = static_cast<uint8_t>(value);
        return dst;
    }
    do {
        *dst++ = static_cast<uint8_t>((value & 0x7F) | 0x80);
        value >>= 7;
    } while (value >= 0x80);
    *dst++ = static_cast<uint8_t>(value);
    return dst;
}

inline uint32_t readVarIntFast(const uint8_t*& p, const uint8_t* end) {
    if (p >= end) throw std::runtime_error("StringEncoder: truncated varint");
    uint8_t byte = *p++;
    if (byte < 0x80) return byte;
    uint32_t value = byte & 0x7F;
    uint32_t shift = 7;
    do {
        if (p >= end) throw std::runtime_error("StringEncoder: truncated varint");
        byte = *p++;
        value |= (uint32_t(byte & 0x7F) << shift);
        shift += 7;
        if (shift > 28) {
            if ((byte & 0x80) || (byte & 0x70))
                throw std::runtime_error("StringEncoder: varint overflow");
            break;
        }
    } while (byte & 0x80);
    return value;
}

} // anonymous namespace

static Napi::Value StringEnc(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 1 || !info[0].IsArray()) {
            Napi::TypeError::New(env, "Expected Array of strings").ThrowAsJavaScriptException();
            return env.Undefined();
        }

        napi_env rawEnv = env;
        napi_value arrVal = info[0];
        uint32_t count = 0;
        if (napi_get_array_length(rawEnv, arrVal, &count) != napi_ok) {
            if (!env.IsExceptionPending()) {
                Napi::Error::New(env, "StringEncoder: failed to read array length").ThrowAsJavaScriptException();
            }
            return env.Undefined();
        }

        // Canonical empty block (matches TimeStar server StringEncoder::encode)
        if (count == 0) {
            ts::Buffer out(16);
            out.appendU32(STRG_MAGIC);
            out.appendU32(0);
            out.appendU32(0);
            out.appendU32(0);
            return ts::toNapiBuffer(env, std::move(out));
        }

        // Every string requires at least a 1-byte varint length prefix.
        if (count > MAX_UNCOMPRESSED_SIZE) {
            Napi::RangeError::New(env, "StringEncoder: element count exceeds 256MB limit").ThrowAsJavaScriptException();
            return env.Undefined();
        }

        BufferScratchTrimGuard uncompGuard{tlUncompBuf, MAX_RETAINED_SCRATCH};
        BufferScratchTrimGuard compGuard{tlCompBuf, MAX_RETAINED_SCRATCH};

        // Single-pass encoding in batched V8 HandleScopes so large arrays (1M+ strings)
        // never accumulate Local<Value> handles or allocate a parallel napi_value vector.
        constexpr uint32_t kScopeBatch = 4096;
        tlUncompBuf.clear();
        if (tlUncompBuf.capacity() < static_cast<size_t>(count) * 4) {
            tlUncompBuf.reserve(std::min<size_t>(static_cast<size_t>(count) * 8, MAX_UNCOMPRESSED_SIZE + 1));
        }

        size_t uncompSize = 0;
        uint32_t i = 0;
        while (i < count) {
            napi_handle_scope scope = nullptr;
            if (napi_open_handle_scope(rawEnv, &scope) != napi_ok) {
                throw std::runtime_error("StringEncoder: failed to open handle scope");
            }
            const uint32_t batchEnd = std::min(count, i + kScopeBatch);
            try {
                for (; i < batchEnd; ++i) {
                    napi_value elem = nullptr;
                    if (napi_get_element(rawEnv, arrVal, i, &elem) != napi_ok) {
                        throw std::runtime_error("StringEncoder: failed to read array element");
                    }
                    napi_valuetype vtype = napi_undefined;
                    if (napi_typeof(rawEnv, elem, &vtype) != napi_ok || vtype != napi_string) {
                        napi_close_handle_scope(rawEnv, scope);
                        if (!env.IsExceptionPending()) {
                            Napi::TypeError::New(env, "StringEncoder: expected string element").ThrowAsJavaScriptException();
                        }
                        return env.Undefined();
                    }
                    size_t strLen = 0;
                    if (napi_get_value_string_utf8(rawEnv, elem, nullptr, 0, &strLen) != napi_ok) {
                        throw std::runtime_error("StringEncoder: failed to measure UTF-8 length");
                    }
                    if (strLen > MAX_UNCOMPRESSED_SIZE) {
                        throw std::runtime_error("StringEncoder: string exceeds 256MB limit");
                    }
                    const uint32_t u32Len = static_cast<uint32_t>(strLen);
                    const size_t varLen = varIntSize(u32Len);
                    const size_t needed = uncompSize + varLen + strLen;
                    if (needed > MAX_UNCOMPRESSED_SIZE) {
                        throw std::runtime_error("StringEncoder: uncompressed size exceeds 256MB limit");
                    }
                    // Reserve +1 byte for napi_get_value_string_utf8 trailing NUL without zero-fill
                    if (tlUncompBuf.capacity() < needed + 1) {
                        tlUncompBuf.reserve(needed + 1);
                    }
                    uint8_t* dst = writeVarIntPtr(tlUncompBuf.data() + uncompSize, u32Len);
                    if (strLen > 0) {
                        size_t written = 0;
                        if (napi_get_value_string_utf8(rawEnv, elem, reinterpret_cast<char*>(dst),
                                                       strLen + 1, &written) != napi_ok) {
                            throw std::runtime_error("StringEncoder: failed to read UTF-8 bytes");
                        }
                    }
                    uncompSize = needed;
                }
            } catch (...) {
                napi_close_handle_scope(rawEnv, scope);
                throw;
            }
            napi_close_handle_scope(rawEnv, scope);
        }

        const uint32_t u32Uncomp = static_cast<uint32_t>(uncompSize);
        const size_t compBound = ZSTD_compressBound(u32Uncomp);
        tlCompBuf.clear();
        tlCompBuf.reserve(compBound);
        const size_t compSize = ZSTD_compressCCtx(
            getThreadCCtx(), tlCompBuf.data(), compBound,
            tlUncompBuf.data(), u32Uncomp, 1);
        if (ZSTD_isError(compSize)) {
            throw std::runtime_error(std::string("zstd compress failed: ") + ZSTD_getErrorName(compSize));
        }

        ts::Buffer out(16 + compSize);
        out.appendU32(STRG_MAGIC);
        out.appendU32(u32Uncomp);
        out.appendU32(static_cast<uint32_t>(compSize));
        out.appendU32(count);
        out.append(tlCompBuf.data(), compSize);

        return ts::toNapiBuffer(env, std::move(out));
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

static Napi::Value StringDec(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
    if (info.Length() < 1 || !info[0].IsBuffer()) {
        Napi::TypeError::New(env, "Expected Buffer").ThrowAsJavaScriptException();
        return env.Undefined();
    }

    auto buf = info[0].As<Napi::Buffer<uint8_t>>();
    const uint8_t* data = buf.Data();
    const size_t len = buf.Length();
    if (len < 16) throw std::runtime_error("StringEncoder: too small for header");

    uint32_t magic, uncompSize, compSize, count;
    std::memcpy(&magic, data, 4);
    std::memcpy(&uncompSize, data + 4, 4);
    std::memcpy(&compSize, data + 8, 4);
    std::memcpy(&count, data + 12, 4);

    if (magic != STRG_MAGIC) throw std::runtime_error("StringEncoder: invalid magic");
    if (len - 16 < compSize) throw std::runtime_error("StringEncoder: truncated data");
    if (uncompSize > MAX_UNCOMPRESSED_SIZE) throw std::runtime_error("StringEncoder: uncompSize too large");

    napi_env rawEnv = env;
    if (uncompSize == 0) {
        return Napi::Array::New(env, 0);
    }

    BufferScratchTrimGuard decompGuard{tlDecompBuf, MAX_RETAINED_SCRATCH};
    tlDecompBuf.clear();
    tlDecompBuf.reserve(uncompSize);
    const size_t ret = ZSTD_decompressDCtx(
        getThreadDCtx(), tlDecompBuf.data(), uncompSize,
        data + 16, compSize);
    if (ZSTD_isError(ret))
        throw std::runtime_error(std::string("zstd decompress failed: ") + ZSTD_getErrorName(ret));
    if (ret != uncompSize)
        throw std::runtime_error("StringEncoder: decompressed size mismatch");

    const uint8_t* p = tlDecompBuf.data();
    const uint8_t* const end = p + uncompSize;
    const uint32_t safeCount = std::min(count, uncompSize);

    napi_value arr = nullptr;
    if (napi_create_array_with_length(rawEnv, safeCount, &arr) != napi_ok) {
        throw std::runtime_error("StringEncoder: failed to allocate result array");
    }

    constexpr uint32_t kScopeBatch = 4096;
    uint32_t emitted = 0;
    while (emitted < safeCount && p < end) {
        napi_handle_scope scope = nullptr;
        if (napi_open_handle_scope(rawEnv, &scope) != napi_ok) {
            throw std::runtime_error("StringEncoder: failed to open handle scope");
        }
        const uint32_t batchEnd = std::min(safeCount, emitted + kScopeBatch);
        try {
            for (; emitted < batchEnd && p < end; ++emitted) {
                const uint32_t strLen = readVarIntFast(p, end);
                if (strLen > static_cast<size_t>(end - p))
                    throw std::runtime_error("StringEncoder: invalid string length");
                napi_value jsStr = nullptr;
                if (napi_create_string_utf8(rawEnv, reinterpret_cast<const char*>(p), strLen, &jsStr) != napi_ok ||
                    napi_set_element(rawEnv, arr, emitted, jsStr) != napi_ok) {
                    throw std::runtime_error("StringEncoder: failed to populate JS string");
                }
                p += strLen;
            }
        } catch (...) {
            napi_close_handle_scope(rawEnv, scope);
            throw;
        }
        napi_close_handle_scope(rawEnv, scope);
    }

    if (emitted < safeCount) {
        napi_value lenKey = nullptr;
        napi_value lenVal = nullptr;
        if (napi_create_string_utf8(rawEnv, "length", 6, &lenKey) != napi_ok ||
            napi_create_uint32(rawEnv, emitted, &lenVal) != napi_ok ||
            napi_set_property(rawEnv, arr, lenKey, lenVal) != napi_ok) {
            throw std::runtime_error("StringEncoder: failed to trim result array length");
        }
    }

    return Napi::Value(env, arr);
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

Napi::Object InitString(Napi::Env env, Napi::Object exports) {
    exports.Set("stringEncode", Napi::Function::New(env, StringEnc));
    exports.Set("stringDecode", Napi::Function::New(env, StringDec));
    return exports;
}
