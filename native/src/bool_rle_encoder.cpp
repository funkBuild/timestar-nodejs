// Boolean RLE encoder & decoder — synced with timestar v1.6.2 (bool_encoder_rle.cpp):
//   - Local 1024-byte stack staging buffer in boolEncode (eliminates per-run growth checks)
//   - Direct pointer fast path for 1-byte varints (< 128) in boolDecode

#include <napi.h>
#include "ts_buffer.hpp"
#include "napi_buffer_util.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <vector>

namespace {

inline uint64_t readVarintFast(const uint8_t*& ptr, const uint8_t* end) {
    if (ptr >= end) throw std::runtime_error("BoolRLE: unexpected end in varint");
    const uint8_t first = *ptr++;
    if ((first & 0x80) == 0) return first;
    uint64_t result = first & 0x7F;
    int shift = 7;
    while (ptr < end) {
        const uint8_t byte = *ptr++;
        result |= static_cast<uint64_t>(byte & 0x7F) << shift;
        if ((byte & 0x80) == 0) return result;
        shift += 7;
        if (shift >= 64) throw std::runtime_error("BoolRLE: varint overflow");
    }
    throw std::runtime_error("BoolRLE: truncated varint");
}

ts::Buffer boolEncode(const uint8_t* values, size_t n) {
    ts::Buffer buf;
    if (n == 0) return buf;
    buf.reserve(1 + n / 4);

    uint8_t chunk[1024];
    uint8_t* outPtr = chunk;
    auto flushChunk = [&]() {
        if (outPtr != chunk) {
            buf.append(chunk, static_cast<size_t>(outPtr - chunk));
            outPtr = chunk;
        }
    };
    auto emitVarint = [&](uint64_t v) {
        if (outPtr >= chunk + 1008) flushChunk();
        if (v < 0x80) {
            *outPtr++ = static_cast<uint8_t>(v);
        } else {
            while (v >= 0x80) {
                *outPtr++ = static_cast<uint8_t>(v | 0x80);
                v >>= 7;
            }
            *outPtr++ = static_cast<uint8_t>(v);
        }
    };

    uint8_t currentValue = values[0] != 0 ? 1 : 0;
    *outPtr++ = currentValue;
    uint64_t runLength = 1;

    for (size_t i = 1; i < n; ++i) {
        const uint8_t v = values[i] != 0 ? 1 : 0;
        if (v == currentValue) {
            ++runLength;
        } else {
            emitVarint(runLength);
            currentValue ^= 1;
            runLength = 1;
        }
    }
    emitVarint(runLength);
    flushChunk();
    return buf;
}

ts::Buffer boolDecode(const uint8_t* data, size_t len, size_t count) {
    if (count == 0) return ts::Buffer();
    if (len == 0) throw std::runtime_error("BoolRLE: empty input");

    // Pre-scan varint run lengths to determine exact decoded size <= count
    // (prevents upfront OOM if a caller passes a huge count against a tiny payload).
    const uint8_t* scan = data + 1;
    const uint8_t* const end = data + len;
    size_t actual_count = 0;
    while (actual_count < count && scan < end) {
        const uint64_t runLen = ((*scan & 0x80) == 0) ? *scan++ : readVarintFast(scan, end);
        const size_t rem = count - actual_count;
        actual_count += (runLen >= rem) ? rem : static_cast<size_t>(runLen);
    }
    if (actual_count == 0) return ts::Buffer();

    ts::Buffer out(actual_count);
    uint8_t* dst = out.grow_uninit(actual_count);
    size_t write_pos = 0;

    const uint8_t* ptr = data;
    uint8_t currentValue = (*ptr++ != 0) ? 1 : 0;
    size_t remaining = actual_count;

    while (remaining > 0 && ptr < end) {
        uint64_t runLen;
        const uint8_t first = *ptr;
        if ((first & 0x80) == 0) {
            runLen = first;
            ++ptr;
        } else {
            runLen = readVarintFast(ptr, end);
        }
        const size_t toEmit = (runLen >= remaining) ? remaining : static_cast<size_t>(runLen);
        if (toEmit <= 4) {
            for (size_t k = 0; k < toEmit; ++k) dst[write_pos + k] = currentValue;
        } else {
            std::memset(dst + write_pos, currentValue, toEmit);
        }
        write_pos += toEmit;
        remaining -= toEmit;
        currentValue ^= 1;
    }
    if (write_pos != actual_count) out.resize(write_pos);
    return out;
}

} // anonymous namespace

static Napi::Value BoolEncode(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 1 || !info[0].IsBuffer()) {
            Napi::TypeError::New(env, "Expected Buffer of uint8 values (0/1)").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        auto buf = info[0].As<Napi::Buffer<uint8_t>>();

        return ts::toNapiBuffer(env, boolEncode(buf.Data(), buf.Length()));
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

static Napi::Value BoolDecode(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 2 || !info[0].IsBuffer() || !info[1].IsNumber()) {
            Napi::TypeError::New(env, "Expected (Buffer, count)").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        auto buf = info[0].As<Napi::Buffer<uint8_t>>();
        const double countD = info[1].As<Napi::Number>().DoubleValue();
        if (!std::isfinite(countD) || countD < 0 || countD > static_cast<double>(UINT32_MAX)) {
            Napi::RangeError::New(env, "count must be a non-negative uint32").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        const size_t count = static_cast<size_t>(countD);

        return ts::toNapiBuffer(env, boolDecode(buf.Data(), buf.Length(), count));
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

Napi::Object InitBoolRLE(Napi::Env env, Napi::Object exports) {
    exports.Set("boolEncode", Napi::Function::New(env, BoolEncode));
    exports.Set("boolDecode", Napi::Function::New(env, BoolDecode));
    return exports;
}
