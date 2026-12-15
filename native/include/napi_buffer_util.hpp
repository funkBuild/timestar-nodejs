#pragma once

#include <napi.h>
#include "ts_buffer.hpp"
#include <memory>

namespace ts {

inline void releaseTsBuffer(Napi::Env, void*, void* hint) {
    delete static_cast<ts::Buffer*>(hint);
}

// Wrap a ts::Buffer into a zero-copy Napi::Buffer without:
//  - passing (nullptr, 0) to napi_create_external_buffer (which creates a
//    detached ArrayBuffer in Node v24/V8 and triggers finalizer churn), or
//  - pinning huge slack capacity onto a tiny decoded result invisible to V8 GC.
inline Napi::Buffer<uint8_t> toNapiBuffer(Napi::Env env, ts::Buffer&& buf) {
    if (buf.empty()) {
        return Napi::Buffer<uint8_t>::New(env, 0);
    }
    if (buf.capacity() > 64 * 1024 && buf.capacity() > buf.size() * 2) {
        buf.shrink_to_fit();
    }
    auto owned = std::make_unique<ts::Buffer>(std::move(buf));
    auto res = Napi::Buffer<uint8_t>::New(
        env, owned->data(), owned->size(), releaseTsBuffer, owned.get());
    owned.release();
    return res;
}

} // namespace ts
