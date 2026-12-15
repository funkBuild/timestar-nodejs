#pragma once
// Thin buffer primitives replacing AlignedBuffer / Slice from the tsdb codebase.
// Uses uninitialized growth (malloc/realloc) to avoid redundant zero-fills on
// hot compression paths while preserving 16-byte malloc alignment.

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>
#include <stdexcept>

namespace ts {

// Simple growable byte buffer with uninitialized growth (replaces AlignedBuffer).
class Buffer {
public:
    Buffer() = default;
    explicit Buffer(size_t initial_capacity) {
        if (initial_capacity > 0) {
            reserve(initial_capacity);
        }
    }

    ~Buffer() {
        std::free(data_);
    }

    Buffer(const Buffer&) = delete;
    Buffer& operator=(const Buffer&) = delete;

    Buffer(Buffer&& other) noexcept
        : data_(other.data_), size_(other.size_), cap_(other.cap_) {
        other.data_ = nullptr;
        other.size_ = 0;
        other.cap_ = 0;
    }

    Buffer& operator=(Buffer&& other) noexcept {
        if (this != &other) {
            std::free(data_);
            data_ = other.data_;
            size_ = other.size_;
            cap_ = other.cap_;
            other.data_ = nullptr;
            other.size_ = 0;
            other.cap_ = 0;
        }
        return *this;
    }

    void reserve(size_t new_cap) {
        if (new_cap <= cap_) return;
        size_t target = cap_ == 0 ? 64 : cap_;
        while (target < new_cap) {
            if (target > (SIZE_MAX >> 1)) {
                target = new_cap;
                break;
            }
            target <<= 1;
        }
        auto* p = static_cast<uint8_t*>(std::realloc(data_, target));
        if (!p) throw std::bad_alloc();
        data_ = p;
        cap_ = target;
    }

    // Ensure room for N more bytes without zero-initializing; return pointer to start.
    uint8_t* grow_uninit(size_t n) {
        if (n == 0) return data_ + size_;
        if (n > SIZE_MAX - size_) throw std::bad_alloc();
        const size_t needed = size_ + n;
        if (needed > cap_) {
            reserve(needed);
        }
        uint8_t* ptr = data_ + size_;
        size_ = needed;
        return ptr;
    }

    // Alias kept for compatibility.
    uint8_t* grow(size_t n) { return grow_uninit(n); }

    void append(const void* src, size_t len) {
        if (len == 0) return;
        uint8_t* dst = grow_uninit(len);
        std::memcpy(dst, src, len);
    }

    void appendWord(uint64_t word) {
        append(&word, sizeof(word));
    }

    void appendU32(uint32_t val) {
        append(&val, sizeof(val));
    }

    void appendU8(uint8_t val) {
        if (size_ == cap_) reserve(size_ + 1);
        data_[size_++] = val;
    }

    void resize(size_t n) {
        if (n > cap_) reserve(n);
        if (n > size_) std::memset(data_ + size_, 0, n - size_);
        size_ = n;
    }

    void shrink_to_fit() noexcept {
        if (size_ == cap_) return;
        if (size_ == 0) {
            std::free(data_);
            data_ = nullptr;
            cap_ = 0;
            return;
        }
        auto* p = static_cast<uint8_t*>(std::realloc(data_, size_));
        if (p) {
            data_ = p;
            cap_ = size_;
        }
    }

    void clear() noexcept { size_ = 0; }

    uint8_t* data() noexcept { return data_; }
    const uint8_t* data() const noexcept { return data_; }
    size_t size() const noexcept { return size_; }
    size_t capacity() const noexcept { return cap_; }
    bool empty() const noexcept { return size_ == 0; }

private:
    uint8_t* data_ = nullptr;
    size_t size_ = 0;
    size_t cap_ = 0;
};

// Read-only view over a byte buffer (replaces Slice).
class Slice {
public:
    Slice() : ptr_(nullptr), end_(nullptr) {}
    Slice(const uint8_t* data, size_t len) : ptr_(data), end_(data + len) {}

    uint64_t readWord() {
        if (static_cast<size_t>(end_ - ptr_) < 8)
            throw std::runtime_error("Slice: read past end");
        uint64_t val;
        std::memcpy(&val, ptr_, 8);
        ptr_ += 8;
        return val;
    }

    uint32_t readU32() {
        if (static_cast<size_t>(end_ - ptr_) < 4)
            throw std::runtime_error("Slice: read past end");
        uint32_t val;
        std::memcpy(&val, ptr_, 4);
        ptr_ += 4;
        return val;
    }

    uint8_t readU8() {
        if (ptr_ >= end_)
            throw std::runtime_error("Slice: read past end");
        return *ptr_++;
    }

    // Advance by N * 8 bytes and return raw byte pointer (safe for unaligned access via memcpy).
    const uint8_t* readWordBytes(size_t n) {
        const size_t bytes = n * 8;
        if (bytes / 8 != n || static_cast<size_t>(end_ - ptr_) < bytes)
            throw std::runtime_error("Slice: read past end");
        const uint8_t* result = ptr_;
        ptr_ += bytes;
        return result;
    }

    const uint64_t* readWords(size_t n) {
        return reinterpret_cast<const uint64_t*>(readWordBytes(n));
    }

    void skip(size_t n) {
        if (static_cast<size_t>(end_ - ptr_) < n)
            throw std::runtime_error("Slice: skip past end");
        ptr_ += n;
    }

    const uint8_t* ptr() const noexcept { return ptr_; }
    const uint8_t* end() const noexcept { return end_; }
    size_t remaining() const noexcept { return static_cast<size_t>(end_ - ptr_); }
    bool empty() const noexcept { return ptr_ >= end_; }

private:
    const uint8_t* ptr_;
    const uint8_t* end_;
};

} // namespace ts
