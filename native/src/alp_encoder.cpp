// ALP float encoder & decoder — synced with timestar v1.6.2 (alp_encoder.cpp,
// alp_rd.cpp, alp_decoder.cpp). Portable C++17 (no Highway SIMD dependency).

#include <napi.h>
#include "ts_buffer.hpp"
#include "napi_buffer_util.hpp"
#include "alp_constants.hpp"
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
#include <optional>
#include <stdexcept>
#include <vector>

namespace {

inline uint64_t doubleToBits(double v) noexcept {
    uint64_t bits;
    std::memcpy(&bits, &v, sizeof(bits));
    return bits;
}

inline double bitsToDouble(uint64_t bits) noexcept {
    double v;
    std::memcpy(&v, &bits, sizeof(v));
    return v;
}

inline uint8_t clz64(uint64_t x) noexcept {
#if defined(_MSC_VER)
    unsigned long idx = 0;
    _BitScanReverse64(&idx, x);
    return static_cast<uint8_t>(63 - idx);
#else
    return static_cast<uint8_t>(__builtin_clzll(x));
#endif
}

inline uint8_t requiredBitWidth(int64_t min_val, int64_t max_val) noexcept {
    if (min_val == max_val) return 0;
    uint64_t range = static_cast<uint64_t>(max_val) - static_cast<uint64_t>(min_val);
    return range == 0 ? 0 : static_cast<uint8_t>(64 - clz64(range));
}

inline bool isAlpSpecial(double v) noexcept {
    return std::isnan(v) || std::isinf(v) || (v == 0.0 && std::signbit(v));
}

// ============================================================================
// ALP_RD (Real Doubles) — synced with timestar/lib/encoding/alp/alp_rd.cpp
// ============================================================================

struct ALPRDBlockResult {
    std::vector<uint64_t> dictionary;
    std::vector<uint8_t> left_indices;
    std::vector<uint64_t> right_parts;
    std::vector<uint16_t> exception_positions;
    std::vector<uint64_t> exception_values;
    uint8_t right_bit_count = 0;
    uint8_t left_bw = 0;
    uint8_t right_bw = 0;
    uint64_t right_for_base = 0;
};

struct ALPRDScratch {
    std::vector<uint64_t> sorted_left;
    std::vector<uint8_t> slot_of;
    ALPRDScratch() {
        sorted_left.reserve(alp::ALP_VECTOR_SIZE);
        slot_of.reserve(alp::ALP_VECTOR_SIZE);
    }
};

ALPRDScratch& rdScratch() {
    static thread_local ALPRDScratch scratch;
    return scratch;
}

uint8_t findBestSplit(const double* values, size_t count) {
    // Unsigned right-shift preserves order: sort the sampled bits ONCE on the
    // stack and run-scan each candidate rb with zero hash maps or heap allocs.
    const size_t sample_count = std::min(count, alp::ALP_SAMPLE_SIZE);
    static_assert(alp::ALP_SAMPLE_SIZE <= 256, "sample buffer sized for ALP_SAMPLE_SIZE");
    std::array<uint64_t, 256> sample;
    for (size_t i = 0; i < sample_count; ++i) {
        sample[i] = doubleToBits(values[i]);
    }
    std::sort(sample.begin(), sample.begin() + sample_count);

    uint8_t best_right_bits = 32;
    size_t best_exceptions = count + 1;

    for (uint8_t rb = 8; rb <= 56; rb += 4) {
        size_t distinct = 0;
        std::array<size_t, alp::ALP_RD_MAX_DICT_SIZE> top_freq{};

        size_t i = 0;
        while (i < sample_count) {
            const uint64_t left = sample[i] >> rb;
            size_t j = i + 1;
            while (j < sample_count && (sample[j] >> rb) == left) {
                ++j;
            }
            const size_t freq = j - i;
            ++distinct;

            size_t min_idx = 0;
            for (size_t k = 1; k < alp::ALP_RD_MAX_DICT_SIZE; ++k) {
                if (top_freq[k] < top_freq[min_idx]) min_idx = k;
            }
            if (freq > top_freq[min_idx]) top_freq[min_idx] = freq;
            i = j;
        }

        if (distinct <= alp::ALP_RD_MAX_DICT_SIZE) {
            if (0 < best_exceptions) {
                best_exceptions = 0;
                best_right_bits = rb;
            }
        } else {
            size_t covered = 0;
            for (size_t f : top_freq) covered += f;
            const size_t exceptions = sample_count - covered;
            const size_t estimated = (exceptions * count + sample_count - 1) / sample_count;
            if (estimated < best_exceptions) {
                best_exceptions = estimated;
                best_right_bits = rb;
            }
        }
    }
    return best_right_bits;
}

void encodeRDBlock(const double* values, size_t count, uint8_t right_bit_count, ALPRDBlockResult& result) {
    result.right_bit_count = right_bit_count;
    result.exception_positions.clear();
    result.exception_values.clear();
    result.left_indices.resize(count);
    result.right_parts.resize(count);

    const uint64_t right_mask = (right_bit_count == 64) ? ~0ULL : ((1ULL << right_bit_count) - 1);
    auto& scratch = rdScratch();

    constexpr size_t kHashSlots = 256;
    constexpr size_t kMaxDistinct = 128;
    uint64_t h_key[kHashSlots];
    uint16_t h_cnt[kHashSlots];
    uint8_t used_slots[kMaxDistinct];
    size_t distinct = 0;
    bool small_table_ok = true;
    std::memset(h_cnt, 0, sizeof(h_cnt));

    scratch.slot_of.resize(count);
    uint8_t* slot_of = scratch.slot_of.data();

    uint64_t right_min = ~0ULL;
    uint64_t right_max = 0;
    uint64_t* const right_out = result.right_parts.data();

    uint64_t prev_left = 0;
    size_t prev_slot = 0;
    bool have_prev = false;

    for (size_t i = 0; i < count; ++i) {
        const uint64_t bits = doubleToBits(values[i]);
        const uint64_t right = bits & right_mask;
        right_out[i] = right;
        if (right < right_min) right_min = right;
        if (right > right_max) right_max = right;

        const uint64_t left = bits >> right_bit_count;
        if (have_prev && left == prev_left) {
            ++h_cnt[prev_slot];
            slot_of[i] = static_cast<uint8_t>(prev_slot);
            continue;
        }
        size_t slot = (left * 0x9E3779B97F4A7C15ULL) >> 56;
        while (true) {
            if (h_cnt[slot] == 0) {
                if (distinct == kMaxDistinct) {
                    small_table_ok = false;
                    break;
                }
                h_key[slot] = left;
                h_cnt[slot] = 1;
                used_slots[distinct++] = static_cast<uint8_t>(slot);
                break;
            }
            if (h_key[slot] == left) {
                ++h_cnt[slot];
                break;
            }
            slot = (slot + 1) & (kHashSlots - 1);
        }
        if (!small_table_ok) break;
        prev_left = left;
        prev_slot = slot;
        have_prev = true;
        slot_of[i] = static_cast<uint8_t>(slot);
    }

    if (!small_table_ok) {
        for (size_t i = 0; i < count; ++i) {
            const uint64_t right = doubleToBits(values[i]) & right_mask;
            right_out[i] = right;
            if (right < right_min) right_min = right;
            if (right > right_max) right_max = right;
        }
    }
    result.right_for_base = right_min;
    const uint64_t right_range = right_max - right_min;
    result.right_bw = (right_range == 0) ? 0 : static_cast<uint8_t>(64 - clz64(right_range));

    uint64_t dict_val[alp::ALP_RD_MAX_DICT_SIZE];
    uint32_t dict_freq[alp::ALP_RD_MAX_DICT_SIZE];
    size_t dict_size = 0;

    auto offer = [&](uint64_t left, uint32_t freq) {
        if (dict_size < alp::ALP_RD_MAX_DICT_SIZE) {
            size_t pos = dict_size;
            while (pos > 0 && dict_freq[pos - 1] < freq) {
                dict_val[pos] = dict_val[pos - 1];
                dict_freq[pos] = dict_freq[pos - 1];
                --pos;
            }
            dict_val[pos] = left;
            dict_freq[pos] = freq;
            ++dict_size;
        } else if (freq > dict_freq[alp::ALP_RD_MAX_DICT_SIZE - 1]) {
            size_t pos = alp::ALP_RD_MAX_DICT_SIZE - 1;
            while (pos > 0 && dict_freq[pos - 1] < freq) {
                dict_val[pos] = dict_val[pos - 1];
                dict_freq[pos] = dict_freq[pos - 1];
                --pos;
            }
            dict_val[pos] = left;
            dict_freq[pos] = freq;
        }
    };

    if (small_table_ok) {
        for (size_t d = 0; d < distinct; ++d) {
            const size_t slot = used_slots[d];
            offer(h_key[slot], h_cnt[slot]);
        }
    } else {
        scratch.sorted_left.resize(count);
        for (size_t i = 0; i < count; ++i) {
            scratch.sorted_left[i] = doubleToBits(values[i]) >> right_bit_count;
        }
        std::sort(scratch.sorted_left.begin(), scratch.sorted_left.end());
        const uint64_t* sorted = scratch.sorted_left.data();
        size_t i = 0;
        while (i < count) {
            const uint64_t left = sorted[i];
            size_t j = i + 1;
            while (j < count && sorted[j] == left) ++j;
            offer(left, static_cast<uint32_t>(j - i));
            i = j;
        }
    }

    result.dictionary.resize(dict_size);
    for (size_t i = 0; i < dict_size; ++i) result.dictionary[i] = dict_val[i];
    result.left_bw = (dict_size <= 1) ? 0 : static_cast<uint8_t>(64 - clz64(dict_size - 1));

    if (small_table_ok) {
        if (distinct <= 1) return;  // left_bw == 0, zero exceptions

        uint8_t remap[kHashSlots];
        std::memset(remap, 0xFF, sizeof(remap));
        for (size_t d = 0; d < dict_size; ++d) {
            for (size_t s = 0; s < distinct; ++s) {
                const size_t slot = used_slots[s];
                if (h_key[slot] == dict_val[d]) {
                    remap[slot] = static_cast<uint8_t>(d);
                    break;
                }
            }
        }

        uint8_t* const left_out = result.left_indices.data();
        if (distinct <= dict_size) {
            for (size_t i = 0; i < count; ++i) left_out[i] = remap[slot_of[i]];
        } else {
            for (size_t i = 0; i < count; ++i) {
                const uint8_t m = remap[slot_of[i]];
                if (m != 0xFF) {
                    left_out[i] = m;
                } else {
                    left_out[i] = 0;
                    result.exception_positions.push_back(static_cast<uint16_t>(i));
                    result.exception_values.push_back(doubleToBits(values[i]));
                }
            }
        }
    } else {
        for (size_t i = 0; i < count; ++i) {
            const uint64_t bits = doubleToBits(values[i]);
            const uint64_t left = bits >> right_bit_count;
            size_t idx = dict_size;
            for (size_t d = 0; d < dict_size; ++d) {
                if (dict_val[d] == left) { idx = d; break; }
            }
            if (idx < dict_size) {
                result.left_indices[i] = static_cast<uint8_t>(idx);
            } else {
                result.left_indices[i] = 0;
                result.exception_positions.push_back(static_cast<uint16_t>(i));
                result.exception_values.push_back(bits);
            }
        }
    }
}

// ============================================================================
// ALP Encoder — fast 2-pass parameter search + SCHEME_ALP_DELTA + block-0 reuse
// ============================================================================

struct ScaleResult { int64_t encoded; bool exact; };

inline ScaleResult scaleValue(double value, uint8_t exp, uint8_t fac) noexcept {
    const double scaled = value * alp::FACT_ARR[exp];
    const double rounded = std::round(scaled);
    if (rounded > static_cast<double>(alp::MAX_SAFE_INT) || rounded < static_cast<double>(alp::MIN_SAFE_INT))
        return {0, false};
    int64_t encoded = static_cast<int64_t>(rounded);
    if (fac > 0) encoded = encoded / static_cast<int64_t>(alp::FACT_ARR[fac]);
    const double decoded = static_cast<double>(encoded) * alp::FRAC_ARR[fac] / alp::FACT_ARR[exp];
    return {encoded, decoded == value};
}

constexpr double PROVABLE_SCALE_LIMIT = static_cast<double>(1LL << 50);

struct Fac0Result { bool exact; bool gray; };

inline Fac0Result scaleFac0(double value, uint8_t exp) noexcept {
    const double rounded = std::round(value * alp::FACT_ARR[exp]);
    if (rounded > static_cast<double>(alp::MAX_SAFE_INT) || rounded < static_cast<double>(alp::MIN_SAFE_INT)) {
        return {false, false};
    }
    const double decoded =
        static_cast<double>(static_cast<int64_t>(rounded)) * alp::FRAC_ARR[0] / alp::FACT_ARR[exp];
    return {decoded == value, std::abs(rounded) >= PROVABLE_SCALE_LIMIT};
}

struct BestPair { uint8_t exp = 0, fac = 0; size_t exceptions = SIZE_MAX; };

BestPair findBestExpFac(const double* values, size_t count) {
    const size_t sample_size = std::min(count, alp::ALP_SAMPLE_SIZE);
    static_assert(alp::ALP_SAMPLE_SIZE <= 256, "sample buffer sized for ALP_SAMPLE_SIZE");

    std::array<double, 256> sample;
    size_t n = 0;
    for (size_t i = 0; i < sample_size; ++i) {
        const size_t idx = sample_size == count
            ? i
            : static_cast<size_t>((static_cast<uint64_t>(i) * count) / sample_size);
        const double v = values[idx];
        if (!isAlpSpecial(v)) sample[n++] = v;
    }
    const size_t specials = sample_size - n;

    const size_t max_total = sample_size / 2;
    if (specials > max_total) return {0, 0, sample_size};
    const size_t budget = max_total - specials;

    auto pairIndex = [](uint8_t exp, uint8_t fac) {
        return static_cast<size_t>(exp) * (exp + 1) / 2 + fac;
    };

    auto countDirect = [&](uint8_t exp, uint8_t fac, auto&& giveUp) {
        size_t failures = 0;
        for (size_t i = 0; i < n && !giveUp(failures); ++i) {
            if (!scaleValue(sample[i], exp, fac).exact) {
                std::swap(sample[i], sample[failures++]);
            }
        }
        return failures;
    };

    // Pass 1: first pair with zero non-special failures
    std::array<uint16_t, alp::EXP_COUNT> clean_run{};
    for (uint8_t exp = 0; exp < alp::EXP_COUNT; ++exp) {
        bool gray_failure = false;
        size_t i = 0;
        for (; i < n; ++i) {
            const auto r = scaleFac0(sample[i], exp);
            if (r.exact) continue;
            std::swap(sample[i], sample[0]);
            if (!r.gray) break;
            gray_failure = true;
        }
        clean_run[exp] = static_cast<uint16_t>(i);
        if (i < n) continue;
        if (!gray_failure) return {exp, 0, specials};
        for (uint8_t fac = 1; fac <= exp; ++fac) {
            if (countDirect(exp, fac, [](size_t failures) { return failures > 0; }) == 0) {
                return {exp, fac, specials};
            }
        }
    }

    // Pass 2: fewest failures within budget, earliest pair on ties
    size_t best_failures = budget + 1;
    size_t best_index = 0;
    BestPair best{0, 0, sample_size};
    bool found = false;

    auto cannotWin = [&](size_t failures, size_t index) {
        return failures > best_failures || (failures == best_failures && (!found || index > best_index));
    };
    auto offer = [&](uint8_t exp, uint8_t fac, size_t failures) {
        if (!cannotWin(failures, pairIndex(exp, fac))) {
            best_failures = failures;
            best_index = pairIndex(exp, fac);
            best = {exp, fac, specials + failures};
            found = true;
        }
    };

    auto evaluateExp = [&](uint8_t exp) {
        const size_t index0 = pairIndex(exp, 0);
        size_t provable = 0;
        size_t gray_failures = 0;
        size_t failures = 0;
        bool any_gray = false;
        for (size_t i = 0; i < n; ++i) {
            const auto r = scaleFac0(sample[i], exp);
            any_gray |= r.gray;
            if (r.exact) continue;
            std::swap(sample[i], sample[failures++]);
            if (r.gray) {
                ++gray_failures;
            } else if (cannotWin(++provable, index0)) {
                return;
            }
        }
        offer(exp, 0, provable + gray_failures);
        if (any_gray) {
            for (uint8_t fac = 1; fac <= exp; ++fac) {
                const size_t index = pairIndex(exp, fac);
                const size_t f = countDirect(exp, fac, [&](size_t so_far) { return cannotWin(so_far, index); });
                offer(exp, fac, f);
            }
        }
    };

    const uint8_t first =
        static_cast<uint8_t>(std::max_element(clean_run.begin(), clean_run.end()) - clean_run.begin());
    evaluateExp(first);
    for (uint8_t exp = 0; exp < alp::EXP_COUNT; ++exp) {
        if (exp != first) evaluateExp(exp);
    }
    return best;
}

struct ALPEncScratch {
    std::vector<int64_t> encoded;
    std::vector<uint16_t> exc_positions;
    std::vector<uint64_t> exc_values;
    ALPRDBlockResult rd;
    ALPEncScratch() {
        encoded.reserve(alp::ALP_VECTOR_SIZE);
        exc_positions.reserve(alp::ALP_VECTOR_SIZE);
        exc_values.reserve(alp::ALP_VECTOR_SIZE);
        rd.left_indices.reserve(alp::ALP_VECTOR_SIZE);
        rd.right_parts.reserve(alp::ALP_VECTOR_SIZE);
        rd.dictionary.reserve(alp::ALP_RD_MAX_DICT_SIZE);
    }
};

ALPEncScratch& getEncScratch() {
    static thread_local ALPEncScratch s;
    return s;
}

ts::Buffer alpEncode(const double* values, size_t total_values) {
    ts::Buffer buf;
    if (total_values == 0) return buf;
    if (total_values > UINT32_MAX)
        throw std::runtime_error("ALP: total_values exceeds 32-bit header capacity");

    const size_t num_blocks = (total_values + alp::ALP_VECTOR_SIZE - 1) / alp::ALP_VECTOR_SIZE;
    if (num_blocks > UINT16_MAX)
        throw std::runtime_error("ALP: num_blocks exceeds 16-bit header capacity");
    const size_t tail_count = total_values % alp::ALP_VECTOR_SIZE;

    const auto best = findBestExpFac(values, total_values);
    const double exception_rate =
        static_cast<double>(best.exceptions) / std::min(total_values, alp::ALP_SAMPLE_SIZE);
    uint8_t scheme = (exception_rate > alp::ALP_RD_EXCEPTION_THRESHOLD)
        ? alp::SCHEME_ALP_RD : alp::SCHEME_ALP;

    const uint8_t exp = best.exp;
    const uint8_t fac = best.fac;

    auto& scratch = getEncScratch();
    auto& encoded = scratch.encoded;
    auto& exc_positions = scratch.exc_positions;
    auto& exc_values = scratch.exc_values;
    int64_t min_val = 0;
    int64_t max_val = 0;

    auto scaleBlock = [&](size_t block_start, size_t block_count) {
        encoded.resize(block_count);
        exc_positions.clear();
        exc_values.clear();
        min_val = std::numeric_limits<int64_t>::max();
        max_val = std::numeric_limits<int64_t>::min();

        for (size_t i = 0; i < block_count; ++i) {
            const double v = values[block_start + i];
            if (!isAlpSpecial(v)) {
                auto res = scaleValue(v, exp, fac);
                if (res.exact) {
                    encoded[i] = res.encoded;
                    if (res.encoded < min_val) min_val = res.encoded;
                    if (res.encoded > max_val) max_val = res.encoded;
                    continue;
                }
            }
            exc_positions.push_back(static_cast<uint16_t>(i));
            exc_values.push_back(doubleToBits(v));
            encoded[i] = 0;
        }
    };

    const size_t first_block_count = std::min(total_values, alp::ALP_VECTOR_SIZE);
    ALPRDBlockResult& rd = scratch.rd;
    std::optional<uint8_t> rd_right_bits;
    bool rd_first_block_ready = false;

    if (scheme == alp::SCHEME_ALP) {
        scaleBlock(0, first_block_count);

        uint64_t zz_min = UINT64_MAX;
        uint64_t zz_max = 0;
        int64_t prev = 0;
        bool first_valid = true;
        size_t exc_scan = 0;
        for (size_t i = 0; i < first_block_count; ++i) {
            if (exc_scan < exc_positions.size() && exc_positions[exc_scan] == i) {
                ++exc_scan;
                continue;
            }
            const int64_t cur = encoded[i];
            if (!first_valid) {
                const int64_t delta = static_cast<int64_t>(static_cast<uint64_t>(cur) - static_cast<uint64_t>(prev));
                const uint64_t zz = (static_cast<uint64_t>(delta) << 1) ^ static_cast<uint64_t>(delta >> 63);
                if (zz < zz_min) zz_min = zz;
                if (zz > zz_max) zz_max = zz;
            }
            first_valid = false;
            prev = cur;
        }

        const uint8_t abs_bw = (min_val <= max_val) ? requiredBitWidth(min_val, max_val) : 0;
        uint8_t delta_bw = abs_bw;
        if (zz_min <= zz_max) {
            const uint64_t zz_range = zz_max - zz_min;
            delta_bw = (zz_range == 0) ? 0 : static_cast<uint8_t>(64 - clz64(zz_range));
        }
        if (delta_bw < abs_bw) {
            scheme = alp::SCHEME_ALP_DELTA;
        }

        // Size check against ALP_RD when ALP's first block is suspiciously wide.
        const uint8_t alp_bw = std::min(abs_bw, delta_bw);
        const size_t exceptions = exc_positions.size();
        const size_t alp_words = 2 + alp::ffor_packed_words(first_block_count, alp_bw) +
                                 (exceptions ? (exceptions * 2 + 7) / 8 + exceptions : 0);
        if (alp_words * 64 > alp::ALP_SUSPECT_BITS_PER_VALUE * first_block_count) {
            rd_right_bits = findBestSplit(values, total_values);
            encodeRDBlock(values, first_block_count, *rd_right_bits, rd);
            const size_t rd_exceptions = rd.exception_positions.size();
            const size_t rd_words =
                2 + rd.dictionary.size() +
                (rd.left_bw ? alp::ffor_packed_words(first_block_count, rd.left_bw) : 0) +
                (rd.right_bw ? alp::ffor_packed_words(first_block_count, rd.right_bw) : 0) +
                (rd_exceptions ? (rd_exceptions * 2 + 7) / 8 + rd_exceptions : 0);
            if (rd_words < alp_words) {
                scheme = alp::SCHEME_ALP_RD;
                rd_first_block_ready = true;
            }
        }
    }

    // Reserve conservative initial capacity (grows geometrically if wider)
    buf.reserve(16 + num_blocks * (32 + alp::ALP_VECTOR_SIZE * 4));

    const uint64_t header0 = static_cast<uint64_t>(alp::ALP_MAGIC) | (static_cast<uint64_t>(total_values) << 32);
    const uint64_t header1 = static_cast<uint64_t>(num_blocks) |
                             (static_cast<uint64_t>(tail_count) << 16) |
                             (static_cast<uint64_t>(scheme) << 32);
    buf.appendWord(header0);
    buf.appendWord(header1);

    if (scheme == alp::SCHEME_ALP || scheme == alp::SCHEME_ALP_DELTA) {
        for (size_t block = 0; block < num_blocks; ++block) {
            const size_t block_start = block * alp::ALP_VECTOR_SIZE;
            const size_t block_count =
                (block == num_blocks - 1 && tail_count > 0) ? tail_count : alp::ALP_VECTOR_SIZE;

            if (block > 0) scaleBlock(block_start, block_count);
            int64_t first_value = 0;

            if (scheme == alp::SCHEME_ALP_DELTA) {
                if (exc_positions.empty()) {
                    if (block_count > 0) {
                        first_value = encoded[0];
                        int64_t prev_abs = first_value;
                        encoded[0] = 0;
                        int64_t dmin = 0, dmax = 0;
                        for (size_t i = 1; i < block_count; ++i) {
                            const int64_t cur = encoded[i];
                            const int64_t delta = static_cast<int64_t>(
                                static_cast<uint64_t>(cur) - static_cast<uint64_t>(prev_abs));
                            prev_abs = cur;
                            const int64_t zz = static_cast<int64_t>(
                                (static_cast<uint64_t>(delta) << 1) ^ static_cast<uint64_t>(delta >> 63));
                            encoded[i] = zz;
                            if (zz < dmin) dmin = zz;
                            if (zz > dmax) dmax = zz;
                        }
                        min_val = dmin;
                        max_val = dmax;
                    } else {
                        min_val = std::numeric_limits<int64_t>::max();
                        max_val = std::numeric_limits<int64_t>::min();
                    }
                } else {
                    size_t exc_scan = 0;
                    size_t first_non_exc = block_count;
                    for (size_t i = 0; i < block_count; ++i) {
                        if (exc_scan < exc_positions.size() && exc_positions[exc_scan] == i) {
                            ++exc_scan;
                            continue;
                        }
                        first_non_exc = i;
                        first_value = encoded[i];
                        break;
                    }
                    if (first_non_exc < block_count) {
                        int64_t prev_abs = encoded[first_non_exc];
                        encoded[first_non_exc] = 0;
                        int64_t dmin = 0, dmax = 0;
                        for (size_t i = first_non_exc + 1; i < block_count; ++i) {
                            if (exc_scan < exc_positions.size() && exc_positions[exc_scan] == i) {
                                ++exc_scan;
                                continue;
                            }
                            const int64_t cur = encoded[i];
                            const int64_t delta = static_cast<int64_t>(
                                static_cast<uint64_t>(cur) - static_cast<uint64_t>(prev_abs));
                            prev_abs = cur;
                            const int64_t zz = static_cast<int64_t>(
                                (static_cast<uint64_t>(delta) << 1) ^ static_cast<uint64_t>(delta >> 63));
                            encoded[i] = zz;
                            if (zz < dmin) dmin = zz;
                            if (zz > dmax) dmax = zz;
                        }
                        min_val = dmin;
                        max_val = dmax;
                    } else {
                        min_val = std::numeric_limits<int64_t>::max();
                        max_val = std::numeric_limits<int64_t>::min();
                    }
                }
            }

            if (min_val > max_val) { min_val = 0; max_val = 0; }
            for (auto pos : exc_positions) encoded[pos] = min_val;

            const uint8_t bw = requiredBitWidth(min_val, max_val);
            const uint16_t exception_count = static_cast<uint16_t>(exc_positions.size());

            const uint64_t bh0 = static_cast<uint64_t>(exp) |
                                 (static_cast<uint64_t>(fac) << 8) |
                                 (static_cast<uint64_t>(bw) << 16) |
                                 (static_cast<uint64_t>(exception_count) << 32) |
                                 (static_cast<uint64_t>(block_count) << 48);
            buf.appendWord(bh0);
            uint64_t base_bits;
            std::memcpy(&base_bits, &min_val, 8);
            buf.appendWord(base_bits);
            if (scheme == alp::SCHEME_ALP_DELTA) {
                uint64_t fv_bits;
                std::memcpy(&fv_bits, &first_value, 8);
                buf.appendWord(fv_bits);
            }

            const size_t packed_words = alp::ffor_packed_words(block_count, bw);
            if (packed_words > 0) {
                uint8_t* dest = buf.grow_uninit(packed_words * sizeof(uint64_t));
                alp::ffor_pack(encoded.data(), block_count, min_val, bw, dest);
            }

            if (exception_count > 0) {
                const size_t pos_words = (exception_count * 2 + 7) / 8;
                for (size_t w = 0; w < pos_words; ++w) {
                    uint64_t word = 0;
                    for (size_t j = 0; j < 4; ++j) {
                        const size_t idx = w * 4 + j;
                        if (idx < exception_count)
                            word |= static_cast<uint64_t>(exc_positions[idx]) << (j * 16);
                    }
                    buf.appendWord(word);
                }
                buf.append(exc_values.data(), exception_count * 8);
            }
        }
    } else {
        const uint8_t right_bit_count =
            rd_right_bits ? *rd_right_bits : findBestSplit(values, total_values);

        for (size_t block = 0; block < num_blocks; ++block) {
            const size_t block_start = block * alp::ALP_VECTOR_SIZE;
            const size_t block_count =
                (block == num_blocks - 1 && tail_count > 0) ? tail_count : alp::ALP_VECTOR_SIZE;

            if (block > 0 || !rd_first_block_ready) {
                encodeRDBlock(values + block_start, block_count, right_bit_count, rd);
            }
            const uint16_t exception_count = static_cast<uint16_t>(rd.exception_positions.size());

            const uint64_t bh0 = static_cast<uint64_t>(rd.right_bw) |
                                 (static_cast<uint64_t>(rd.left_bw) << 8) |
                                 (static_cast<uint64_t>(rd.dictionary.size()) << 16) |
                                 (static_cast<uint64_t>(right_bit_count) << 24) |
                                 (static_cast<uint64_t>(exception_count) << 32) |
                                 (static_cast<uint64_t>(block_count) << 48);
            buf.appendWord(bh0);
            buf.appendWord(rd.right_for_base);

            if (!rd.dictionary.empty()) {
                buf.append(rd.dictionary.data(), rd.dictionary.size() * 8);
            }
            if (rd.left_bw > 0) {
                const size_t lw = alp::ffor_packed_words(block_count, rd.left_bw);
                uint8_t* dest = buf.grow_uninit(lw * sizeof(uint64_t));
                alp::ffor_pack_u8(rd.left_indices.data(), block_count, rd.left_bw, dest);
            }
            if (rd.right_bw > 0) {
                const size_t rw = alp::ffor_packed_words(block_count, rd.right_bw);
                uint8_t* dest = buf.grow_uninit(rw * sizeof(uint64_t));
                alp::ffor_pack_u64(rd.right_parts.data(), block_count, rd.right_for_base, rd.right_bw, dest);
            }
            if (exception_count > 0) {
                const size_t pos_words = (exception_count * 2 + 7) / 8;
                for (size_t w = 0; w < pos_words; ++w) {
                    uint64_t word = 0;
                    for (size_t j = 0; j < 4; ++j) {
                        const size_t idx = w * 4 + j;
                        if (idx < exception_count)
                            word |= static_cast<uint64_t>(rd.exception_positions[idx]) << (j * 16);
                    }
                    buf.appendWord(word);
                }
                buf.append(rd.exception_values.data(), exception_count * 8);
            }
        }
    }
    return buf;
}

// ============================================================================
// ALP Decoder — thread-local scratch, direct unpack, 2-pass vectorizable recon
// ============================================================================

struct ALPDecScratch {
    std::vector<int64_t> decoded_ints = std::vector<int64_t>(alp::ALP_VECTOR_SIZE);
    std::vector<uint16_t> exc_pos = std::vector<uint16_t>(alp::ALP_VECTOR_SIZE);
    std::vector<uint64_t> exc_vals = std::vector<uint64_t>(alp::ALP_VECTOR_SIZE);
    std::vector<int64_t> rd_left = std::vector<int64_t>(alp::ALP_VECTOR_SIZE);
    std::vector<uint64_t> rd_right = std::vector<uint64_t>(alp::ALP_VECTOR_SIZE);
};

ALPDecScratch& getDecScratch() {
    static thread_local ALPDecScratch s;
    return s;
}

ts::Buffer alpDecode(const uint8_t* data, size_t len) {
    if (len < 16) throw std::runtime_error("ALP: data too short");
    ts::Slice s(data, len);

    const uint64_t header0 = s.readWord();
    const uint64_t header1 = s.readWord();
    const uint32_t magic = static_cast<uint32_t>(header0 & 0xFFFFFFFF);
    if (magic != alp::ALP_MAGIC) throw std::runtime_error("ALP: invalid magic");

    const uint32_t total_values = static_cast<uint32_t>(header0 >> 32);
    const uint16_t num_blocks = static_cast<uint16_t>(header1 & 0xFFFF);
    const uint8_t scheme = static_cast<uint8_t>((header1 >> 32) & 0xFF);

    if (scheme != alp::SCHEME_ALP && scheme != alp::SCHEME_ALP_RD && scheme != alp::SCHEME_ALP_DELTA)
        throw std::runtime_error("ALP: unknown scheme");

    const size_t max_possible = static_cast<size_t>(num_blocks) * alp::ALP_VECTOR_SIZE;
    if (total_values > max_possible)
        throw std::runtime_error("ALP: total_values exceeds num_blocks capacity");
    const size_t min_block_bytes = (scheme == alp::SCHEME_ALP_DELTA) ? 24 : 16;
    if (s.remaining() < static_cast<size_t>(num_blocks) * min_block_bytes)
        throw std::runtime_error("ALP: truncated block headers");

    ts::Buffer out(static_cast<size_t>(total_values) * sizeof(double));
    double* out_ptr = reinterpret_cast<double*>(out.grow_uninit(static_cast<size_t>(total_values) * sizeof(double)));
    size_t written = 0;

    auto& sc = getDecScratch();

    for (uint16_t block = 0; block < num_blocks; ++block) {
        if (scheme == alp::SCHEME_ALP || scheme == alp::SCHEME_ALP_DELTA) {
            const uint64_t bh0 = s.readWord();
            const uint64_t bh1 = s.readWord();

            const uint8_t exp = static_cast<uint8_t>(bh0 & 0xFF);
            const uint8_t fac = static_cast<uint8_t>((bh0 >> 8) & 0xFF);
            const uint8_t bw = static_cast<uint8_t>((bh0 >> 16) & 0x7F);
            const uint16_t exception_count = static_cast<uint16_t>((bh0 >> 32) & 0xFFFF);
            const uint16_t block_count = static_cast<uint16_t>((bh0 >> 48) & 0xFFFF);

            if (exp >= alp::EXP_COUNT || fac >= alp::EXP_COUNT)
                throw std::runtime_error("ALP: invalid exp/fac");
            if (bw > 64)
                throw std::runtime_error("ALP: invalid bit width");
            if (block_count > alp::ALP_VECTOR_SIZE)
                throw std::runtime_error("ALP: block_count exceeds limit");
            if (exception_count > block_count)
                throw std::runtime_error("ALP: exception_count exceeds block_count");
            if (written + block_count > total_values)
                throw std::runtime_error("ALP: block_count overflows total_values");

            int64_t for_base;
            std::memcpy(&for_base, &bh1, 8);

            int64_t first_value = 0;
            if (scheme == alp::SCHEME_ALP_DELTA) {
                const uint64_t fv = s.readWord();
                std::memcpy(&first_value, &fv, 8);
            }

            const size_t packed_words = alp::ffor_packed_words(block_count, bw);
            const uint8_t* packed_ptr = packed_words > 0 ? s.readWordBytes(packed_words) : nullptr;
            int64_t* const decoded_ints = sc.decoded_ints.data();
            alp::ffor_unpack(packed_ptr, block_count, for_base, bw, decoded_ints);

            uint16_t* const exc_pos = sc.exc_pos.data();
            uint64_t* const exc_vals = sc.exc_vals.data();
            if (exception_count > 0) {
                const size_t pos_words = (exception_count * 2 + 7) / 8;
                const uint8_t* pw = s.readWordBytes(pos_words);
                for (size_t w = 0; w < pos_words; ++w) {
                    uint64_t word;
                    std::memcpy(&word, pw + w * 8, 8);
                    const size_t base_idx = w * 4;
                    const size_t rem = exception_count - base_idx;
                    const size_t cnt = rem < 4 ? rem : 4;
                    for (size_t j = 0; j < cnt; ++j) {
                        const uint16_t pos = static_cast<uint16_t>((word >> (j * 16)) & 0xFFFF);
                        if (pos >= block_count)
                            throw std::runtime_error("ALP: exception position out of range");
                        exc_pos[base_idx + j] = pos;
                    }
                }
                const uint8_t* vw = s.readWordBytes(exception_count);
                std::memcpy(exc_vals, vw, exception_count * 8);
            }

            if (scheme == alp::SCHEME_ALP_DELTA) {
                int64_t running = first_value;
                size_t exc_scan = 0;
                bool is_first = true;
                for (size_t i = 0; i < block_count; ++i) {
                    if (exc_scan < exception_count && exc_pos[exc_scan] == i) {
                        ++exc_scan;
                        continue;
                    }
                    if (is_first) {
                        decoded_ints[i] = first_value;
                        running = first_value;
                        is_first = false;
                    } else {
                        const uint64_t zz = static_cast<uint64_t>(decoded_ints[i]);
                        const int64_t delta = static_cast<int64_t>((zz >> 1) ^ -(zz & 1));
                        running = static_cast<int64_t>(static_cast<uint64_t>(running) + static_cast<uint64_t>(delta));
                        decoded_ints[i] = running;
                    }
                }
            }

            // Two-pass reconstruction: tight branchless loop + in-place exception patching
            const double frac_val = alp::FRAC_ARR[fac];
            const double fact_val = alp::FACT_ARR[exp];
            double* const dst = out_ptr + written;
            if (fac == 0) {
                for (size_t i = 0; i < block_count; ++i) {
                    dst[i] = static_cast<double>(decoded_ints[i]) / fact_val;
                }
            } else {
                for (size_t i = 0; i < block_count; ++i) {
                    dst[i] = static_cast<double>(decoded_ints[i]) * frac_val / fact_val;
                }
            }
            for (size_t e = 0; e < exception_count; ++e) {
                dst[exc_pos[e]] = bitsToDouble(exc_vals[e]);
            }
            written += block_count;
        } else if (scheme == alp::SCHEME_ALP_RD) {
            const uint64_t bh0 = s.readWord();
            const uint64_t bh1 = s.readWord();

            const uint8_t right_bw = static_cast<uint8_t>(bh0 & 0xFF);
            const uint8_t left_bw = static_cast<uint8_t>((bh0 >> 8) & 0xFF);
            const uint8_t dict_size = static_cast<uint8_t>((bh0 >> 16) & 0xFF);
            const uint8_t right_bit_count = static_cast<uint8_t>((bh0 >> 24) & 0xFF);
            const uint16_t exception_count = static_cast<uint16_t>((bh0 >> 32) & 0xFFFF);
            const uint16_t block_count = static_cast<uint16_t>((bh0 >> 48) & 0xFFFF);
            const uint64_t right_for_base = bh1;

            if (dict_size > alp::ALP_RD_MAX_DICT_SIZE)
                throw std::runtime_error("ALP_RD: dict_size exceeds limit");
            if (right_bw > 64 || left_bw > 64)
                throw std::runtime_error("ALP_RD: invalid bit width");
            if (right_bit_count > 63)
                throw std::runtime_error("ALP_RD: invalid right_bit_count");
            if (block_count > alp::ALP_VECTOR_SIZE)
                throw std::runtime_error("ALP_RD: block_count exceeds limit");
            if (exception_count > block_count)
                throw std::runtime_error("ALP_RD: exception_count exceeds block_count");
            if (written + block_count > total_values)
                throw std::runtime_error("ALP_RD: block_count overflows total_values");

            uint64_t shifted_dict[8] = {};
            for (size_t i = 0; i < dict_size; ++i) {
                shifted_dict[i] = s.readWord() << right_bit_count;
            }

            int64_t* const left_indices = sc.rd_left.data();
            if (left_bw > 0) {
                const size_t lw = alp::ffor_packed_words(block_count, left_bw);
                const uint8_t* pw = s.readWordBytes(lw);
                alp::ffor_unpack(pw, block_count, 0, left_bw, left_indices);
            } else {
                std::fill_n(left_indices, block_count, int64_t{0});
            }

            uint64_t* const right_parts = sc.rd_right.data();
            if (right_bw > 0) {
                const size_t rw = alp::ffor_packed_words(block_count, right_bw);
                const uint8_t* pw = s.readWordBytes(rw);
                alp::ffor_unpack_u64(pw, block_count, right_for_base, right_bw, right_parts);
            } else {
                std::fill_n(right_parts, block_count, right_for_base);
            }

            uint16_t* const exc_pos = sc.exc_pos.data();
            uint64_t* const exc_vals = sc.exc_vals.data();
            if (exception_count > 0) {
                const size_t pos_words = (exception_count * 2 + 7) / 8;
                const uint8_t* pw = s.readWordBytes(pos_words);
                for (size_t w = 0; w < pos_words; ++w) {
                    uint64_t word;
                    std::memcpy(&word, pw + w * 8, 8);
                    const size_t base_idx = w * 4;
                    const size_t rem = exception_count - base_idx;
                    const size_t cnt = rem < 4 ? rem : 4;
                    for (size_t j = 0; j < cnt; ++j) {
                        const uint16_t pos = static_cast<uint16_t>((word >> (j * 16)) & 0xFFFF);
                        if (pos >= block_count)
                            throw std::runtime_error("ALP_RD: exception position out of range");
                        exc_pos[base_idx + j] = pos;
                    }
                }
                const uint8_t* vw = s.readWordBytes(exception_count);
                std::memcpy(exc_vals, vw, exception_count * 8);
            }

            const uint64_t right_mask = (1ULL << right_bit_count) - 1;
            double* const dst = out_ptr + written;

            if (dict_size > 0) {
                bool all_valid = true;
                for (size_t i = 0; i < block_count; ++i) {
                    const uint64_t lidx = static_cast<uint64_t>(left_indices[i]);
                    if (lidx >= dict_size) { all_valid = false; break; }
                    dst[i] = bitsToDouble(shifted_dict[lidx] | (right_parts[i] & right_mask));
                }
                if (all_valid) {
                    for (size_t e = 0; e < exception_count; ++e) {
                        dst[exc_pos[e]] = bitsToDouble(exc_vals[e]);
                    }
                    written += block_count;
                    continue;
                }
            }

            // Fallback when dict_size == 0 or an exception slot holds an invalid placeholder index
            size_t exc_idx = 0;
            for (size_t i = 0; i < block_count; ++i) {
                if (exc_idx < exception_count && exc_pos[exc_idx] == i) {
                    dst[i] = bitsToDouble(exc_vals[exc_idx++]);
                } else {
                    const uint64_t lidx = static_cast<uint64_t>(left_indices[i]);
                    if (lidx >= dict_size)
                        throw std::runtime_error("ALP_RD: dictionary index out of range");
                    dst[i] = bitsToDouble(shifted_dict[lidx] | (right_parts[i] & right_mask));
                }
            }
            written += block_count;
        } else {
            throw std::runtime_error("ALP: unknown scheme");
        }
    }

    if (written != total_values) out.resize(written * sizeof(double));
    return out;
}

} // anonymous namespace

static Napi::Value DoubleEncode(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 1 || !info[0].IsBuffer()) {
            Napi::TypeError::New(env, "Expected Buffer of float64 values").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        auto buf = info[0].As<Napi::Buffer<uint8_t>>();
        const size_t byte_len = buf.Length();
        if (byte_len % 8 != 0) {
            Napi::TypeError::New(env, "Buffer length must be multiple of 8").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        const size_t count = byte_len / 8;
        const double* values = nullptr;
        std::vector<double> alignedCopy;
        if (count > 0) {
            if (reinterpret_cast<uintptr_t>(buf.Data()) % alignof(double) == 0) {
                values = reinterpret_cast<const double*>(buf.Data());
            } else {
                alignedCopy.resize(count);
                std::memcpy(alignedCopy.data(), buf.Data(), byte_len);
                values = alignedCopy.data();
            }
        }

        return ts::toNapiBuffer(env, alpEncode(values, count));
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

static Napi::Value DoubleDecode(const Napi::CallbackInfo& info) {
    Napi::Env env = info.Env();
    try {
        if (info.Length() < 1 || !info[0].IsBuffer()) {
            Napi::TypeError::New(env, "Expected Buffer").ThrowAsJavaScriptException();
            return env.Undefined();
        }
        auto buf = info[0].As<Napi::Buffer<uint8_t>>();

        return ts::toNapiBuffer(env, alpDecode(buf.Data(), buf.Length()));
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

Napi::Object InitALP(Napi::Env env, Napi::Object exports) {
    exports.Set("doubleEncode", Napi::Function::New(env, DoubleEncode));
    exports.Set("doubleDecode", Napi::Function::New(env, DoubleDecode));
    return exports;
}
