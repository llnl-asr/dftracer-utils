// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_SKETCH_H
#define DFTRACER_UTILS_DATAFRAME_SKETCH_H

// DDSketch: A Fast and Fully-Mergeable Quantile Sketch with
// Relative-Error Guarantees.
//
// Based on the paper by Charles Masson, Jee E. Rim, Homin K. Lee
// (VLDB 2019): https://www.vldb.org/pvldb/vol12/p2195-masson.pdf
//
// The collapsing dense store implementation is adapted from the
// DataDog DDSketch reference implementations:
//   - Python: https://github.com/DataDog/sketches-py (Apache 2.0)
//   - Java:   https://github.com/DataDog/sketches-java (Apache 2.0)
// Modified from the originals (Apache-2.0, Copyright 2020-2021 Datadog, Inc.),
// see THIRD-PARTY-NOTICES.md.
//
// The store is a dense array with an offset. When the key range exceeds the
// bin limit, the lowest bins are collapsed (summed into the first bin) to
// bound memory usage. Each sign has its own store. A store starts
// empty and grows with the key range in use, so a sketch that sees a narrow
// range does not hold the whole limit.
//
// This is the one mergeable quantile/histogram sketch for the whole codebase:
// it lives at the dataframe layer so the columnar aggregation engine can feed
// it a SIMD-computed batch of bucket keys.

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/variant.h>
#include <dftracer/utils/dstd/vector.h>

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace dftracer::utils::dataframe {

/// One occupied histogram bucket in ascending order of signed values.
/// Zero and each infinity have point buckets. NaNs have a final bucket
/// with two NaN bounds.
struct HistogramBin {
    double lower;
    double upper;
    std::uint64_t count;
};

/// Each sign has at most BINS logarithmic buckets. Magnitudes below the
/// covered range share the bucket nearest zero. Zeros have their own count.
template <int BINS>
class BasicDDSketch {
   public:
    static constexpr std::size_t INLINE_BINS = 12;

   private:
    struct Store {
        // A few sorted keys cost less than a dense array across a wide gap.
        struct Small {
            struct Bin {
                std::int16_t key;
                std::uint16_t count;
            };
            std::array<Bin, INLINE_BINS> bins{};
            int used = 0;
        };
        using Dense = dstd::Vector<std::uint32_t>;
        dstd::Variant<Small, Dense> data{Small{}};
        int offset = 0;

        int width() const {
            if (const auto* small = dstd::get_if<Small>(&data))
                return small->used
                           ? small->bins[small->used - 1].key - offset + 1
                           : 0;
            return static_cast<int>(dstd::get_if<Dense>(&data)->size());
        }
        std::size_t capacity() const noexcept {
            const auto* counts = dstd::get_if<Dense>(&data);
            return counts ? counts->capacity() : 0;
        }
        Dense& extend(int lo, int hi, int reserve = 0);
        template <class Visit>
        void visit(bool reverse, Visit fn) const;
        void add(int key, std::uint32_t weight);
        void merge(const Store& other);
    };

    struct Extra {
        Store negative;
        std::uint64_t minus_inf = 0;
        std::uint64_t plus_inf = 0;
        std::uint64_t nan = 0;
    };

   public:
    static constexpr int MAX_BINS = BINS;
    static constexpr std::size_t NEGATIVE_STORE_BYTES = sizeof(Extra);
    /// Full stores and their share of the page heap's unused space.
    static const std::size_t MAX_HEAP_BYTES;
    /// Spare bins reserve_keys adds above the range it was given.
    static constexpr int RESERVE_MARGIN = 32;

    explicit BasicDDSketch(double relative_accuracy = 0.01);

    BasicDDSketch(const BasicDDSketch& other);
    BasicDDSketch& operator=(const BasicDDSketch& other);
    BasicDDSketch(BasicDDSketch&&) noexcept = default;
    BasicDDSketch& operator=(BasicDDSketch&&) noexcept = default;

    void add(double value, double weight = 1.0);
    /// Add a value whose DDSketch bucket key was precomputed by
    /// `sketch_bucket_keys` (the SIMD bulk path). `key == INT32_MIN` marks an
    /// input without a logarithmic key. The value supplies the sign and
    /// extrema.
    void add_key(std::int32_t key, double value, std::uint32_t weight = 1);
    /// Reserves space for positive keys in [min_key, max_key] without
    /// changing the range of the stored bins.
    void reserve_keys(int min_key, int max_key);
    void merge(const BasicDDSketch& other);
    /// Ranks NaNs after all numbers. An empty sketch or NaN level gives NaN.
    double quantile(double q) const;
    void reset();

    /// Occupied buckets in ascending value order (empty buckets omitted), for a
    /// raw histogram. Bounds are the sketch's relative-error bucket bounds.
    dstd::Vector<HistogramBin> bins() const;
    /// How many buckets @ref bins gives.
    std::size_t occupied_bins() const noexcept;

    double log_gamma() const { return log_gamma_; }
    std::uint64_t count() const { return count_; }
    bool empty() const { return count_ == 0; }
    double min() const {
        return count_ && min_ > max_ ? std::numeric_limits<double>::quiet_NaN()
                                     : min_;
    }
    double max() const {
        return count_ && min_ > max_ ? std::numeric_limits<double>::quiet_NaN()
                                     : max_;
    }
    std::size_t memory_usage() const {
        return sizeof(BasicDDSketch) + store_bins() * sizeof(std::uint32_t) +
               (extra_ ? sizeof(Extra) : 0);
    }
    /// The smallest and the largest bucket key of the magnitudes of both signs.
    /// Without a key the first is the larger one.
    dstd::Pair<int, int> key_range() const noexcept;
    /// Allocated bins across both signs.
    std::size_t store_bins() const noexcept {
        return positive_.capacity() +
               (extra_ ? extra_->negative.capacity() : 0);
    }

    /// Little-endian bytes: gamma, min, max, count, zero count, offset, bin
    /// count, then the bins. The high bit of the bin count indicates a second
    /// section with counts for both infinities and NaN, then the negative
    /// store's offset, count and bins.
    dstd::Vector<std::uint8_t> serialize() const;
    std::size_t serialized_size() const;
    /// Writes exactly @ref serialized_size bytes at `out`.
    void write_to(std::uint8_t* out) const;
    /// Replaces the contents of `buf` (any byte vector) with the bytes.
    template <typename Buf>
    void serialize_into(Buf& buf) const {
        buf.resize(serialized_size());
        write_to(buf.data());
    }
    /// Returns no value for corrupt input, including a corrupt empty sketch.
    static dstd::Optional<BasicDDSketch> try_deserialize(
        const std::uint8_t* data, std::size_t len);
    /// Returns an empty sketch for corrupt input.
    static BasicDDSketch deserialize(const std::uint8_t* data, std::size_t len);

   private:
    double gamma_;
    double log_gamma_;
    double min_;
    double max_;
    std::uint64_t count_;
    std::uint64_t zero_count_;

    Store positive_;
    dstd::UniquePtr<Extra> extra_;
};

// Covers the full range of int64 magnitudes at the default accuracy.
using DDSketch = BasicDDSketch<2304>;
using MergeSketch = DDSketch;

/// Merges `src` into `dst` only when `src` has the default relative accuracy.
/// Sketches of another accuracy do not merge without loss, so they are
/// skipped; a fixed accuracy keeps the result independent of merge order.
template <int BINS>
void merge_default_accuracy(BasicDDSketch<BINS>& dst,
                            const BasicDDSketch<BINS>& src) {
    static const double DEFAULT_LOG_GAMMA = BasicDDSketch<BINS>{}.log_gamma();
    if (src.empty() || std::abs(src.log_gamma() - DEFAULT_LOG_GAMMA) > 1e-12)
        return;
    dst.merge(src);
}

/// Sentinel for a zero or nonfinite value with no logarithmic bucket.
constexpr std::int32_t SKETCH_ZERO_KEY =
    std::numeric_limits<std::int32_t>::min();

/// Vectorized bulk mapping of `n` values to DDSketch bucket keys
/// (`ceil(log(|x|) / log_gamma)`), the sketch's one costly per-value step. The
/// scatter into bins stays scalar (a histogram increment does not vectorize),
/// but this hoists every logarithm out of it. `log_gamma` must match the target
/// sketch (`DDSketch::log_gamma()`); zeros and nonfinite inputs map to
/// `SKETCH_ZERO_KEY`.
void sketch_bucket_keys(const double* values, std::int64_t n, double log_gamma,
                        std::int32_t* out_keys);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_SKETCH_H
