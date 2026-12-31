// SPDX-License-Identifier: MIT
// Adapted from the DDSketch reference implementations of Datadog, see
// sketch.h. Modified from the originals (Apache-2.0, Copyright 2020-2021
// Datadog, Inc.), see THIRD-PARTY-NOTICES.md.
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/heap_page.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

constexpr std::size_t SERIALIZED_HEADER_SIZE = 40;
constexpr std::size_t STORE_HEADER_SIZE = 8;
constexpr std::size_t SPECIAL_BYTES = 3 * sizeof(std::uint64_t);
constexpr std::uint32_t HAS_EXTRA = 1u << 31;
// The keys of real values stay far inside this bound. Leave room for the
// difference of two keys and for the store width.
constexpr int MAX_KEY_MAGNITUDE = 1 << 29;

}  // namespace

template <int BINS>
const std::size_t BasicDDSketch<BINS>::MAX_HEAP_BYTES =
    memory::detail::page_small_block_bytes(sizeof(Extra), alignof(Extra)) +
    2 * memory::detail::page_small_block_bytes(MAX_BINS * sizeof(std::uint32_t),
                                               alignof(std::uint32_t));

template <int BINS>
BasicDDSketch<BINS>::BasicDDSketch(double relative_accuracy)
    : gamma_((1.0 + relative_accuracy) / (1.0 - relative_accuracy)),
      log_gamma_(std::log(gamma_)),
      min_(std::numeric_limits<double>::infinity()),
      max_(-std::numeric_limits<double>::infinity()),
      count_(0),
      zero_count_(0) {}

template <int BINS>
BasicDDSketch<BINS>::BasicDDSketch(const BasicDDSketch& other)
    : gamma_(other.gamma_),
      log_gamma_(other.log_gamma_),
      min_(other.min_),
      max_(other.max_),
      count_(other.count_),
      zero_count_(other.zero_count_),
      positive_(other.positive_),
      extra_(other.extra_ ? dstd::make_unique<Extra>(*other.extra_) : nullptr) {
}

template <int BINS>
BasicDDSketch<BINS>& BasicDDSketch<BINS>::operator=(
    const BasicDDSketch& other) {
    if (this != &other) *this = BasicDDSketch(other);
    return *this;
}

template <int BINS>
template <class Visit>
void BasicDDSketch<BINS>::Store::visit(bool reverse, Visit fn) const {
    if (const auto* small = dstd::get_if<Small>(&data)) {
        for (int i = 0; i < small->used; ++i) {
            const auto& bin = small->bins[reverse ? small->used - 1 - i : i];
            if (!fn(bin.key, bin.count)) return;
        }
        return;
    }
    const auto& counts = *dstd::get_if<Dense>(&data);
    const int n = static_cast<int>(counts.size());
    for (int j = 0; j < n; ++j) {
        const int i = reverse ? n - 1 - j : j;
        if (counts[i] && !fn(offset + i, counts[i])) return;
    }
}

template <int BINS>
auto BasicDDSketch<BINS>::Store::extend(int lo, int hi, int reserve) -> Dense& {
    const int old = width();
    if (old) {
        lo = std::min(lo, offset);
        hi = std::max(hi, offset + old - 1);
    }
    lo = std::max(lo, hi - MAX_BINS + 1);
    const auto span = static_cast<std::size_t>(hi - lo + 1);
    const auto want =
        std::min<std::size_t>(MAX_BINS, std::max<std::size_t>(span, reserve));
    if (const auto* small = dstd::get_if<Small>(&data)) {
        Dense bins;
        bins.reserve(want);
        bins.resize(span);
        for (int i = 0; i < small->used; ++i) {
            const auto& bin = small->bins[i];
            bins[std::max(0, bin.key - lo)] += bin.count;
        }
        offset = lo;
        return data.template emplace<Dense>(std::move(bins));
    }
    auto& counts = *dstd::get_if<Dense>(&data);
    if (want > counts.capacity())
        counts.reserve(
            reserve ? want
                    : std::min<std::size_t>(
                          MAX_BINS, std::max(want, counts.capacity() * 2)));
    counts.resize(span);
    if (old && lo < offset) {
        const auto shift = static_cast<std::size_t>(offset - lo);
        std::memmove(counts.data() + shift, counts.data(),
                     old * sizeof(std::uint32_t));
        std::fill_n(counts.data(), shift, 0u);
    } else if (old && lo > offset) {
        const int drop = std::min(lo - offset, old);
        std::uint32_t collapsed = 0;
        for (int i = 0; i < drop; ++i)
            collapsed = dstd::bits::add_sat(collapsed, counts[i]);
        std::memmove(counts.data(), counts.data() + drop,
                     (old - drop) * sizeof(std::uint32_t));
        std::fill(counts.begin() + (old - drop), counts.begin() + old, 0u);
        counts[0] = dstd::bits::add_sat(counts[0], collapsed);
    }
    offset = lo;
    return counts;
}

template <int BINS>
DFTRACER_UTILS_ALWAYS_INLINE inline void BasicDDSketch<BINS>::Store::add(
    int key, std::uint32_t weight) {
    auto* counts = dstd::get_if<Dense>(&data);
    if (!counts && std::in_range<std::int16_t>(key) &&
        std::in_range<std::uint16_t>(weight)) {
        auto& small = *dstd::get_if<Small>(&data);
        auto& bins = small.bins;
        int i = small.used;
        while (i && bins[i - 1].key > key) --i;
        if (i && bins[i - 1].key == key) {
            const auto sum = bins[i - 1].count + weight;
            // After a bin has paid for a full array in searches, index it
            // directly. The last bin already takes one comparison.
            if ((i == small.used || sum <= MAX_BINS) &&
                std::in_range<std::uint16_t>(sum)) {
                bins[i - 1].count = static_cast<std::uint16_t>(sum);
                return;
            }
        } else if (small.used < static_cast<int>(bins.size()) &&
                   (!small.used ||
                    (key - offset < MAX_BINS &&
                     bins[small.used - 1].key - key < MAX_BINS))) {
            for (int j = small.used; j > i; --j) bins[j] = bins[j - 1];
            bins[i] = {static_cast<std::int16_t>(key),
                       static_cast<std::uint16_t>(weight)};
            ++small.used;
            offset = bins[0].key;
            return;
        }
    }
    if (!counts || static_cast<unsigned>(key - offset) >= counts->size()) {
        if (!counts || key >= offset || counts->size() < MAX_BINS)
            counts = &extend(key, key);
        key = std::max(key, offset);
    }
    auto& bin = (*counts)[key - offset];
    bin = dstd::bits::add_sat(bin, weight);
}

template <int BINS>
void BasicDDSketch<BINS>::Store::merge(const Store& other) {
    const int n = other.width();
    if (!n) return;
    if (!width()) {
        *this = other;
        return;
    }
    if (this != &other && dstd::get_if<Small>(&data) &&
        dstd::get_if<Small>(&other.data)) {
        other.visit(false, [&](int key, std::uint32_t weight) {
            add(key, weight);
            return true;
        });
        return;
    }
    const int high = other.offset + n - 1;
    auto& counts = extend(other.offset, high, n);
    other.visit(false, [&](int key, std::uint32_t weight) {
        auto& bin = counts[std::max(0, key - offset)];
        bin = dstd::bits::add_sat(bin, weight);
        return true;
    });
}

template <int BINS>
void BasicDDSketch<BINS>::add(double value, double weight) {
    if (!(weight > 0.0)) return;
    const auto w = static_cast<std::uint32_t>(
        std::min(weight, static_cast<double>(UINT32_MAX)));
    int key = SKETCH_ZERO_KEY;
    if (value != 0.0 && std::isfinite(value)) {
        const double k = std::ceil(std::log(std::abs(value)) / log_gamma_);
        if (std::abs(k) <= MAX_KEY_MAGNITUDE) key = static_cast<int>(k);
    }
    add_key(key, value, w);
}

template <int BINS>
void BasicDDSketch<BINS>::add_key(std::int32_t key, double value,
                                  std::uint32_t weight) {
    if (weight == 0) weight = 1;
    if (value < min_) min_ = value;
    if (value > max_) max_ = value;
    count_ += weight;
    if (key < -MAX_KEY_MAGNITUDE || key > MAX_KEY_MAGNITUDE) {
        if (std::isfinite(value)) {
            zero_count_ += weight;
            return;
        }
        if (!extra_) extra_ = dstd::make_unique<Extra>();
        if (std::isnan(value))
            extra_->nan += weight;
        else if (value < 0)
            extra_->minus_inf += weight;
        else
            extra_->plus_inf += weight;
    } else if (value < 0) {
        if (!extra_) extra_ = dstd::make_unique<Extra>();
        extra_->negative.add(key, weight);
    } else {
        positive_.add(key, weight);
    }
}

template <int BINS>
void BasicDDSketch<BINS>::reserve_keys(int min_key, int max_key) {
    if (min_key > max_key || min_key < -MAX_KEY_MAGNITUDE ||
        max_key > MAX_KEY_MAGNITUDE)
        return;
    min_key = std::max(min_key, max_key - MAX_BINS + 1);
    if (positive_.width()) {
        min_key = std::min(min_key, positive_.offset);
        max_key = std::max(max_key, positive_.offset + positive_.width() - 1);
        if (max_key - min_key >= MAX_BINS) return;
    }
    const int span = max_key - min_key + 1;
    if (static_cast<std::size_t>(span) <= positive_.capacity()) return;
    const int want = std::min(MAX_BINS, span + RESERVE_MARGIN);
    if (positive_.width()) {
        positive_.extend(positive_.offset, positive_.offset, want);
    } else {
        positive_.data.template emplace<typename Store::Dense>().reserve(want);
    }
}

template <int BINS>
void BasicDDSketch<BINS>::merge(const BasicDDSketch& other) {
    if (other.count_ == 0) return;
    if (other.min_ < min_) min_ = other.min_;
    if (other.max_ > max_) max_ = other.max_;
    count_ += other.count_;
    zero_count_ += other.zero_count_;
    positive_.merge(other.positive_);
    if (other.extra_) {
        if (!extra_) extra_ = dstd::make_unique<Extra>();
        extra_->negative.merge(other.extra_->negative);
        extra_->minus_inf += other.extra_->minus_inf;
        extra_->plus_inf += other.extra_->plus_inf;
        extra_->nan += other.extra_->nan;
    }
}

template <int BINS>
double BasicDDSketch<BINS>::quantile(double q) const {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    if (count_ == 0 || std::isnan(q) || min_ > max_) return nan;
    if (q <= 0.0) return min_;
    if (q >= 1.0) return extra_ && extra_->nan ? nan : max_;

    // A saturated bin no longer represents every input counted by count_.
    std::uint64_t stored = count_;
    if (count_ > UINT32_MAX) {
        stored = zero_count_;
        auto sum = [&](int, std::uint32_t weight) {
            stored += weight;
            return true;
        };
        positive_.visit(false, sum);
        if (extra_) {
            stored += extra_->minus_inf + extra_->plus_inf + extra_->nan;
            extra_->negative.visit(false, sum);
        }
    }
    // Keep rounded products such as 0.1 * 10 for ordinary ranks. Above
    // double's exact integer range, take ceil(q * stored) in integers.
    constexpr int DIGITS = std::numeric_limits<double>::digits;
    std::uint64_t target;
    if (stored <= (std::uint64_t{1} << DIGITS)) {
        target = static_cast<std::uint64_t>(
            std::ceil(q * static_cast<double>(stored)));
    } else {
        int exponent;
        const auto mantissa = static_cast<std::uint64_t>(
            std::ldexp(std::frexp(q, &exponent), DIGITS));
        const auto product = static_cast<dstd::uint128_t>(mantissa) * stored;
        const int shift = DIGITS - exponent;
        target = shift >= 128
                     ? 1
                     : 1 + static_cast<std::uint64_t>((product - 1) >> shift);
    }
    std::uint64_t cumulative = 0;
    // The harmonic mean has the same relative error at both bucket edges.
    auto estimate = [&](int key, double sign) {
        const double value =
            sign * std::pow(gamma_, key - 1) * (2.0 * gamma_ / (gamma_ + 1.0));
        return std::clamp(value, min_, max_);
    };
    int key = 0;
    auto before = [&](int index, std::uint32_t weight) {
        cumulative += weight;
        key = index;
        return cumulative < target;
    };
    if (extra_) {
        cumulative = extra_->minus_inf;
        if (cumulative >= target)
            return -std::numeric_limits<double>::infinity();
        extra_->negative.visit(true, before);
        if (cumulative >= target) return estimate(key, -1);
    }
    cumulative += zero_count_;
    if (cumulative >= target) return 0.0;
    positive_.visit(false, before);
    if (cumulative >= target) return estimate(key, 1);
    if (extra_) {
        cumulative += extra_->plus_inf;
        if (cumulative >= target)
            return std::numeric_limits<double>::infinity();
    }
    return extra_ && extra_->nan ? nan : max_;
}

template <int BINS>
std::size_t BasicDDSketch<BINS>::occupied_bins() const noexcept {
    std::size_t count = zero_count_ ? 1 : 0;
    auto add = [&](int, std::uint32_t) {
        ++count;
        return true;
    };
    positive_.visit(false, add);
    if (extra_) {
        extra_->negative.visit(false, add);
        count += (extra_->minus_inf ? 1 : 0) + (extra_->plus_inf ? 1 : 0) +
                 (extra_->nan ? 1 : 0);
    }
    return count;
}

template <int BINS>
dstd::Vector<HistogramBin> BasicDDSketch<BINS>::bins() const {
    dstd::Vector<HistogramBin> out;
    out.reserve(occupied_bins());
    auto append = [&](const Store& store, bool is_negative) {
        store.visit(is_negative, [&](int key, std::uint32_t count) {
            const double lo = std::pow(gamma_, key - 1);
            const double hi = std::pow(gamma_, key);
            out.push_back(
                {is_negative ? -hi : lo, is_negative ? -lo : hi, count});
            return true;
        });
    };
    const double inf = std::numeric_limits<double>::infinity();
    const double nan = std::numeric_limits<double>::quiet_NaN();
    if (extra_) {
        if (extra_->minus_inf) out.push_back({-inf, -inf, extra_->minus_inf});
        append(extra_->negative, true);
    }
    if (zero_count_) out.push_back({0.0, 0.0, zero_count_});
    append(positive_, false);
    if (extra_) {
        if (extra_->plus_inf) out.push_back({inf, inf, extra_->plus_inf});
        if (extra_->nan) out.push_back({nan, nan, extra_->nan});
    }
    return out;
}

template <int BINS>
dstd::Pair<int, int> BasicDDSketch<BINS>::key_range() const noexcept {
    dstd::Pair<int, int> keys{std::numeric_limits<int>::max(),
                              std::numeric_limits<int>::min()};
    const auto add = [&](const Store& store) {
        const int width = store.width();
        if (width == 0) return;
        keys.first = std::min(keys.first, store.offset);
        keys.second = std::max(keys.second, store.offset + width - 1);
    };
    add(positive_);
    if (extra_) add(extra_->negative);
    return keys;
}

template <int BINS>
void BasicDDSketch<BINS>::reset() {
    positive_ = Store{};
    extra_.reset();
    min_ = std::numeric_limits<double>::infinity();
    max_ = -std::numeric_limits<double>::infinity();
    count_ = 0;
    zero_count_ = 0;
}

template <int BINS>
std::size_t BasicDDSketch<BINS>::serialized_size() const {
    return SERIALIZED_HEADER_SIZE + STORE_HEADER_SIZE +
           positive_.width() * sizeof(std::uint32_t) +
           (extra_ ? SPECIAL_BYTES + STORE_HEADER_SIZE +
                         extra_->negative.width() * sizeof(std::uint32_t)
                   : 0);
}

template <int BINS>
dstd::Vector<std::uint8_t> BasicDDSketch<BINS>::serialize() const {
    dstd::Vector<std::uint8_t> buf;
    serialize_into(buf);
    return buf;
}

template <int BINS>
void BasicDDSketch<BINS>::write_to(std::uint8_t* p) const {
    dstd::write_f64_le(p, gamma_);
    dstd::write_f64_le(p + 8, min_);
    dstd::write_f64_le(p + 16, max_);
    dstd::write_u64_le(p + 24, count_);
    dstd::write_u64_le(p + 32, zero_count_);
    p += SERIALIZED_HEADER_SIZE;
    auto write_store = [&](const Store& store, std::uint32_t flag) {
        dstd::write_u32_le(p, static_cast<std::uint32_t>(store.offset));
        dstd::write_u32_le(p + 4,
                           flag | static_cast<std::uint32_t>(store.width()));
        p += STORE_HEADER_SIZE;
        const auto bytes = store.width() * sizeof(std::uint32_t);
        std::memset(p, 0, bytes);
        store.visit(false, [&](int key, std::uint32_t weight) {
            dstd::write_u32_le(p + (key - store.offset) * sizeof(weight),
                               weight);
            return true;
        });
        p += bytes;
    };
    write_store(positive_, extra_ ? HAS_EXTRA : 0);
    if (extra_) {
        dstd::write_u64_le(p, extra_->minus_inf);
        dstd::write_u64_le(p + 8, extra_->plus_inf);
        dstd::write_u64_le(p + 16, extra_->nan);
        p += SPECIAL_BYTES;
        write_store(extra_->negative, 0);
    }
}

bool sketch_may_have_negative_bins(dstd::StringView encoded,
                                   dstd::String& scratch) {
    constexpr auto header = SERIALIZED_HEADER_SIZE + STORE_HEADER_SIZE;
    static_assert(header % 3 == 0);
    if (!dstd::base64_decode_into(encoded.substr(0, header / 3 * 4), scratch) ||
        scratch.size() != header)
        return true;
    const auto* start = reinterpret_cast<const std::uint8_t*>(scratch.data());
    return (dstd::read_u32_le(start + header - sizeof(std::uint32_t)) &
            HAS_EXTRA) != 0 ||
           !std::isfinite(dstd::read_f64_le(start + 8)) ||
           !std::isfinite(dstd::read_f64_le(start + 16));
}

template <int BINS>
dstd::Optional<BasicDDSketch<BINS>> BasicDDSketch<BINS>::try_deserialize(
    const std::uint8_t* data, std::size_t len) {
    if (!data || len < SERIALIZED_HEADER_SIZE + STORE_HEADER_SIZE)
        return dstd::nullopt;
    dstd::LeReader r(data, len);
    BasicDDSketch s;
    if (!r.f64(s.gamma_) || !std::isfinite(s.gamma_) || s.gamma_ <= 1.0 ||
        !r.f64(s.min_) || std::isnan(s.min_) || !r.f64(s.max_) ||
        std::isnan(s.max_) || !r.u64(s.count_) || !r.u64(s.zero_count_) ||
        s.zero_count_ > s.count_)
        return dstd::nullopt;
    s.log_gamma_ = std::log(s.gamma_);
    std::uint64_t left = s.count_ - s.zero_count_;
    const auto inf = std::numeric_limits<double>::infinity();
    bool has_extra = false;
    bool saturated = false;
    auto read_store = [&](Store& store, bool is_negative) {
        std::int32_t offset = 0;
        std::uint32_t n = 0;
        if (!r.i32(offset) || !r.u32(n)) return false;
        if (!is_negative) {
            has_extra = (n & HAS_EXTRA) != 0;
            n &= ~HAS_EXTRA;
        }
        if (n > MAX_BINS) return false;
        const auto* bins = r.take(std::size_t{n} * sizeof(std::uint32_t));
        if (!bins) return false;
        // In 0.1.2 on ARM, infinity collapsed all other keys into the
        // first bin. A lone finite sample is the opposite extremum.
        if (!has_extra && (n == 128 || n == 2048) &&
            offset == INT32_MAX - static_cast<int>(n - 1)) {
            const bool neg = s.min_ == -inf;
            const double other = neg ? s.max_ : s.min_;
            const auto* last = bins + (n - 1) * sizeof(std::uint32_t);
            const auto first = dstd::read_u32_le(bins);
            const auto high = dstd::read_u32_le(last);
            if (neg == (s.max_ == inf) || other == 0 || !first || !high ||
                (first != 1 && std::isfinite(other)) ||
                left != std::uint64_t{first} + high ||
                !std::all_of(bins + sizeof(first), last,
                             [](auto b) { return b == 0; }))
                return false;
            s.count_ = s.zero_count_;
            s.add(std::isinf(other) ? std::nan("") : other, first);
            s.add(neg ? -inf : inf, high);
            left = 0;
            return true;
        }
        // Scalar nonfinite keys were INT32_MIN on x86. On ARM, NaN
        // shared key zero with real values around one.
        const bool arm_nan =
            offset == 0 && (s.min_ > s.max_ || (s.min_ == 0 && s.max_ == 0));
        if (!has_extra && n == 1 && left &&
            (offset == SKETCH_ZERO_KEY || offset == INT32_MAX || arm_nan) &&
            dstd::read_u32_le(bins) ==
                std::min<std::uint64_t>(left, UINT32_MAX)) {
            s.extra_ = dstd::make_unique<Extra>();
            if (s.min_ == inf && s.max_ == -inf) {
                s.extra_->nan = s.count_;
                s.zero_count_ = 0;
            } else if (s.min_ == -inf && s.max_ == inf && left >= 2) {
                // Both signs shared one bin. Only the two endpoints are
                // certain. Keep the rest in the legacy zero bucket.
                s.extra_->minus_inf = s.extra_->plus_inf = 1;
                s.zero_count_ += left - 2;
            } else if (s.min_ == -inf && s.max_ == (s.zero_count_ ? 0 : -inf)) {
                s.extra_->minus_inf = left;
            } else if (s.max_ == inf && s.min_ == (s.zero_count_ ? 0 : inf)) {
                s.extra_->plus_inf = left;
            } else if (s.zero_count_ && s.min_ == 0 && s.max_ == 0) {
                s.extra_->nan = left;
            } else {
                return false;
            }
            left = 0;
            return true;
        }
        if (offset < -MAX_KEY_MAGNITUDE || offset > MAX_KEY_MAGNITUDE)
            return false;
        if (!n) return true;
        // In 0.1.2 reserve_keys could write a range with no samples.
        if (!has_extra && !left)
            return std::all_of(bins, bins + n * sizeof(std::uint32_t),
                               [](std::uint8_t b) { return b == 0; });
        store.offset = offset;
        auto& counts = store.data.template emplace<typename Store::Dense>(n);
        const auto before = left;
        for (auto& bin : counts) {
            bin = dstd::read_u32_le(bins);
            if (bin > left) return false;
            left -= bin;
            saturated |= bin == UINT32_MAX;
            bins += sizeof(bin);
        }
        return left < before;
    };
    if (!read_store(s.positive_, false)) return dstd::nullopt;
    if (has_extra) {
        s.extra_ = dstd::make_unique<Extra>();
        auto& x = *s.extra_;
        const auto before = left;
        for (auto* count : {&x.minus_inf, &x.plus_inf, &x.nan}) {
            if (!r.u64(*count) || *count > left) return dstd::nullopt;
            left -= *count;
        }
        if (!read_store(x.negative, true) || left == before)
            return dstd::nullopt;
    }
    if (r.remaining() || (left && !saturated)) return dstd::nullopt;
    if (s.min_ > s.max_ || s.count_ == (s.extra_ ? s.extra_->nan : 0)) {
        if (s.min_ != inf || s.max_ != -inf) return dstd::nullopt;
        // The old zero sentinel also counted NaNs. Only an all-NaN group
        // kept the empty extrema, so mixed groups cannot be separated.
        if (!has_extra && s.count_ && s.zero_count_ == s.count_) {
            s.extra_ = dstd::make_unique<Extra>();
            s.extra_->nan = std::exchange(s.zero_count_, 0);
        }
        if (s.count_ && (!s.extra_ || s.extra_->nan != s.count_))
            return dstd::nullopt;
    }
    return s;
}

template <int BINS>
BasicDDSketch<BINS> BasicDDSketch<BINS>::deserialize(const std::uint8_t* data,
                                                     std::size_t len) {
    return try_deserialize(data, len).value_or(BasicDDSketch{});
}

template class DFTRACER_UTILS_TEMPLATE_EXPORT BasicDDSketch<2048>;
template class DFTRACER_UTILS_TEMPLATE_EXPORT BasicDDSketch<2304>;

}  // namespace dftracer::utils::dataframe
