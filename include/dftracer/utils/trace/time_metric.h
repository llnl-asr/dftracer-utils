// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_TIME_METRIC_H
#define DFTRACER_UTILS_TRACE_TIME_METRIC_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

#include <cmath>
#include <cstdint>
#include <type_traits>

namespace dftracer::utils::trace {

/// Time unit a trace records ts/dur in, declared via the CM metadata event
/// {"name":"CM","ph":4,"args":{"name":"time_metric","value":"NS"}}.
/// Microseconds (US) is the canonical unit; an absent or unknown metric is US.
enum class TimeMetric { Us, Ns, Ms, Sec };

inline TimeMetric parse_time_metric(dstd::StringView value) {
    if (value == "NS") return TimeMetric::Ns;
    if (value == "MS") return TimeMetric::Ms;
    if (value == "SEC") return TimeMetric::Sec;
    return TimeMetric::Us;
}

inline dstd::StringView time_metric_to_string(TimeMetric metric) {
    switch (metric) {
        case TimeMetric::Ns:
            return "NS";
        case TimeMetric::Ms:
            return "MS";
        case TimeMetric::Sec:
            return "SEC";
        case TimeMetric::Us:
        default:
            return "US";
    }
}

inline std::uint64_t time_metric_ns_per_unit(TimeMetric metric) {
    switch (metric) {
        case TimeMetric::Ns:
            return 1ULL;
        case TimeMetric::Us:
            return 1000ULL;
        case TimeMetric::Ms:
            return 1000000ULL;
        case TimeMetric::Sec:
            return 1000000000ULL;
        default:
            return 1000ULL;
    }
}

/// Convert a value from unit `from` to unit `to`. Units are exact powers of
/// ten, so one factor divides the other; a downscale (e.g. NS->US) truncates.
inline std::uint64_t scale_between(TimeMetric from, TimeMetric to,
                                   std::uint64_t value) {
    if (from == to) return value;
    std::uint64_t nf = time_metric_ns_per_unit(from);
    std::uint64_t nt = time_metric_ns_per_unit(to);
    return nf >= nt ? value * (nf / nt) : value / (nt / nf);
}

inline std::uint64_t scale_to_us(TimeMetric metric, std::uint64_t value) {
    return scale_between(metric, TimeMetric::Us, value);
}

/// Multiplier that converts a native value to microseconds, for fractional
/// durations/thresholds. US -> 1.0, NS -> 0.001, MS -> 1000.0, SEC -> 1e6.
inline double time_metric_us_scale(TimeMetric metric) {
    return static_cast<double>(time_metric_ns_per_unit(metric)) / 1000.0;
}

/// One edge of a time window in microseconds. A whole number keeps every digit,
/// where a double rounds one past 2^53.
class TimeBound {
   public:
    template <class T>
        requires(std::is_integral_v<T> && !std::is_same_v<T, bool>)
    constexpr TimeBound(T us) noexcept
        : us_(static_cast<double>(us)), is_whole_(!(us_ < 0)) {
        if (is_whole_) first_ = static_cast<std::uint64_t>(us);
    }
    template <class T>
        requires std::is_floating_point_v<T>
    TimeBound(T us) noexcept : us_(static_cast<double>(us)) {
        const double up = std::ceil(us_);
        is_past_ = !(up < 0x1p64);
        is_whole_ = !is_past_ && up == us_ && up >= 0;
        first_ = is_past_ || !(up > 0) ? 0 : static_cast<std::uint64_t>(up);
    }

    /// The edge as a double, which can round it.
    constexpr double us() const noexcept { return us_; }
    /// The first whole time at or after the edge, when one is below 2^64.
    constexpr dstd::Optional<std::uint64_t> first() const noexcept {
        return is_past_ ? dstd::nullopt : dstd::Optional<std::uint64_t>(first_);
    }
    /// The edge itself, when it is a whole number from 0 to 2^64 - 1.
    constexpr dstd::Optional<std::uint64_t> whole() const noexcept {
        return is_whole_ ? dstd::Optional<std::uint64_t>(first_)
                         : dstd::nullopt;
    }
    /// Whether us() rounds the edge.
    constexpr bool is_rounded() const noexcept {
        return is_whole_ &&
               (us_ >= 0x1p64 || static_cast<std::uint64_t>(us_) != first_);
    }
    constexpr bool is_after(std::uint64_t time) const noexcept {
        return is_past_ || time < first_;
    }
    constexpr bool is_before(std::uint64_t time) const noexcept {
        return !is_past_ && (is_whole_ ? first_ < time : first_ <= time);
    }

    friend constexpr bool operator==(const TimeBound&,
                                     const TimeBound&) noexcept = default;
    friend constexpr bool operator<(const TimeBound& a,
                                    const TimeBound& b) noexcept {
        if (a.us_ != b.us_) return a.us_ < b.us_;
        if (a.is_past_ != b.is_past_) return b.is_past_;
        return a.first_ < b.first_;
    }

   private:
    double us_;
    std::uint64_t first_ = 0;
    bool is_past_ = false;
    bool is_whole_ = false;
};

/// Per-file time-unit state carried across rows on a read: `metric` is the
/// file's native unit (from its CM declaration); `target`, when set, requests
/// scaling ts/dur from `metric` into that unit.
struct TimeScaleState {
    TimeMetric metric = TimeMetric::Us;
    dstd::Optional<TimeMetric> target;
};

}  // namespace dftracer::utils::trace

#endif  // DFTRACER_UTILS_TRACE_TIME_METRIC_H
