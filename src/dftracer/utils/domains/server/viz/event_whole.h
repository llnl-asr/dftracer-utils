// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_EVENT_WHOLE_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_EVENT_WHOLE_H

// A whole number of a served record, such as a pid, a tid or a time. Internal
// to the server.

#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <simdjson.h>

#include <compare>
#include <concepts>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::domains::server {

// A whole number from the smallest int64 to the largest uint64, so the pid
// 2^64-1 is not the pid -1.
struct EventWhole {
    // Of a negative number, the bits of its int64.
    std::uint64_t bits = 0;
    bool is_negative = false;

    constexpr EventWhole() = default;
    template <std::integral T>
    constexpr EventWhole(T v)
        : bits(static_cast<std::uint64_t>(v)), is_negative(v < T{0}) {}

    double as_double() const {
        return is_negative
                   ? static_cast<double>(static_cast<std::int64_t>(bits))
                   : static_cast<double>(bits);
    }
    dstd::String text() const {
        return is_negative ? dstd::to_string(static_cast<std::int64_t>(bits))
                           : dstd::to_string(bits);
    }

    friend constexpr bool operator==(const EventWhole&,
                                     const EventWhole&) = default;
    friend constexpr std::strong_ordering operator<=>(const EventWhole& a,
                                                      const EventWhole& b) {
        if (a.is_negative != b.is_negative)
            return b.is_negative <=> a.is_negative;
        return a.bits <=> b.bits;
    }
};

// The pid or tid shown for an event that has none. No dftracer record spells
// it.
inline constexpr EventWhole NO_ID = -1;

template <typename BuilderType>
void tag_invoke(simdjson::serialize_tag, BuilderType& b, const EventWhole& v) {
    if (v.is_negative)
        b.append(static_cast<std::int64_t>(v.bits));
    else
        b.append(v.bits);
}

}  // namespace dftracer::utils::domains::server

template <>
struct dftracer::utils::dstd::Hash<
    dftracer::utils::domains::server::EventWhole> {
    using is_avalanching = void;

    std::size_t operator()(
        const dftracer::utils::domains::server::EventWhole& v) const noexcept {
        return Hash<std::uint64_t>{}(v.bits);
    }
};

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_EVENT_WHOLE_H
