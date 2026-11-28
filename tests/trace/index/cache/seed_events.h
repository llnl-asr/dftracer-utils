// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_INDEX_CACHE_SEED_EVENTS_H
#define DFTRACER_UTILS_TESTS_TRACE_INDEX_CACHE_SEED_EVENTS_H

#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>

namespace dftu_seed_test {

struct TestEvent {
    std::uint64_t ts;
    std::uint64_t dur;
    bool metadata = false;
};

/// The trace lines of `events`: a process_name record for a metadata event,
/// else a read with its ts and dur.
inline dftracer::utils::dstd::String trace_text(
    dftracer::utils::dstd::Span<const TestEvent> events) {
    dftracer::utils::dstd::String lines;
    for (const TestEvent& e : events) {
        if (e.metadata) {
            lines +=
                "{\"ph\":4,\"name\":\"process_name\",\"cat\":\"dftracer\","
                "\"pid\":1,\"tid\":1,\"args\":{\"name\":\"app\"}}\n";
            continue;
        }
        dftracer::utils::dstd::fmt_append<
            "{\"ph\":1,\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,"
            "\"tid\":1,\"ts\":{},\"dur\":{}{}\n">(lines, e.ts, e.dur,
                                                  R"(,"args":{}})");
    }
    return lines;
}

/// Folds `events` into the three seeds as the files' events define them: every
/// event that is not metadata, the earliest start above 0, the latest end.
/// `any_start` carries over from the events folded before.
template <class Count>
void add_seed_reference(dftracer::utils::dstd::Span<const TestEvent> events,
                        Count& count, std::uint64_t& ts_min,
                        std::uint64_t& ts_max, bool& any_start) {
    for (const TestEvent& e : events) {
        if (e.metadata) continue;
        ++count;
        if (e.ts > 0 && (!any_start || e.ts < ts_min)) {
            ts_min = e.ts;
            any_start = true;
        }
        if (e.ts + e.dur > ts_max) ts_max = e.ts + e.dur;
    }
}

}  // namespace dftu_seed_test

#endif  // DFTRACER_UTILS_TESTS_TRACE_INDEX_CACHE_SEED_EVENTS_H
