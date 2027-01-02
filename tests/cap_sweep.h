// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CAP_SWEEP_H
#define DFTRACER_UTILS_TESTS_CAP_SWEEP_H

// Runs a file write again and again with more memory left under a hard cap, so
// that each allocation of the write is the refused one in some run.

#include <dataframe/cap_guard.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

#include <cstddef>
#include <string>
#include <string_view>

namespace cap_sweep {

// A thread with no heap page yet needs one for the text, and other threads can
// take the last ones first.
constexpr std::size_t LEAST_ROOM_FOR_TEXT = std::size_t{3} << 20;

struct Outcome {
    int written = 0;
    int refused = 0;
};

inline std::size_t entry_count(dftracer::utils::dstd::PathView folder) {
    auto dir = dftracer::utils::dstd::Dir::open(folder);
    REQUIRE(dir.has_value());
    auto entries = dir->entries();
    REQUIRE(entries.has_value());
    std::size_t count = 0;
    for (const auto& entry : *entries) {
        MESSAGE("entry " << std::string(entry.name));
        ++count;
    }
    return count;
}

// Calls `write(folder)` once for each of `rooms`, the bytes left under the cap,
// with a budget of the cap over `budget_share`, and then `check(folder)`. A
// write that failed must say OutOfMemory and how many bytes, and must have left
// nothing in the folder when it returned.
template <class Write, class Check>
Outcome run(dftracer::utils::dstd::Span<const std::size_t> rooms, Write write,
            Check check, std::size_t budget_share = 1) {
    Outcome outcome;
    {
        // Starts the threads of the runtime, which would count as the write's.
        auto temp = dftu_utils_test::make_temp_dir("cap-sweep");
        auto written = write(temp.path());
        dftu_utils_test::require_ok(written, "the write with no cap");
        check(temp.path());
    }
    for (const std::size_t room : rooms) {
        CAPTURE(room);
        auto temp = dftu_utils_test::make_temp_dir("cap-sweep");
        dftracer::utils::default_runtime().wait_all();
        dftracer::utils::memory::detail::trim(
            dftracer::utils::memory::detail::Mode::All);
        dftracer::utils::dstd::Result<void> written;
        {
            const std::size_t cap =
                cap_for(dftracer::utils::memory::detail::backed_total() + room);
            ConfigGuard guard(CapGuard::with(cap, cap / budget_share));
            written = write(temp.path());
        }
        if (written) {
            ++outcome.written;
            check(temp.path());
            continue;
        }
        ++outcome.refused;
        const std::string text(written.error().message());
        CAPTURE(text);
        CHECK(
            written.error().is(dftracer::utils::dstd::Condition::OutOfMemory));
        // With next to no room an error can lack the memory for its own text.
        // Its message is then the name of the condition.
        const bool has_no_text =
            room < LEAST_ROOM_FOR_TEXT && text == "OUT_OF_MEMORY";
        CHECK((has_no_text || text.find(" bytes") != std::string::npos));
        CHECK(entry_count(temp.path()) == 0);
    }
    return outcome;
}

}  // namespace cap_sweep

#endif  // DFTRACER_UTILS_TESTS_CAP_SWEEP_H
