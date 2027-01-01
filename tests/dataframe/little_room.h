// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_LITTLE_ROOM_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_LITTLE_ROOM_H

#include <dataframe/cap_guard.h>
#include <dataframe/heap_room.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <scoped_env.h>

#include <cstddef>

namespace dftu_utils_test {

inline constexpr const char* STEP_VARIABLE = "DFTRACER_UTILS_TEST_STEP";

// A way to run one operation: `name` picks it, and its errors start with `op`.
struct Step {
    const char* name;
    const char* op;
    void (*check)(const Step& step);
    /// The least room of the runs. The threads take a few pages each in any
    /// case.
    std::size_t first_room = std::size_t{4} << 20;
};

// Runs `run` under hard caps with more and more room until one is enough. Each
// run before that is OutOfMemory, one at least in the name of the operation, as
// a step around it may refuse too. The one that ends well gives the `bytes_of`
// that a run with no cap gives.
template <class Run, class BytesOf>
void check_rooms(const Step& step, Run run, BytesOf bytes_of) {
    constexpr std::size_t LAST_ROOM = std::size_t{1} << 30;
    dftracer::utils::dstd::String want;
    {
        auto free_run = run();
        REQUIRE(free_run.has_value());
        want = bytes_of(*free_run);
    }
    const std::size_t base = heap_base();
    int named = 0;
    for (std::size_t room = step.first_room; room <= LAST_ROOM;
         room += room / 4) {
        CAPTURE(room);
        auto got = [&] {
            const ConfigGuard cap(CapGuard::with(base + room, 0));
            return run();
        }();
        if (got.has_value()) {
            CHECK(named > 0);
            CHECK((bytes_of(*got) == want));
            return;
        }
        const dftracer::utils::dstd::String text(got.error().message());
        CAPTURE(text);
        REQUIRE(got.error().is(dftracer::utils::dstd::Condition::OutOfMemory));
        named += text.find(step.op) != dftracer::utils::dstd::String::npos;
    }
    FAIL("no room was enough");
}

// Runs each step in a process of its own, as a step that finds no memory where
// it cannot give an error ends the process. `test_case` is the skipped case
// that calls run_step.
inline void check_steps(dftracer::utils::dstd::Span<const Step> steps,
                        dftracer::utils::dstd::StringView test_case) {
    for (const Step& step : steps) {
        CAPTURE(step.name);
        const ScopedEnv chosen(STEP_VARIABLE, step.name);
        const ScopedEnv threads("DFTRACER_UTILS_THREADS", "2");
        CHECK(fresh_process::run(test_case).ok());
    }
}

inline void run_step(dftracer::utils::dstd::Span<const Step> steps) {
    fresh_process::announce();
    const auto name = dftracer::utils::common::Env::get(STEP_VARIABLE);
    REQUIRE(name.has_value());
    for (const Step& step : steps)
        if (*name == step.name) return step.check(step);
    FAIL("no step has this name");
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_LITTLE_ROOM_H
