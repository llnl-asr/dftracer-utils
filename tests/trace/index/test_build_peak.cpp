// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/open_extent.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/build_batch_helpers.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <thread>

using namespace dftracer::utils;

namespace {

constexpr int EVENTS = 3000;

dstd::String write_trace(dstd::CStringView dir, int n) {
    return build_batch_helpers::write_synthetic_trace(dir, "t", n, EVENTS);
}

std::size_t peak_live(dstd::Span<const dstd::String> files,
                      dstd::CStringView index_dir) {
    trace::index::build::IndexBuildBatchResult result;
    const auto bytes = build_batch_helpers::peak_live_above_start([&] {
        result = build_batch_helpers::run_batch_build(
            1, "build-peak", files, index_dir,
            [](trace::index::build::IndexBuildBatchConfig& config) {
                config.parallelism = 1;
            });
    });
    REQUIRE(result.indexed == files.size());
    return bytes;
}

}  // namespace

TEST_SUITE("IndexBuildPeak") {
    TEST_CASE("one worker holds the state of a file only until it is written") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::String> files;
        for (int i = 0; i < 64; ++i)
            files.emplace_back(write_trace(env.dir(), i));
        const dstd::Vector<dstd::String> few(files.begin(), files.begin() + 16);
        // The store trains each namespace's dictionary on samples that fill
        // within the first files, so 16 files hold as many sample bytes as 64.
        const auto samples =
            dftracer::utils::store::engine::g_dict_sample_bytes.exchange(
                std::size_t{256} << 10);

        const auto small = peak_live(few, env.dir() + "/idx16");
        const auto large = peak_live(files, env.dir() + "/idx64");
        dftracer::utils::store::engine::g_dict_sample_bytes.store(samples);
        MESSAGE("peak live bytes: 16 files " << small << ", 64 files "
                                             << large);
        constexpr std::size_t BUDGET = std::size_t{48} << 20;
        // Four times the files may not add more than a few hundred KB each.
        constexpr std::size_t GROWTH = std::size_t{8} << 20;
        CHECK(small < BUDGET);
        CHECK(large < BUDGET);
        CHECK(large < small + GROWTH);
    }
}
