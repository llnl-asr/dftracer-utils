// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_READER_MEMBER_CACHE_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_READER_MEMBER_CACHE_HELPERS_H

#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <generator_ok.h>
#include <testing_runtime.h>

#include <cstdint>

namespace member_cache_helpers {

// `n` POSIX events, one per line, in a JSON array.
inline dftracer::utils::dstd::String make_trace(int n) {
    dftracer::utils::dstd::String s = "[\n";
    for (int i = 0; i < n; ++i) {
        s += "{\"id\":" + dftracer::utils::dstd::to_string(i) +
             ",\"name\":\"op\",\"cat\":\"POSIX\",\"ts\":" +
             dftracer::utils::dstd::to_string(1000 + i) +
             ",\"dur\":10,\"ph\":1}\n";
    }
    return s;
}

// The lines a reader returns for `gz` over the index at `idx`.
inline std::int64_t read_line_count(dftracer::utils::dstd::CStringView gz,
                                    dftracer::utils::dstd::CStringView idx) {
    std::int64_t count = 0;
    dftu_utils_test::run_coro([&](dftracer::utils::coro::Scope&)
                                  -> dftracer::utils::coro::CoroTask<void> {
        dftracer::utils::trace::reader::TraceReader reader(
            dftracer::utils::trace::reader::TraceReaderConfig{
                dftracer::utils::dstd::String(gz),
                dftracer::utils::dstd::String(idx)});
        auto gen = dftu_utils_test::ok_items(
            reader.read_lines(dftracer::utils::trace::reader::ReadConfig{}));
        while (true) {
            auto has_next = co_await gen.next();
            if (!has_next) break;
            ++count;
        }
        co_return;
    });
    return count;
}

}  // namespace member_cache_helpers

#endif
