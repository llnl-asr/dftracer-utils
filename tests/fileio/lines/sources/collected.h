// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_FILEIO_LINES_SOURCES_COLLECTED_H
#define DFTRACER_UTILS_TESTS_FILEIO_LINES_SOURCES_COLLECTED_H

#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/lines/line_types.h>

#include <cstddef>

namespace line_source_test {

/// The lines a source gave, their numbers, and the error that ended it.
struct Collected {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> lines;
    dftracer::utils::dstd::Vector<std::size_t> numbers;
    dftracer::utils::dstd::Optional<dftracer::utils::dstd::Error> error;

    dftracer::utils::dstd::Result<int> status() const {
        if (error) return dftracer::utils::dstd::Result<int>(*error);
        return 0;
    }
};

inline dftracer::utils::coro::CoroTask<Collected> collect_lines(
    dftracer::utils::coro::AsyncGenerator<
        dftracer::utils::dstd::Result<dftracer::utils::fileio::lines::Line>>
        gen) {
    Collected out;
    while (true) {
        auto next = co_await gen.next();
        if (!next) break;
        if (!*next) {
            out.error = next->error();
            break;
        }
        out.lines.push_back(dftracer::utils::dstd::String((*next)->content));
        out.numbers.push_back((*next)->line_number);
    }
    co_return out;
}

}  // namespace line_source_test

#endif  // DFTRACER_UTILS_TESTS_FILEIO_LINES_SOURCES_COLLECTED_H
