// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_FILEIO_PARALLEL_WRITER_SUPPORT_H
#define DFTRACER_UTILS_TESTS_FILEIO_PARALLEL_WRITER_SUPPORT_H

// Helpers shared by the parallel writer tests.

#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/parallel/parallel_writer.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <file_faults.h>
#include <short_writes.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace writer_test {

inline dftracer::utils::dstd::Path tmp_path(
    dftracer::utils::dstd::StringView name) {
    return dftu_utils_test::make_unique_test_path(name);
}

inline dftracer::utils::dstd::ByteView sv(dftracer::utils::dstd::StringView s) {
    return dftracer::utils::dstd::ByteView(s.data(), s.size());
}

/// Text of @p bytes bytes where each part tells its place.
inline dftracer::utils::dstd::String long_text(std::size_t bytes) {
    dftracer::utils::dstd::String text;
    while (text.size() < bytes)
        dftracer::utils::dstd::fmt_append<"{};">(text, text.size());
    text.resize(bytes);
    return text;
}

/// One write call of a writer.
struct Write {
    enum class Part { Header, Chunk, Footer };
    Part part;
    std::size_t worker;
    dftracer::utils::dstd::ByteView data;
};

inline Write header(dftracer::utils::dstd::ByteView data) {
    return Write{Write::Part::Header, 0, data};
}

inline Write chunk(std::size_t worker, dftracer::utils::dstd::ByteView data) {
    return Write{Write::Part::Chunk, worker, data};
}

inline Write footer(dftracer::utils::dstd::ByteView data) {
    return Write{Write::Part::Footer, 0, data};
}

using dftu_utils_test::ShortWrites;

/// What a run of writes opens and records.
struct Run {
    std::size_t workers = 1;
    bool gzip = false;
    /// Whether open() gets the scope the run is in.
    bool scoped = false;
    /// Whether the writes go through @ref ShortWrites.
    bool is_short = false;
    /// When set, receives the paths of output_files() before the close.
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path>* paths = nullptr;
};

/// Opens the writer that @p make gives at @p path, makes each of @p writes and
/// closes it. Gives 0, or the number of the step that failed: 1 for the open,
/// then one for each write and for the close.
template <class Make>
dftracer::utils::coro::CoroTask<int> write_steps(
    Make make, dftracer::utils::dstd::Path path, Run run,
    dftracer::utils::dstd::Span<const Write> writes,
    dftracer::utils::coro::Scope* scope) {
    auto w = make();
    auto opening = w->open(std::move(path), run.workers, run.gzip, scope);
    const auto open_result = co_await opening;
    if (open_result != 0) co_return 1;
    for (std::size_t i = 0; i < writes.size(); ++i) {
        const Write& one = writes[i];
        auto writing = one.part == Write::Part::Header
                           ? w->write_header(one.data)
                       : one.part == Write::Part::Footer
                           ? w->write_footer(one.data)
                           : w->write_chunk(one.worker, one.data);
        const int written = co_await std::move(writing);
        if (written != 0) {
            auto closing = w->close();
            static_cast<void>(co_await closing);
            co_return static_cast<int>(i) + 2;
        }
    }
    if (run.paths)
        for (const auto& file : w->output_files())
            run.paths->push_back(file.path);
    const auto close_result = co_await w->close();
    co_return close_result == 0 ? 0 : static_cast<int>(writes.size()) + 2;
}

/// @ref write_steps on a runtime of two threads.
template <class Make>
int run_writes(Make make, dftracer::utils::dstd::PathView path, Run run,
               dftracer::utils::dstd::Span<const Write> writes,
               dftracer::utils::dstd::StringView name) {
    dftracer::utils::Runtime runtime(
        run.is_short ? ShortWrites::config()
                     : dftracer::utils::ExecutorConfig{.thread_count = 2});
    int result = -1;
    auto body = [&](dftracer::utils::coro::Scope& s)
        -> dftracer::utils::coro::CoroTask<void> {
        auto steps = write_steps(make, dftracer::utils::dstd::Path(path), run,
                                 writes, run.scoped ? &s : nullptr);
        result = co_await steps;
    };
    dftu_utils_test::ok(runtime
                            .submit(dftracer::utils::coro::with_scope(body),
                                    dftracer::utils::dstd::String(name))
                            .get());
    return result;
}

#if DFTRACER_UTILS_TEST_PROBES
/// A failed close of the output is the error of the close, and an interrupted
/// one is no error.
template <class Make>
void check_closes(Make make, Run run,
                  dftracer::utils::dstd::Span<const Write> writes) {
    using dftu_utils_test::FileCall;
    using dftu_utils_test::FileFault;
    // The faults are in the calls of the thread pool.
    run.is_short = true;
    for (const FileFault fault : {FileFault::Interrupted, FileFault::Failed}) {
        CAPTURE(static_cast<int>(fault));
        const dftu_utils_test::ScopedTestDir dir("writer_close");
        dftu_utils_test::PlannedFault close(FileCall::Close, fault);
        const int want = fault == FileFault::Failed
                             ? static_cast<int>(writes.size()) + 2
                             : 0;
        CHECK(run_writes(make, dir.file("out"), run, writes, "close") == want);
        CHECK(close.was_taken());
    }
}
#endif

}  // namespace writer_test

#endif  // DFTRACER_UTILS_TESTS_FILEIO_PARALLEL_WRITER_SUPPORT_H
