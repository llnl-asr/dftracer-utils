// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_INDEX_TRACE_INDEX_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_INDEX_TRACE_INDEX_HELPERS_H
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/store.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstddef>

namespace trace_index_helpers {

// `body` as `<file_name>.gz` over gzip members of about `member_bytes` bytes.
inline dftracer::utils::dstd::Path write_multimember_gz(
    dftracer::utils::dstd::PathView dir,
    dftracer::utils::dstd::StringView file_name,
    dftracer::utils::dstd::StringView body, std::size_t member_bytes) {
    const auto plain = dir / file_name;
    dftracer::utils::dstd::fs::write_file(plain, body).discard();
    const auto gz = dftu_utils_test::with_suffix(plain, ".gz");
    REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(plain, gz,
                                                               member_bytes));
    dftracer::utils::dstd::fs::remove(plain).discard();
    return gz;
}

// Drops the copy of `ext` that the index of `gz` holds.
inline void drop_extension(
    dftracer::utils::dstd::PathView gz,
    dftracer::utils::trace::index::store::IndexExtension ext) {
    const auto opened = dftu_utils_test::open_test_index(
        dftracer::utils::trace::internal::determine_index_path(gz));
    auto build = dftu_utils_test::rebuild_test_file(opened, gz);
    build.keep_older_copies();
    build.clear(ext);
    dftu_utils_test::commit_test_build(build);
}

// Makes every directory of the index of `gz` read-only while it lives, so no
// writer can start and no catalog write lands. The open stores close first:
// an open writer keeps writing through its open files. `locked` is false
// where permissions do not bind (root).
struct ReadOnlyIndex {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> dirs;
    bool locked = false;
    explicit ReadOnlyIndex(dftracer::utils::dstd::PathView gz) {
        REQUIRE(dftracer::utils::store::Store::close_all().has_value());
        const dftracer::utils::dstd::Path root =
            dftracer::utils::trace::index::store_of(
                dftracer::utils::trace::internal::determine_index_path(gz));
        REQUIRE(dftracer::utils::dstd::fs::is_directory(root).value_or(false));
        REQUIRE(dftracer::utils::dstd::fs::walk(
                    root,
                    [&](dftracer::utils::dstd::PathView path,
                        dftracer::utils::dstd::fs::FileKind kind) {
                        if (kind ==
                            dftracer::utils::dstd::fs::FileKind::Directory)
                            dirs.emplace_back(path);
                        return dftracer::utils::dstd::fs::WalkAction::Continue;
                    })
                    .has_value());
        for (auto it = dirs.rbegin(); it != dirs.rend(); ++it)
            REQUIRE(dftracer::utils::dstd::fs::set_permissions(*it, 0550)
                        .has_value());
        const dftracer::utils::dstd::Path probe = root / "probe";
        locked =
            !dftracer::utils::dstd::fs::create_directory(probe).has_value();
        if (!locked) dftracer::utils::dstd::fs::remove(probe).discard();
    }
    ~ReadOnlyIndex() {
        for (const auto& d : dirs)
            dftracer::utils::dstd::fs::set_permissions(d, 0750).discard();
    }
    ReadOnlyIndex(const ReadOnlyIndex&) = delete;
    ReadOnlyIndex& operator=(const ReadOnlyIndex&) = delete;
};

// A 40 event trace named `t<n>.pfw.gz`.
inline dftracer::utils::dstd::Path write_small_trace(
    dftracer::utils::dstd::PathView dir, int n) {
    dftracer::utils::dstd::String out;
    out += "[\n";
    for (int i = 0; i < 40; ++i) {
        dftracer::utils::dstd::fmt_append<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":1,\"tid\":"
            "1,\"ph\":1,\"ts\":{},\"dur\":3,\"args\":{\"fname\":\"/data/"
            "f{}\"}}\n">(out, i, 1000 + i * 10, n);
    }
    out += "]\n";
    return dftu_utils_test::write_gz_trace(
        dftracer::utils::dstd::PathView(dir) /
            dftracer::utils::dstd::fmt<"t{:04}.pfw.gz">(n),
        out);
}

// One span per member, each with the member's offsets and lines.
template <class Spans, class Members>
void check_spans_match_members(const Spans& spans, const Members& members) {
    REQUIRE(spans.size() == members.size());
    for (std::size_t i = 0; i < spans.size(); ++i) {
        CHECK(spans[i].uc_offset == members[i].uc_offset);
        CHECK(spans[i].uc_size == members[i].uc_size);
        CHECK(spans[i].first_line_num == members[i].first_line_num);
        CHECK(spans[i].last_line_num == members[i].last_line_num);
    }
}

// The columns of two blocks agree in path, kind, rows and bits.
template <class Columns>
void check_columns_match(const Columns& got, const Columns& expected) {
    REQUIRE(got.size() == expected.size());
    for (std::size_t i = 0; i < got.size(); ++i) {
        CHECK(got[i].path == expected[i].path);
        CHECK(got[i].kind == expected[i].kind);
        CHECK(got[i].rows == expected[i].rows);
        CHECK(got[i].bits == expected[i].bits);
    }
}

// How many lines the query reads from `trace`; a `buffer_size` of 0 keeps the
// reader default.
inline std::size_t count_rows(dftracer::utils::dstd::PathView trace,
                              dftracer::utils::dstd::PathView index_dir,
                              dftracer::utils::dstd::StringView query,
                              bool skip_pruning, std::size_t buffer_size = 0) {
    auto run = [&]() -> dftracer::utils::coro::CoroTask<std::size_t> {
        dftracer::utils::trace::reader::TraceReader reader(
            {.file_path = dftracer::utils::dstd::Path(trace),
             .index_dir = dftracer::utils::dstd::Path(index_dir)});
        dftracer::utils::trace::reader::ReadConfig cfg;
        cfg.query = query;
        cfg.skip_pruning = skip_pruning;
        if (buffer_size != 0) cfg.buffer_size = buffer_size;
        auto gen = dftu_utils_test::ok_items(reader.read_json(cfg));
        std::size_t n = 0;
        while (true) {
            auto line = co_await gen.next();
            if (!line) break;
            ++n;
        }
        co_return n;
    };
    return dftu_utils_test::ok(run().get());
}

}  // namespace trace_index_helpers

#endif
