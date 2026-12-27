// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_VIEWS_INDEXED_FILES_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_VIEWS_INDEXED_FILES_HELPERS_H

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstddef>

namespace indexed_files_helpers {

// Writes `<env>/f<i>/t.pfw` through `write`, compresses it into gzip members of
// `member_bytes` (one member when zero) and removes the plain file.
template <class Write>
dftracer::utils::dstd::Path write_gz_file(dftu_utils_test::TestEnvironment& env,
                                          int i, std::size_t member_bytes,
                                          Write&& write) {
    const dftracer::utils::dstd::Path dir =
        env.dir() / (dftracer::utils::dstd::String("f") +
                     dftracer::utils::dstd::to_string(i));
    REQUIRE(dftracer::utils::dstd::fs::create_directories(dir).has_value());
    const dftracer::utils::dstd::Path plain = dir / "t.pfw";
    {
        dftu_utils_test::FileOut o(plain);
        write(o);
    }
    const dftracer::utils::dstd::Path out =
        dftu_utils_test::with_suffix(plain, ".gz");
    if (member_bytes == 0)
        REQUIRE(dftu_utils_test::compress_file_to_gzip(plain, out));
    else
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(
            plain, out, member_bytes));
    dftracer::utils::dstd::fs::remove(plain).discard();
    return out;
}

// Builds one index over `gz` with `options` and returns its path.
inline dftracer::utils::dstd::Path index_files(
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::Path> gz,
    const dftracer::utils::trace::index::IndexerOptions& options) {
    dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                dftu_utils_test::dstd_paths(gz), options))
            .build());
    return dftracer::utils::trace::internal::determine_index_path(
        gz.front(), options.index_dir);
}

// Registers every part in the folder of the saved view `dir`.
inline dftracer::utils::dstd::Result<void> register_parts(
    const dftracer::utils::trace::views::View& view,
    dftracer::utils::dstd::PathView dir) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> parts;
    for (const auto& entry : dftu_utils_test::list_dir(
             dftracer::utils::trace::index::view_parts_dir(dir)))
        parts.push_back(entry.path);
    return view.register_materialized(dir, parts);
}

struct IndexedFiles {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> gz;
    dftracer::utils::dstd::Path index_path;

    dftracer::utils::dstd::Vector<dftracer::utils::trace::views::ViewFile>
    files() const {
        dftracer::utils::dstd::Vector<dftracer::utils::trace::views::ViewFile>
            out;
        for (const auto& g : gz) out.push_back({g, index_path});
        return out;
    }

    dftracer::utils::trace::views::View view() const {
        return dftracer::utils::trace::views::View::from_files(files());
    }

    void delete_traces() const {
        for (const auto& g : gz)
            dftracer::utils::dstd::fs::remove(g).has_value();
    }
};

}  // namespace indexed_files_helpers

#endif
