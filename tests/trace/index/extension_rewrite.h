// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_INDEX_EXTENSION_REWRITE_H
#define DFTRACER_UTILS_TESTS_TRACE_INDEX_EXTENSION_REWRITE_H
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/trace/index/store/file.h>
#include <dftracer/utils/trace/index/tables.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>

namespace extension_rewrite_helpers {

// Rewrites `trace`'s `kind` extension in the index at `index_path`: `plant`
// copies what the file holds into the rewrite, which is then finished and
// committed. A trace whose index does not carry that extension fails here.
template <class Plant>
void rewrite_extension(
    dftracer::utils::dstd::PathView trace,
    dftracer::utils::dstd::PathView index_path,
    dftracer::utils::trace::index::store::IndexExtension kind, Plant plant) {
    const auto opened = dftu_utils_test::open_test_index(index_path);
    const auto snapshot = dftu_utils_test::index_take(opened.snapshot());
    const auto file = dftu_utils_test::require_indexed_file(snapshot, trace);
    const auto state =
        dftracer::utils::trace::index::extension_state(snapshot, file, kind);
    REQUIRE(state.has_value());
    auto build = dftu_utils_test::rebuild_test_file(opened, trace);
    plant(build, snapshot, file);
    build.finish(kind, state->params_hash);
    dftu_utils_test::commit_test_build(build);
}

}  // namespace extension_rewrite_helpers

#endif  // DFTRACER_UTILS_TESTS_TRACE_INDEX_EXTENSION_REWRITE_H
