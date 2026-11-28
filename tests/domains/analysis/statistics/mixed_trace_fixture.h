// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DOMAINS_ANALYSIS_STATISTICS_MIXED_TRACE_FIXTURE_H
#define DFTRACER_UTILS_TESTS_DOMAINS_ANALYSIS_STATISTICS_MIXED_TRACE_FIXTURE_H

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

namespace dftu_utils_test {

/// The 50-event mixed trace of a case (30 POSIX "read", 20 STDIO "fwrite"),
/// gzipped in a fresh environment, with the path of its index.
struct MixedTraceFixture {
    TestEnvironment env{200};
    dftracer::utils::dstd::String gz;
    dftracer::utils::dstd::String idx;

    MixedTraceFixture() {
        REQUIRE(env.is_valid());
        gz = test_view_common::create_mixed_trace(env, 30, 20);
        idx = dftracer::utils::dstd::String(
            dftracer::utils::trace::internal::determine_index_path(gz, ""));
    }
};

/// Streams events through `write` into `<env dir>/<name>`, gzips the file and
/// returns the path of the `.gz`.
template <class Write>
dftracer::utils::dstd::String gzip_events(
    TestEnvironment& env, dftracer::utils::dstd::StringView name, Write write) {
    const dftracer::utils::dstd::String pfw =
        env.dir() + "/" + dftracer::utils::dstd::String(name);
    {
        FileOut ofs(pfw);
        write(ofs);
    }
    const dftracer::utils::dstd::String gz = pfw + ".gz";
    compress_file_to_gzip(pfw, gz);
    dftracer::utils::dstd::fs::remove(pfw).discard();
    return gz;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_DOMAINS_ANALYSIS_STATISTICS_MIXED_TRACE_FIXTURE_H
