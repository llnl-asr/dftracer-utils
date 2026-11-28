// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/genesis_dist_fixture.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <mpi_launcher.h>
#include <span_list.h>
#include <testing_utilities.h>
#include <zlib.h>

#include <algorithm>
#include <fstream>
#include <sstream>
#include <string>

using namespace dftracer::utils;

namespace {

dstd::String binary() { return dftu_utils_test::genesis_gen_dist_binary(); }

void write_run(const dstd::Path& root, dstd::StringView input, int calls) {
    const dstd::Path dir = dftu_utils_test::genesis_run_dir(root, input);
    REQUIRE(dstd::fs::is_directory(dir / "compacted").value());
    dstd::String t =
        "[\n" + dftu_utils_test::genesis_call(1, "start", 0, 0, "dftracer") +
        dftu_utils_test::genesis_call(1, "end", calls * 100 + 100, 0,
                                      "dftracer");
    for (int i = 0; i < calls; ++i)
        t += dftu_utils_test::genesis_call(1, "f" + dstd::to_string(i % 7),
                                           i * 100, 50);
    dftu_utils_test::write_genesis_set(dir, t);
}

dstd::Vector<dstd::String> sorted_gz_lines(dstd::CStringView path) {
    auto out = dftu_utils_test::gz_lines(path);
    std::sort(out.begin(), out.end());
    return out;
}

}  // namespace

TEST_CASE("ranks split the run groups and join one output") {
    const dstd::String launcher = dftu_utils_test::find_mpi_launcher();
    if (binary().empty() || launcher.empty()) {
        MESSAGE("skipped: no dftracer_genesis_gen_dist or MPI launcher");
        return;
    }
    dftu_utils_test::set_test_library_path(binary());
    dftu_utils_test::ScopedTestDir d("gen_dist_mpi");
    const dstd::Path root = d.path() / "root";
    for (int i = 0; i < 6; ++i)
        write_run(root, "in" + dstd::to_string(i), 200 * (i + 1));

    REQUIRE(dftu_utils_test::run_mpi(launcher, 1, binary(),
                                     dftu_utils_test::span_of<dstd::String>(
                                         {dstd::String(root.str()), "-o",
                                          d.file("one.pfw.gz")})) == 0);
    REQUIRE(dftu_utils_test::run_mpi(launcher, 3, binary(),
                                     dftu_utils_test::span_of<dstd::String>(
                                         {dstd::String(root.str()), "-o",
                                          d.file("three.pfw.gz")})) == 0);
    const auto one = sorted_gz_lines(d.file("one.pfw.gz"));
    REQUIRE_FALSE(one.empty());
    CHECK(sorted_gz_lines(d.file("three.pfw.gz")) == one);
    for (int r = 0; r < 3; ++r)
        CHECK_FALSE(dstd::fs::exists(
                        d.file("three.pfw.gz." + dstd::to_string(r) + ".part"))
                        .value());
}

TEST_CASE("--shard is refused with more than one rank") {
    const dstd::String launcher = dftu_utils_test::find_mpi_launcher();
    if (binary().empty() || launcher.empty()) {
        MESSAGE("skipped: no dftracer_genesis_gen_dist or MPI launcher");
        return;
    }
    dftu_utils_test::set_test_library_path(binary());
    dftu_utils_test::ScopedTestDir d("gen_dist_mpi_shard");
    write_run(d.path() / "root", "in", 100);
    CHECK(dftu_utils_test::run_mpi(
              launcher, 2, binary(),
              dftu_utils_test::span_of<dstd::String>(
                  {dstd::String((d.path() / "root").str()), "-o",
                   d.file("o.pfw.gz"), "--shard", "0/2"})) != 0);
}
