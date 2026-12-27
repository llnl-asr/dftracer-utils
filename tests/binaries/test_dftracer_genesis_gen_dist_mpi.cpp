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

    REQUIRE(dftu_utils_test::run_mpi(
                launcher, 1, binary(),
                dftu_utils_test::span_of<dstd::String>(
                    {dftu_utils_test::cli_arg(root), "-o",
                     dftu_utils_test::cli_arg(d.file("one.pfw.gz"))})) == 0);
    REQUIRE(dftu_utils_test::run_mpi(
                launcher, 3, binary(),
                dftu_utils_test::span_of<dstd::String>(
                    {dftu_utils_test::cli_arg(root), "-o",
                     dftu_utils_test::cli_arg(d.file("three.pfw.gz"))})) == 0);
    const auto one = sorted_gz_lines(d.file("one.pfw.gz"));
    REQUIRE_FALSE(one.empty());
    CHECK(sorted_gz_lines(d.file("three.pfw.gz")) == one);
    for (int r = 0; r < 3; ++r)
        CHECK_FALSE(
            dstd::fs::exists(d.file(dstd::fmt<"three.pfw.gz.{}.part">(r)))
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
                  {dftu_utils_test::cli_arg(d.path() / "root"), "-o",
                   dftu_utils_test::cli_arg(d.file("o.pfw.gz")), "--shard",
                   "0/2"})) != 0);
}

// Each rank walks the folder "in" of its own folder.
TEST_CASE("ranks compare the runs they find") {
    const dstd::String launcher = dftu_utils_test::find_mpi_launcher();
    if (binary().empty() || launcher.empty()) {
        MESSAGE("skipped: no dftracer_genesis_gen_dist or MPI launcher");
        return;
    }
    dftu_utils_test::set_test_library_path(binary());
    ::setenv("OMPI_ALLOW_RUN_AS_ROOT", "1", 1);
    ::setenv("OMPI_ALLOW_RUN_AS_ROOT_CONFIRM", "1", 1);
    dftu_utils_test::ScopedTestDir d("gen_dist_mpi_compare");
    const dstd::Path out(d.file("o.pfw.gz"));
    for (const char* rank : {"0", "1"})
        write_run(d.path() / rank / "in", "b", 100);
    bool is_same = true;
    SUBCASE("the same runs in two folders") {}
    SUBCASE("rank 1 finds one more") {
        is_same = false;
        write_run(d.path() / "1" / "in", "a", 100);
    }
    const dstd::Vector<dstd::String> launch = {
        "-n",
        "2",
        "sh",
        "-c",
        "cd \"$1/${OMPI_COMM_WORLD_RANK:-${PMI_RANK:-none}}\" || exit 9; "
        "shift; \"$@\"; echo \"exit $?\"",
        "sh",
        dftu_utils_test::cli_arg(d.path()),
        binary(),
        "in",
        "-o",
        dftu_utils_test::cli_arg(out)};
    int code = 0;
    const auto done =
        dftu_utils_test::run_process_capture(launcher, launch, true, &code);
    CAPTURE(done);
    const auto count_of = [&](dstd::StringView text) {
        std::size_t count = 0;
        for (std::size_t at = done.find(text); at != dstd::String::npos;
             at = done.find(text, at + text.size()))
            ++count;
        return count;
    };
    CHECK(count_of(is_same ? "exit 0" : "exit 1") == 2);
    CHECK(dstd::fs::exists(out).value() == is_same);
    for (int r = 0; r < 2; ++r)
        CHECK_FALSE(
            dstd::fs::exists(d.file(dstd::fmt<"o.pfw.gz.{}.part">(r))).value());
    if (is_same) {
        CHECK_FALSE(sorted_gz_lines(out.c_str()).empty());
        return;
    }
    // Rank 0 has no other list to name, and rank 1 names the run it adds.
    CHECK(count_of("MPI ranks found different runs") == 2);
    CHECK(count_of("MPI ranks found different runs: rank 1 has "
                   "app/sys/a/nodes_1/ppn_1 of ") == 1);
    CHECK(count_of(" where rank 0 has app/sys/b/nodes_1/ppn_1 of ") == 1);
}
