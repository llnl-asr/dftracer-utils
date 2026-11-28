// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <cstdlib>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

dstd::String find_gen_fake_trace_binary() {
    return dftu_utils_test::find_binary_by_name(
        "DFTRACER_UTILS_GEN_FAKE_TRACE_PATH", "dftracer_gen_fake_trace");
}

// A minimal run: one epoch, one step, one train file and one val file.
int run_small(dstd::StringView binary, dstd::StringView out_dir,
              dstd::StringView processes,
              dstd::Vector<dstd::String> extra = {}) {
    dstd::Vector<dstd::String> args = {"-o",
                                       dstd::String(out_dir),
                                       "--num-processes",
                                       dstd::String(processes),
                                       "--num-epochs",
                                       "1",
                                       "--steps-per-epoch",
                                       "1",
                                       "--num-train-files",
                                       "1",
                                       "--num-val-files",
                                       "1"};
    args.insert(args.end(), extra.begin(), extra.end());
    return dftu_utils_test::run_tool(dstd::String(binary), args);
}

// A minimal run into `<env dir>/output`, which must end with 0. Returns the
// output folder.
dstd::Path run_small_checked(dstd::StringView binary,
                             const dftu_utils_test::TestEnvironment& env,
                             dstd::StringView processes) {
    dstd::Path out_dir = env.dir() / "output";
    int rc = run_small(binary, out_dir.str(), processes);
    CHECK(rc == 0);
    return out_dir;
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerGenFakeTrace") {
    TEST_CASE("binary exists") {
        auto binary = find_gen_fake_trace_binary();
        if (binary.empty()) {
            MESSAGE(
                "dftracer_gen_fake_trace binary not found, skipping. "
                "Set DFTRACER_UTILS_GEN_FAKE_TRACE_PATH env to specify "
                "location.");
            return;
        }
        CHECK(!binary.empty());
    }

    TEST_CASE("generate single rank") {
        auto binary = find_gen_fake_trace_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_gen_fake_trace");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path out_dir = run_small_checked(binary, env, "1");

        dstd::Path rank0 = out_dir / "rank_0.pfw.gz";
        REQUIRE(dstd::fs::exists(rank0).value());
        CHECK(dstd::fs::file_size(rank0).value() > 0);
    }

    TEST_CASE("generate multiple ranks") {
        auto binary = find_gen_fake_trace_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_gen_fake_trace");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path out_dir = run_small_checked(binary, env, "3");

        for (int rank = 0; rank < 3; ++rank) {
            dstd::Path path = out_dir / (dstd::String("rank_") +
                                         dstd::to_string(rank) + ".pfw.gz");
            CHECK(dstd::fs::exists(path).value());
            CHECK(dstd::fs::file_size(path).value() > 0);
        }
    }

    TEST_CASE("output is valid gzip with JSON content") {
        auto binary = find_gen_fake_trace_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_gen_fake_trace");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path out_dir = run_small_checked(binary, env, "1");

        dstd::Path rank0 = out_dir / "rank_0.pfw.gz";
        REQUIRE(dstd::fs::exists(rank0).value());

        // First line is the opening JSON array bracket.
        auto first = dftu_utils_test::gz_first_line(rank0);
        REQUIRE(!first.empty());
        CHECK(first.front() == '[');
    }

    TEST_CASE("deterministic output with fixed seed") {
        auto binary = find_gen_fake_trace_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_gen_fake_trace");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path out1 = env.dir() / "run1";
        dstd::Path out2 = env.dir() / "run2";

        dstd::Vector<dstd::String> common_args = {"--num-processes",
                                                  "1",
                                                  "--num-epochs",
                                                  "1",
                                                  "--steps-per-epoch",
                                                  "2",
                                                  "--num-train-files",
                                                  "1",
                                                  "--num-val-files",
                                                  "1",
                                                  "--seed",
                                                  "42"};

        auto args1 = common_args;
        args1.insert(args1.begin(), {"-o", dstd::String(out1.str())});
        int rc1 = dftu_utils_test::run_tool(binary, args1);
        CHECK(rc1 == 0);

        auto args2 = common_args;
        args2.insert(args2.begin(), {"-o", dstd::String(out2.str())});
        int rc2 = dftu_utils_test::run_tool(binary, args2);
        CHECK(rc2 == 0);

        dstd::Path f1 = out1 / "rank_0.pfw.gz";
        dstd::Path f2 = out2 / "rank_0.pfw.gz";
        REQUIRE(dstd::fs::exists(f1).value());
        REQUIRE(dstd::fs::exists(f2).value());

        // Same seed + same parameters must produce identical file sizes.
        CHECK(dstd::fs::file_size(f1).value() ==
              dstd::fs::file_size(f2).value());
    }

    TEST_CASE("verify mode succeeds") {
        auto binary = find_gen_fake_trace_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_gen_fake_trace");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path out_dir = env.dir() / "output";
        // Use minimal parameters to keep the test fast.
        int rc = run_small(binary, out_dir.str(), "1", {"--verify"});
        CHECK(rc == 0);
    }

    TEST_CASE("missing required output dir argument fails") {
        auto binary = find_gen_fake_trace_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_gen_fake_trace");

        // Omit -o; binary must exit non-zero.
        int rc = dftu_utils_test::run_tool(
            binary, {"--num-processes", "1", "--num-epochs", "1",
                     "--steps-per-epoch", "1"});
        CHECK(rc != 0);
    }
}
