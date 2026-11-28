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
#include <span_list.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <cstdlib>
#include <fstream>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

// Inputs live in their own folder: split reads every subfolder of -d, so an
// output folder inside it would be read back as input by the next run.
dstd::Path input_dir(dftu_utils_test::TestEnvironment& env) {
    const dstd::Path dir = env.dir() / "in";
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    return dir;
}

dstd::Path create_input_trace(dftu_utils_test::TestEnvironment& env,
                              int event_count, int id) {
    return dftu_utils_test::create_pfw_gz(env, event_count, id,
                                          input_dir(env).str());
}

dstd::String find_split_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_SPLIT_PATH",
                                                "dftracer_split");
}

// Calls `fn` with the path of each .pfw.gz file in `dir`, until it returns
// false. Returns whether it never did.
template <class F>
bool for_each_pfw_gz(dstd::StringView dir, F fn) {
    for (const auto& entry : dftu_utils_test::list_dir(dir)) {
        if (!(entry.kind == dstd::fs::FileKind::File)) continue;
        const dstd::String p(entry.path.str());
        if (!p.ends_with(".pfw.gz")) continue;
        if (!fn(p)) return false;
    }
    return true;
}

// Count non-empty lines across all .pfw.gz files in a directory by
// decompressing each with zlib.
int count_gz_lines_in_dir(dstd::StringView dir) {
    int total = 0;
    for_each_pfw_gz(dir, [&](dstd::CStringView p) {
        gzFile gz = gzopen(p.c_str(), "rb");
        if (!gz) return true;

        char buf[4096];
        while (gzgets(gz, buf, sizeof(buf)) != nullptr) {
            dstd::String line(buf);
            // strip trailing newline
            while (!line.empty() &&
                   (line.back() == '\n' || line.back() == '\r')) {
                line.pop_back();
            }
            if (!line.empty()) ++total;
        }
        gzclose(gz);
        return true;
    });
    return total;
}

// Count .pfw.gz files in a directory.
int count_gz_files(dstd::StringView dir) {
    int n = 0;
    for_each_pfw_gz(dir, [&](dstd::CStringView) {
        ++n;
        return true;
    });
    return n;
}

// Count gzip members across all .pfw.gz output files (each member starts with
// the RFC 1952 magic 1F 8B 08).
int count_gzip_members(dstd::StringView dir) {
    int members = 0;
    for_each_pfw_gz(dir, [&](dstd::CStringView p) {
        const dstd::String buf =
            dftu_utils_test::read_text(dstd::PathView(p.c_str()));
        for (std::size_t i = 0; i + 2 < buf.size(); ++i)
            if (static_cast<unsigned char>(buf[i]) == 0x1f &&
                static_cast<unsigned char>(buf[i + 1]) == 0x8b &&
                static_cast<unsigned char>(buf[i + 2]) == 0x08)
                ++members;
        return true;
    });
    return members;
}

// True when the first line of every .pfw.gz file in the directory is an event.
bool all_files_start_with_event(dstd::StringView dir) {
    return for_each_pfw_gz(dir, [](dstd::CStringView p) {
        gzFile gz = gzopen(p.c_str(), "rb");
        if (!gz) return false;
        char buf[16] = {0};
        const bool got = gzgets(gz, buf, sizeof(buf)) != nullptr;
        gzclose(gz);
        return got && buf[0] == '{';
    });
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerSplit") {
    TEST_CASE("binary exists") {
        auto binary = find_split_binary();
        if (binary.empty()) {
            MESSAGE(
                "dftracer_split binary not found, skipping. "
                "Set DFTRACER_UTILS_SPLIT_PATH env to specify location.");
            return;
        }
        CHECK(!binary.empty());
    }

    TEST_CASE("basic split produces output files") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        auto f = create_input_trace(env, 100, 0);
        REQUIRE(!f.empty());

        dstd::Path out_dir = env.dir() / "split_out";
        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dftu_utils_test::cli_arg(out_dir), "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(out_dir).value());
        CHECK(count_gz_files(out_dir.str()) > 0);
        CHECK(all_files_start_with_event(out_dir.str()));
    }

    TEST_CASE("checkpoint-size controls multi-member output") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        // Large enough to exceed a 1 MB uncompressed member.
        auto f = create_input_trace(env, 40000, 0);
        REQUIRE(!f.empty());

        // Small checkpoint (member) size over several MB of events -> many
        // members. checkpoint-size is the gzip member size.
        dstd::Path mm = env.dir() / "split_mm";
        int rc = dftu_utils_test::run_tool(
            binary,
            {dstd::String(input_dir(env).str()), "-o", dstd::String(mm.str()),
             "--checkpoint-size", "1048576", "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(mm).value());
        CHECK(count_gzip_members(mm.str()) >= 2);

        // A checkpoint larger than the data -> one member per output file.
        dstd::Path sm = env.dir() / "split_sm";
        rc = dftu_utils_test::run_tool(
            binary,
            {dstd::String(input_dir(env).str()), "-o", dstd::String(sm.str()),
             "--checkpoint-size", "1073741824", "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(sm).value());
        CHECK(count_gzip_members(sm.str()) == count_gz_files(sm.str()));
    }

    TEST_CASE("a small chunk size rolls the output over to more files") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        REQUIRE(!create_input_trace(env, 40000, 0).empty());

        dstd::Path one = env.dir() / "split_one";
        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dstd::String(one.str()), "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(one).value());

        // 64 KB of gzip is a few MB of events; a chunk ends at a member end
        // past that, so 256 KB members give several chunk files.
        dstd::Path many = env.dir() / "split_many";
        rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dstd::String(many.str()), "--chunk-size", "64KB",
                     "--checkpoint-size", "262144", "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(many).value());

        CHECK(count_gz_files(many.str()) > count_gz_files(one.str()));
        CHECK(count_gz_lines_in_dir(many.str()) ==
              count_gz_lines_in_dir(one.str()));
    }

    TEST_CASE("a chunk size without a unit is refused") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        REQUIRE(!create_input_trace(env, 1000, 0).empty());

        dftu_utils_test::set_test_library_path(binary);
        const dstd::Path out = env.dir() / "split_bare";
        int rc = -1;
        const dstd::String text = dftu_utils_test::run_process_capture(
            binary,
            dftu_utils_test::span_of<dstd::String>(
                {dstd::String(input_dir(env).str()), "-o",
                 dstd::String(out.str()), "--chunk-size", "4",
                 "--disable-watchdog"}),
            true, &rc);
        INFO(text);
        CHECK(rc != 0);
        CHECK(text.find("--chunk-size") != dstd::String::npos);
        CHECK(text.find("a unit is required") != dstd::String::npos);
        CHECK(!dstd::fs::exists(out).value());
    }

    TEST_CASE("a tiny memory budget gives the same output") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        for (int id = 0; id < 4; ++id) {
            REQUIRE(!create_input_trace(env, 5000, id).empty());
        }

        dstd::Path open_dir = env.dir() / "split_open";
        int rc = dftu_utils_test::run_tool(
            binary,
            {dstd::String(input_dir(env).str()), "-o",
             dstd::String(open_dir.str()), "--verify", "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(open_dir).value());

        dstd::Path tight_dir = env.dir() / "split_tight";
        rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dstd::String(tight_dir.str()), "--memory-budget", "1MB",
                     "--verify", "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(tight_dir).value());

        CHECK(count_gz_files(tight_dir.str()) ==
              count_gz_files(open_dir.str()));
        CHECK(count_gz_lines_in_dir(tight_dir.str()) ==
              count_gz_lines_in_dir(open_dir.str()));
    }

    TEST_CASE("split with verify flag") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        REQUIRE(!create_input_trace(env, 50, 0).empty());
        REQUIRE(!create_input_trace(env, 50, 1).empty());

        dstd::Path out_dir = env.dir() / "split_verify";
        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dftu_utils_test::cli_arg(out_dir), "--verify",
                     "--disable-watchdog"});
        CHECK(rc == 0);
    }

    TEST_CASE("split preserves event lines") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        const int event_count = 80;
        auto f = create_input_trace(env, event_count, 0);
        REQUIRE(!f.empty());

        dstd::Path out_dir = env.dir() / "split_lines";
        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dftu_utils_test::cli_arg(out_dir), "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(out_dir).value());

        int total_lines = count_gz_lines_in_dir(out_dir.str());
        // Split output contains all events plus possible metadata lines.
        // Must have at least as many lines as events.
        CHECK(total_lines >= event_count);
    }

    TEST_CASE("split multiple input files") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        REQUIRE(!create_input_trace(env, 30, 0).empty());
        REQUIRE(!create_input_trace(env, 30, 1).empty());

        dstd::Path out_dir = env.dir() / "split_multi";
        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dftu_utils_test::cli_arg(out_dir), "--disable-watchdog"});
        CHECK(rc == 0);
        REQUIRE(dstd::fs::exists(out_dir).value());
        CHECK(count_gz_files(out_dir.str()) > 0);
    }

    TEST_CASE("a rerun does not read its own output back") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());
        REQUIRE(!create_input_trace(env, 2000, 0).empty());

        const dstd::Path out = dstd::PathView(input_dir(env)) / "chunks";
        REQUIRE(dftu_utils_test::run_tool(
                    binary, {dstd::String(input_dir(env).str()), "-o",
                             dstd::String(out.str()), "--disable-watchdog"}) ==
                0);
        const auto first = count_gz_lines_in_dir(out.str());
        REQUIRE(first > 0);
        dstd::fs::remove_all(out).discard();
        REQUIRE(dftu_utils_test::run_tool(
                    binary, {dstd::String(input_dir(env).str()), "-o",
                             dstd::String(out.str()), "--disable-watchdog"}) ==
                0);
        REQUIRE(dstd::fs::create_directories(out / "stale").has_value());
        REQUIRE(dftu_utils_test::run_tool(
                    binary, {dstd::String(input_dir(env).str()), "-o",
                             dstd::String(out.str()), "--disable-watchdog"}) ==
                0);
        CHECK(count_gz_lines_in_dir(out.str()) == first);
    }

    TEST_CASE("empty directory returns non-zero") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path out_dir = env.dir() / "split_empty";
        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dftu_utils_test::cli_arg(out_dir), "--disable-watchdog"});
        CHECK(rc != 0);
    }

    TEST_CASE("a plain trace is not split and returns non-zero") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        {
            dftu_utils_test::FileOut plain(dstd::PathView(input_dir(env)) /
                                           "plain.pfw");
            plain << "{\"name\":\"read\",\"cat\":\"POSIX\",\"ph\":1}\n";
        }

        dstd::Path out_dir = env.dir() / "split_plain";
        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(input_dir(env).str()), "-o",
                     dftu_utils_test::cli_arg(out_dir), "--disable-watchdog"});
        CHECK(rc != 0);
        CHECK(count_gz_files(out_dir.str()) == 0);
    }

    TEST_CASE("a plain trace is not listed and the run reports no files") {
        auto binary = find_split_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_split");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        {
            dftu_utils_test::FileOut plain(dstd::PathView(input_dir(env)) /
                                           "plain.pfw");
            plain << "{\"name\":\"read\",\"cat\":\"POSIX\",\"ph\":1}\n";
        }

        dftu_utils_test::set_test_library_path(binary);
        int rc = 0;
        const dstd::String out = dftu_utils_test::run_process_capture(
            binary,
            dftu_utils_test::span_of<dstd::String>(
                {dstd::String(input_dir(env).str()), "-o",
                 dstd::String((env.dir() / "split_plain").str()),
                 "--disable-watchdog"}),
            true, &rc);
        CHECK(rc != 0);
        CHECK(out.find("No trace files found") != dstd::String::npos);
        CHECK(out.find("0 chunk files") == dstd::String::npos);
    }
}
