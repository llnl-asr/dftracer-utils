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

// A plain, uncompressed trace in the case's input folder. Split lists only
// .pfw.gz files, so this one must be passed over.
void write_plain_trace(dftu_utils_test::TestEnvironment& env) {
    const dstd::Path dir = input_dir(env);
    dftu_utils_test::FileOut plain(dir.view() / "plain.pfw");
    plain << "{\"name\":\"read\",\"cat\":\"POSIX\",\"ph\":1}\n";
}

// The split tool, its environment, and the input folder it reads: `inputs`
// traces of `events` events each, written only when `events` is positive.
// `is_ready()` is false, after one MESSAGE, when the tool is not built.
struct SplitCase {
    dstd::String binary;
    dftu_utils_test::TestEnvironment env{100};

    explicit SplitCase(int events = 0, int inputs = 1) {
        binary = find_split_binary();
        if (binary.empty()) {
            MESSAGE("dftracer_split binary not found, skipping.");
            return;
        }
        REQUIRE(env.is_valid());
        if (events > 0)
            for (int id = 0; id < inputs; ++id)
                REQUIRE(!create_input_trace(env, events, id).empty());
        ready_ = true;
    }

    bool is_ready() const { return ready_; }
    // The input folder, ready and empty of output.
    dstd::Path in() { return input_dir(env); }
    // Runs the tool over `in()` into `out`, `extra` after the output folder.
    // Returns its exit code.
    int run(const dstd::Path& out, dstd::Vector<dstd::String> extra = {}) {
        return dftu_utils_test::run_tool(binary, args(out, extra));
    }
    // The same run, keeping what the tool wrote; `rc` takes the exit code.
    // Returns its output.
    dstd::String run_capture(const dstd::Path& out,
                             dstd::Vector<dstd::String> extra, int* rc) {
        return dftu_utils_test::run_tool_capture(binary, args(out, extra), rc);
    }

    // Runs the tool into `<env>/<name>`, `extra` after the output folder: the
    // folder exists afterwards. Returns the folder.
    dstd::Path split_into(dstd::StringView name,
                          dstd::Vector<dstd::String> extra = {}) {
        const dstd::Path out = env.dir() / name;
        CHECK(run(out, extra) == 0);
        REQUIRE(dstd::fs::exists(out).value());
        return out;
    }

    // The same run as split_into, keeping what the tool wrote: `rc` takes the
    // exit code and no output folder is expected.
    dstd::String split_capture(dstd::StringView name,
                               dstd::Vector<dstd::String> extra, int* rc) {
        return run_capture(env.dir() / name, extra, rc);
    }

   private:
    // The tool's arguments: the input folder, the output folder `out`, then
    // `extra`, claiming no watchdog.
    dstd::Vector<dstd::String> args(const dstd::Path& out,
                                    dstd::Vector<dstd::String>& extra) {
        dstd::Vector<dstd::String> a = {dstd::String(in().str()), "-o",
                                        dftu_utils_test::cli_arg(out)};
        a.insert(a.end(), extra.begin(), extra.end());
        a.emplace_back("--disable-watchdog");
        return a;
    }

    bool ready_ = false;
};

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerSplit") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(
            find_split_binary(), "dftracer_split", "DFTRACER_UTILS_SPLIT_PATH");
    }

    TEST_CASE("basic split produces output files") {
        SplitCase c(100);
        if (!c.is_ready()) return;

        const dstd::Path out_dir = c.split_into("split_out");
        CHECK(count_gz_files(out_dir.str()) > 0);
        CHECK(all_files_start_with_event(out_dir.str()));
    }

    TEST_CASE("checkpoint-size controls multi-member output") {
        // Large enough to exceed a 1 MB uncompressed member.
        SplitCase c(40000);
        if (!c.is_ready()) return;

        // Small checkpoint (member) size over several MB of events -> many
        // members. checkpoint-size is the gzip member size.
        const dstd::Path mm =
            c.split_into("split_mm", {"--checkpoint-size", "1048576"});
        CHECK(count_gzip_members(mm.str()) >= 2);

        // A checkpoint larger than the data -> one member per output file.
        const dstd::Path sm =
            c.split_into("split_sm", {"--checkpoint-size", "1073741824"});
        CHECK(count_gzip_members(sm.str()) == count_gz_files(sm.str()));
    }

    TEST_CASE("a small chunk size rolls the output over to more files") {
        SplitCase c(40000);
        if (!c.is_ready()) return;

        const dstd::Path one = c.split_into("split_one");

        // 64 KB of gzip is a few MB of events; a chunk ends at a member end
        // past that, so 256 KB members give several chunk files.
        const dstd::Path many = c.split_into(
            "split_many",
            {"--chunk-size", "64KB", "--checkpoint-size", "262144"});

        CHECK(count_gz_files(many.str()) > count_gz_files(one.str()));
        CHECK(count_gz_lines_in_dir(many.str()) ==
              count_gz_lines_in_dir(one.str()));
    }

    TEST_CASE("a chunk size without a unit is refused") {
        SplitCase c(1000);
        if (!c.is_ready()) return;

        int rc = -1;
        const dstd::String text =
            c.split_capture("split_bare", {"--chunk-size", "4"}, &rc);
        INFO(text);
        CHECK(rc != 0);
        CHECK(text.find("--chunk-size") != dstd::String::npos);
        CHECK(text.find("a unit is required") != dstd::String::npos);
        CHECK(!dstd::fs::exists(c.env.dir() / "split_bare").value());
    }

    TEST_CASE("a tiny memory budget gives the same output") {
        SplitCase c(5000, 4);
        if (!c.is_ready()) return;

        const dstd::Path open_dir = c.split_into("split_open", {"--verify"});
        const dstd::Path tight_dir =
            c.split_into("split_tight", {"--memory-budget", "1MB", "--verify"});

        CHECK(count_gz_files(tight_dir.str()) ==
              count_gz_files(open_dir.str()));
        CHECK(count_gz_lines_in_dir(tight_dir.str()) ==
              count_gz_lines_in_dir(open_dir.str()));
    }

    TEST_CASE("split with verify flag") {
        SplitCase c(50, 2);
        if (!c.is_ready()) return;

        const dstd::Path out_dir = c.split_into("split_verify", {"--verify"});
        CHECK(count_gz_files(out_dir.str()) > 0);
    }

    TEST_CASE("split preserves event lines") {
        const int event_count = 80;
        SplitCase c(event_count);
        if (!c.is_ready()) return;

        const dstd::Path out_dir = c.split_into("split_lines");

        const int total_lines = count_gz_lines_in_dir(out_dir.str());
        // Split output contains all events plus possible metadata lines.
        // Must have at least as many lines as events.
        CHECK(total_lines >= event_count);
    }

    TEST_CASE("split multiple input files") {
        SplitCase c(30, 2);
        if (!c.is_ready()) return;

        const dstd::Path out_dir = c.split_into("split_multi");
        // Small inputs share one chunk.
        CHECK(count_gz_files(out_dir.str()) == 1);
    }

    TEST_CASE("a rerun does not read its own output back") {
        SplitCase c(2000);
        if (!c.is_ready()) return;

        // The output folder sits inside the input folder: a second run must not
        // take what the first one wrote for input.
        const dstd::Path out = c.in() / "chunks";
        auto split = [&] { return c.run(out); };

        REQUIRE(split() == 0);
        const auto first = count_gz_lines_in_dir(out.str());
        REQUIRE(first > 0);

        dstd::fs::remove_all(out).discard();
        REQUIRE(split() == 0);

        REQUIRE(dstd::fs::create_directories(out / "stale").has_value());
        REQUIRE(split() == 0);
        CHECK(count_gz_lines_in_dir(out.str()) == first);
    }

    TEST_CASE("a rerun through a linked input folder skips its output") {
        SplitCase c(200);
        if (!c.is_ready()) return;
        const auto link = c.env.dir() / "link";
        REQUIRE(::symlink(c.in().c_str(), link.c_str()) == 0);
        const auto out = link / "chunks";
        const auto split = [&] {
            return dftu_utils_test::run_tool(
                c.binary,
                {dftu_utils_test::cli_arg(link), "-o",
                 dftu_utils_test::cli_arg(out), "--disable-watchdog"});
        };
        REQUIRE(split() == 0);
        const auto first = count_gz_lines_in_dir(out.str());
        REQUIRE(first > 0);
        REQUIRE(split() == 0);
        CHECK(count_gz_lines_in_dir(out.str()) == first);
    }

    TEST_CASE("empty directory returns non-zero") {
        SplitCase c;
        if (!c.is_ready()) return;

        CHECK(c.run(c.env.dir() / "split_empty") != 0);
    }

    TEST_CASE("a plain trace is not split and returns non-zero") {
        SplitCase c;
        if (!c.is_ready()) return;

        write_plain_trace(c.env);

        const dstd::Path out = c.env.dir() / "split_plain";
        CHECK(c.run(out) != 0);
        CHECK(count_gz_files(out.str()) == 0);
    }

    TEST_CASE("a plain trace is not listed and the run reports no files") {
        SplitCase c;
        if (!c.is_ready()) return;

        write_plain_trace(c.env);

        int rc = 0;
        const dstd::String text = c.split_capture("split_plain", {}, &rc);
        INFO(text);
        CHECK(rc != 0);
        CHECK(text.find("No trace files found") != dstd::String::npos);
        CHECK(text.find("0 chunk files") == dstd::String::npos);
    }
}
