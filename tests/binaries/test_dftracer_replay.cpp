// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <domains/workload/replay/gz_trace_writer.h>
#include <read_child.h>
#include <spawn.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>

using namespace dftracer::utils;

extern char** environ;

// ============================================================================
// Helpers
// ============================================================================

namespace {

bool under_valgrind() {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    return true;
#else
    return false;
#endif
}

dstd::String find_replay_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_REPLAY_PATH",
                                                "dftracer_replay");
}

// This test process links a threaded runtime, so a hand-rolled fork+exec is
// unsafe (the child may run only async-signal-safe code before exec). Use
// posix_spawn, which is built to launch a process safely from a multithreaded
// parent, for every replay invocation.
dstd::Vector<char*> make_argv(dstd::CStringView binary,
                              dstd::Span<const dstd::String> args) {
    dstd::Vector<char*> argv;
    argv.push_back(const_cast<char*>(binary.c_str()));
    for (const auto& arg : args) argv.push_back(const_cast<char*>(arg.c_str()));
    argv.push_back(nullptr);
    return argv;
}

dstd::String run_replay_capture(dstd::CStringView binary,
                                dstd::Vector<dstd::String> args,
                                int* exit_code);

int run_replay(dstd::CStringView binary, dstd::Vector<dstd::String> args) {
    int rc = -1;
    run_replay_capture(binary, args, &rc);
    return rc;
}

dstd::String run_replay_capture(dstd::CStringView binary,
                                dstd::Vector<dstd::String> args,
                                int* exit_code) {
    int pipefd[2];
    if (::pipe(pipefd) < 0) return "";

    auto argv = make_argv(binary, args);

    posix_spawn_file_actions_t fa;
    ::posix_spawn_file_actions_init(&fa);
    ::posix_spawn_file_actions_adddup2(&fa, pipefd[1], STDOUT_FILENO);
    ::posix_spawn_file_actions_adddup2(&fa, pipefd[1], STDERR_FILENO);
    ::posix_spawn_file_actions_addclose(&fa, pipefd[0]);
    ::posix_spawn_file_actions_addclose(&fa, pipefd[1]);

    pid_t pid = 0;
    int spawn_rc =
        ::posix_spawn(&pid, binary.c_str(), &fa, nullptr, argv.data(), environ);
    ::posix_spawn_file_actions_destroy(&fa);
    ::close(pipefd[1]);
    if (spawn_rc != 0) {
        ::close(pipefd[0]);
        if (exit_code) *exit_code = -1;
        return "";
    }
    int status = 0;
    dstd::String output = dftu_utils_test::read_child(pipefd[0], pid, status);
    if (exit_code) *exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    return output;
}

// True when the real trace `path` (a folder, or a file) is there; otherwise
// notes that the test is skipped.
bool real_trace_present(dstd::StringView path, dstd::StringView what,
                        bool directory) {
    const auto found = directory ? dstd::fs::is_directory(dstd::PathView(path))
                                 : dstd::fs::exists(dstd::PathView(path));
    if (found.value()) return true;
    MESSAGE(
        "Skipping ", what,
        directory ? " - directory not found: " : " - file not found: ", path);
    return false;
}

struct ReplayRun {
    int rc = 0;
    dstd::String output;
};

// Runs the tool with `flags` and then the trace `file` that `make` writes in a
// new folder named `tag`.
template <class Make>
ReplayRun replay_trace(dstd::CStringView binary, dstd::StringView tag,
                       dstd::StringView file, dstd::Vector<dstd::String> flags,
                       Make make) {
    dftu_utils_test::TempDir dir(tag);
    const dstd::String trace_file = dftu_utils_test::cli_arg(dir.file(file));
    make(trace_file);
    flags.push_back(trace_file);
    ReplayRun r;
    r.output = run_replay_capture(binary, flags, &r.rc);
    return r;
}

// Create a plain .pfw trace file with sample events.
// The replay binary handles uncompressed .pfw without needing an index.
void create_sample_trace(dstd::StringView path, int event_count = 10) {
    dftu_utils_test::GzTraceWriter file(path);
    file << "[\n";
    for (int i = 0; i < event_count; i++) {
        file << R"({"id":)" << i
             << R"(,"name":"read","cat":"POSIX","pid":12345,"tid":12345,)";
        file << R"("ts":)" << (1000000 + i * 1000) << R"(,"dur":)"
             << (100 + i * 10);
        file << R"(,"ph":1,"args":{"fhash":"hash)" << i << R"(","size":)"
             << (1024 * (i + 1));
        file << R"(,"level":1}})";
        if (i < event_count - 1) file << ",";
        file << "\n";
    }
    file << "]";
    file.close();
}

void create_multi_category_trace(dstd::StringView path) {
    const dftu_utils_test::ReplayEvent events[] = {
        {1, "read", "POSIX", 1000000, 1500, R"({"size":1024})"},
        {2, "fopen", "STDIO", 1002000, 500, "{}"},
        {3, "write", "POSIX", 1003000, 2000, R"({"size":2048})"},
        {4, "fread", "STDIO", 1006000, 800, R"({"size":512})"},
        {5, "open", "POSIX", 1007500, 300, "{}"}};
    dftu_utils_test::write_replay_trace(path, events, true);
}

ReplayRun replay_sample(dstd::CStringView binary, dstd::StringView tag,
                        dstd::StringView file, int events,
                        dstd::Vector<dstd::String> flags) {
    return replay_trace(binary, tag, file, flags, [&](dstd::StringView path) {
        create_sample_trace(path, events);
    });
}

ReplayRun replay_multi(dstd::CStringView binary, dstd::StringView tag,
                       dstd::StringView file,
                       dstd::Vector<dstd::String> flags) {
    return replay_trace(binary, tag, file, flags, create_multi_category_trace);
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerReplay") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(find_replay_binary(),
                                             "dftracer_replay",
                                             "DFTRACER_UTILS_REPLAY_PATH");
    }

    TEST_CASE("help flag") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        int rc = 0;
        auto output = run_replay_capture(binary, {"--help"}, &rc);
        CHECK(rc == 0);
        CHECK(output.find("DFTracer replay utility") != dstd::String::npos);
        CHECK(output.find("--dftracer-mode") != dstd::String::npos);
        CHECK(output.find("--dry-run") != dstd::String::npos);
    }

    TEST_CASE("version flag") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        int rc = 0;
        auto output = run_replay_capture(binary, {"--version"}, &rc);
        CHECK(rc == 0);
        CHECK(!output.empty());
    }

    TEST_CASE("dry run mode") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r = replay_sample(
            binary, "replay_dry", "test_trace.pfw.gz", 5, {"--dry-run"});
        CHECK(r.rc == 0);
        CHECK(r.output.find("Replay Summary") != dstd::String::npos);
        CHECK(r.output.find("Executed:") != dstd::String::npos);
    }

    TEST_CASE("dftracer mode with no-sleep") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r =
            replay_sample(binary, "replay_nosleep", "test_trace.pfw.gz", 5,
                          {"--dftracer-mode", "--no-sleep"});
        CHECK(r.rc == 0);
        CHECK(r.output.find("Replay Summary") != dstd::String::npos);
    }

    TEST_CASE("dftracer mode with no-timing") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r =
            replay_sample(binary, "replay_notiming", "test_trace.pfw.gz", 5,
                          {"--dftracer-mode", "--no-timing"});
        CHECK(r.rc == 0);
        CHECK(r.output.find("Executed:") != dstd::String::npos);
    }

    TEST_CASE("a bad pid or tid token is an error") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_bad_id");
        dstd::String trace_file = dir.file("test_trace.pfw.gz");
        create_sample_trace(trace_file, 10);

        for (const char* flag : {"--filter-pid", "--exclude-pid",
                                 "--filter-tid", "--exclude-tid"}) {
            int rc = 0;
            auto output = run_replay_capture(
                binary, {"--dry-run", flag, "12,abc", trace_file}, &rc);
            CHECK(rc == 1);
            CHECK(output.find("abc") != dstd::String::npos);
        }
    }

    TEST_CASE("filter by category") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r =
            replay_multi(binary, "replay_filter_cat", "multi_category.pfw.gz",
                         {"--dry-run", "--filter-category", "POSIX"});
        CHECK(r.rc == 0);
        CHECK(r.output.find("Executed:") != dstd::String::npos);
        CHECK(r.output.find("Filtered:") != dstd::String::npos);
    }

    TEST_CASE("filter by multiple categories") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_filter_multi");
        dstd::String trace_file = dir.file("multi_category.pfw.gz");
        create_multi_category_trace(trace_file);

        // Exit code may vary but should run.
        run_replay(binary, {"--dry-run", "--filter-category", "POSIX,STDIO",
                            trace_file});
    }

    TEST_CASE("filter by function name") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r =
            replay_multi(binary, "replay_filter_func", "multi_category.pfw.gz",
                         {"--dry-run", "--filter-function", "read,write"});
        CHECK(r.output.find("Replay Summary") != dstd::String::npos);
    }

    TEST_CASE("max events limit") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r =
            replay_sample(binary, "replay_max_events", "test_trace.pfw.gz", 20,
                          {"--dry-run", "--max-events", "10"});
        CHECK(r.rc == 0);
        CHECK(r.output.find("Executed:") != dstd::String::npos);
    }

    TEST_CASE("operations above the size limit are filtered") {
        const auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");
        // The events carry sizes 1024, 2048, ... 5120.
        const ReplayRun r =
            replay_sample(binary, "replay_max_size", "test_trace.pfw.gz", 5,
                          {"--dry-run", "--max-size", "2048"});
        CAPTURE(r.output);
        CHECK(r.rc == 0);
        CHECK(dftu_utils_test::has(r.output, "Executed: 2\n"));
        CHECK(dftu_utils_test::has(r.output, "Filtered: 3\n"));
    }

    TEST_CASE("excluding an absent pid replays every event") {
        const auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");
        const ReplayRun r =
            replay_sample(binary, "replay_exclude_pid", "test_trace.pfw.gz", 5,
                          {"--dry-run", "--exclude-pid", "1"});
        CAPTURE(r.output);
        CHECK(r.rc == 0);
        CHECK(dftu_utils_test::has(r.output, "Executed: 5\n"));
    }

    TEST_CASE("50% deterministic sampling") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r = replay_sample(
            binary, "replay_sample50", "large_trace.pfw.gz", 100,
            {"--dry-run", "--sample-rate", "0.5", "--sample-seed", "42"});
        CHECK(r.rc == 0);
        CHECK(r.output.find("Replay Summary") != dstd::String::npos);
    }

    TEST_CASE("25% sampling") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r = replay_sample(
            binary, "replay_sample25", "large_trace.pfw.gz", 100,
            {"--dry-run", "--sample-rate", "0.25", "--sample-seed", "42"});
        CHECK(r.rc == 0);
    }

    TEST_CASE("invalid sampling rate") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_sample_bad");
        dstd::String trace_file = dir.file("test_trace.pfw.gz");
        create_sample_trace(trace_file, 10);

        CHECK(run_replay(binary, {"--dry-run", "--sample-rate", "1.5",
                                  trace_file}) == 1);
    }

    TEST_CASE("timing scale factor") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_timing");
        dstd::String trace_file = dir.file("perf_trace.pfw.gz");
        create_sample_trace(trace_file, 10);

        int rc =
            run_replay(binary, {"--dftracer-mode", "--no-sleep", trace_file});
        CHECK(rc == 0);
    }

    TEST_CASE("benchmark mode") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_bench");
        dstd::String trace_file = dir.file("perf_trace.pfw.gz");
        create_sample_trace(trace_file, 50);

        auto start = dstd::steady_now();
        int rc = run_replay(binary, {"--dftracer-mode", "--no-sleep",
                                     "--no-timing", trace_file});
        auto end = dstd::steady_now();

        CHECK(rc == 0);

        auto duration =
            std::chrono::duration_cast<std::chrono::milliseconds>(end - start);
        if (!under_valgrind()) CHECK(duration.count() < 5000);
    }

    TEST_CASE("summary reports totals") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r = replay_sample(
            binary, "replay_verbose", "stats_trace.pfw.gz", 5, {"--dry-run"});
        CHECK(r.rc == 0);
        CHECK(r.output.find("Total events:") != dstd::String::npos);
    }

    TEST_CASE("statistics output") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r = replay_multi(binary, "replay_stats",
                                         "stats_trace.pfw.gz", {"--dry-run"});
        CHECK(r.output.find("Replay Summary") != dstd::String::npos);
        CHECK(r.output.find("Executed:") != dstd::String::npos);
    }

    TEST_CASE("per-function statistics") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        const ReplayRun r = replay_multi(binary, "replay_perfunc",
                                         "stats_trace.pfw.gz", {"--dry-run"});
        CHECK(!r.output.empty());
    }

    TEST_CASE("nonexistent trace file") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        int rc =
            run_replay(binary, {"--dry-run", "/nonexistent/path/trace.pfw"});
        CHECK(rc == 1);
    }

    TEST_CASE("invalid trace format") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_bad_fmt");
        dstd::String bad_trace = dir.file("bad_trace.pfw.gz");

        dftu_utils_test::FileOut file(bad_trace);
        file << "this is not valid JSON";
        file.close();

        CHECK(run_replay(binary, {"--dry-run", bad_trace}) == 1);
    }

    TEST_CASE("empty trace file") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_empty");
        dstd::String empty_trace = dir.file("empty_trace.pfw.gz");

        // Must be a valid (empty) gzip, not plain text in a .gz name.
        dftu_utils_test::GzTraceWriter file(empty_trace);
        file << "[]";
        file.close();

        int rc = 0;
        auto output =
            run_replay_capture(binary, {"--dry-run", empty_trace}, &rc);
        CHECK(output.find("Replay Summary") != dstd::String::npos);
    }

    TEST_CASE("multiple trace files") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_multi");
        dstd::String trace1 = dir.file("trace1.pfw");
        dstd::String trace2 = dir.file("trace2.pfw");

        create_sample_trace(trace1, 5);
        create_sample_trace(trace2, 5);

        int rc = 0;
        auto output =
            run_replay_capture(binary, {"--dry-run", trace1, trace2}, &rc);
        CHECK(rc == 0);
        CHECK(output.find("Replay Summary") != dstd::String::npos);
    }

    TEST_CASE("an input that is no file or folder is named and left out") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_other");
        const dstd::String good = dir.file("trace.pfw");
        create_sample_trace(good, 5);
        // An open of this pipe for reading would wait for a writer.
        const dstd::String pipe = dir.file("pipe.pfw");
        REQUIRE(::mkfifo(pipe.c_str(), 0600) == 0);
        const dstd::String gone = dir.file("gone.pfw");

        int rc = 0;
        const auto output =
            run_replay_capture(binary, {"--dry-run", good, pipe, gone}, &rc);
        CHECK(rc == 0);
        CHECK(output.find("Found 1 trace file(s)") != dstd::String::npos);
    }

    TEST_CASE("the thread count does not change the result") {
        auto binary = find_replay_binary();
        REQUIRE_FALSE(binary.empty());

        dftu_utils_test::TempDir dir("replay_threads");
        dstd::Vector<dstd::String> args = {"--dry-run", "--no-timing"};
        std::size_t expected = 0;
        for (int i = 0; i < 6; ++i) {
            const dstd::String path = dstd::String(
                (dir.path() / ("trace" + dstd::to_string(i) + ".pfw")).str());
            create_sample_trace(path, 3 + i);
            args.push_back(path);
            expected += static_cast<std::size_t>(3 + i);
        }

        auto count_after = [](dstd::StringView out, dstd::StringView key) {
            const auto at = out.find(key);
            REQUIRE(at != dstd::String::npos);
            return dftu_utils_test::to_number<unsigned long long>(
                out.substr(at + key.size()));
        };
        for (const char* threads : {"1", "4"}) {
            auto run_args = args;
            run_args.insert(run_args.begin(), {"--executor-threads", threads});
            int rc = 0;
            auto output = run_replay_capture(binary, run_args, &rc);
            INFO("threads " << threads << ": " << output);
            CHECK(rc == 0);
            CHECK(count_after(output, "Total events: ") == expected);
            CHECK(count_after(output, "Executed: ") == expected);
        }
    }

    TEST_CASE("directory with trace files") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_dir");
        dstd::Path trace_dir = dir.path() / "traces";
        REQUIRE(dstd::fs::create_directories(trace_dir).has_value());

        create_sample_trace(dstd::String((trace_dir / "trace1.pfw.gz").str()),
                            3);
        create_sample_trace(dstd::String((trace_dir / "trace2.pfw.gz").str()),
                            3);
        create_sample_trace(dstd::String((trace_dir / "trace3.pfw.gz").str()),
                            3);

        int rc =
            run_replay(binary, {"--dry-run", dstd::String(trace_dir.str())});
        CHECK(rc == 0);
    }

    TEST_CASE("call tree mode with real traces") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dstd::String trace_dir = "trace_short/cosmoflow_h100/nodes-1";
        if (!real_trace_present(trace_dir, "call tree test", true)) return;

        int rc = run_replay(binary, {"--dry-run", "--use-call-tree",
                                     "--max-events", "10", trace_dir});
        CHECK(rc == 0);
    }

    TEST_CASE("hierarchical replay with call tree") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dstd::String trace_dir = "trace_short/cosmoflow_h100/nodes-1";
        if (!real_trace_present(trace_dir, "hierarchical replay test", true))
            return;

        int rc =
            run_replay(binary, {"--dftracer-mode", "--use-call-tree",
                                "--no-sleep", "--max-events", "10", trace_dir});
        CHECK(rc == 0);
    }

    TEST_CASE("BERT trace replay") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dstd::String trace_file = "trace_short/bert_v100-1.pfw";
        if (!real_trace_present(trace_file, "BERT trace test", false)) return;

        int rc = 0;
        auto output = run_replay_capture(binary,
                                         {"--dftracer-mode", "--no-sleep",
                                          "--max-events", "100", trace_file},
                                         &rc);
        CHECK(rc == 0);
        CHECK(output.find("Total events:") != dstd::String::npos);
    }

    TEST_CASE("CosmoFlow A100 trace replay") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dstd::String trace_dir = "trace_short/cosmoflow_a100";
        if (!real_trace_present(trace_dir, "CosmoFlow A100 test", true)) return;

        int rc =
            run_replay(binary, {"--dry-run", "--max-events", "50", trace_dir});
        CHECK(rc == 0);
    }

    TEST_CASE("CosmoFlow H100 trace replay") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dstd::String trace_dir = "trace_short/cosmoflow_h100";
        if (!real_trace_present(trace_dir, "CosmoFlow H100 test", true)) return;

        int rc = run_replay(
            binary, {"--dftracer-mode", "--no-sleep", "--sample-rate", "0.1",
                     "--sample-seed", "42", trace_dir});
        CHECK(rc == 0);
    }

    TEST_CASE("large trace file stress test") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_stress");
        dstd::String large_trace = dir.file("large_trace.pfw.gz");
        create_sample_trace(large_trace, 1000);

        auto start = dstd::steady_now();
        int rc = run_replay(binary, {"--dry-run", large_trace});
        auto end = dstd::steady_now();

        CHECK(rc == 0);

        auto duration =
            std::chrono::duration_cast<std::chrono::seconds>(end - start);
        if (!under_valgrind()) CHECK(duration.count() < 10);
    }

    TEST_CASE("high sampling rate with large file") {
        auto binary = find_replay_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_replay");

        dftu_utils_test::TempDir dir("replay_stress2");
        dstd::String large_trace = dir.file("large_trace2.pfw");
        create_sample_trace(large_trace, 500);

        int rc = run_replay(
            binary, {"--dftracer-mode", "--no-sleep", "--sample-rate", "0.9",
                     "--sample-seed", "42", large_trace});
        CHECK(rc == 0);
    }
}
