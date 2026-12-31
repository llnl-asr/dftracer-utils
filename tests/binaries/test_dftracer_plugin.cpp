// SPDX-License-Identifier: MIT
// `dftracer_plugin`: the scaffolds `new` writes and the child process `check`
// runs.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <binaries/tool_fixture.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <cstdlib>
using namespace dftracer::utils;

namespace {

dstd::String env_or_probe(dstd::CStringView var, dstd::String name) {
    return dftu_utils_test::env_or_probe(var, name, R_OK);
}

using dftu_utils_test::has;

bool write(dstd::PathView path, dstd::StringView text) {
    return dstd::fs::write_file(path, text).has_value();
}

dstd::String read(dstd::PathView path) {
    auto got = dstd::fs::read_file(path);
    return got ? dstd::String(*got) : dstd::String();
}

dstd::String plugin_tool() {
    return env_or_probe("DFTRACER_UTILS_PLUGIN_PATH", "dftracer_plugin");
}

bool make_dir(dstd::PathView path) {
    return dstd::fs::create_directories(path).has_value();
}

// `dir`/data/trace.pfw.gz holding a fresh trace of `events` events, and an
// empty `dir`/tests.
void make_golden_folder(dftu_utils_test::TestEnvironment& env, int events) {
    dstd::Path trace = env.create_dft_test_gzip_file(events);
    REQUIRE(!trace.empty());
    REQUIRE(make_dir((env.dir() / "data").str()));
    REQUIRE(make_dir((env.dir() / "tests").str()));
    REQUIRE(dstd::fs::rename(trace, env.dir() / "data" / "trace.pfw.gz")
                .has_value());
}

// `dir`/data/sample.<ext> with `sample`, and a golden test that reads it.
void make_sample_golden(dftu_utils_test::TestEnvironment& env,
                        dstd::StringView ext, dstd::StringView sample) {
    REQUIRE(make_dir((env.dir() / "data").str()));
    REQUIRE(make_dir((env.dir() / "tests").str()));
    REQUIRE(write(
        (env.dir() / "data" / (dstd::String("sample.") + dstd::String(ext)))
            .str(),
        sample));
    REQUIRE(write((env.dir() / "tests" / "basic.test").str(),
                  "input ../data/sample." + dstd::String(ext) +
                      "\n"
                      "query\n"
                      "select id\n"
                      "----\n"
                      "id\n"
                      "1\n"));
}

// `check` of `plugin` over the golden tests in `dir`/tests.
dftu_utils_test::ProcessResult check_golden(
    dstd::CStringView tool, dstd::StringView plugin, dstd::PathView dir,
    dstd::Vector<dstd::String> extra = {}) {
    dstd::Vector<dstd::String> args = {"check", dstd::String(plugin), "--tests",
                                       dstd::String((dir / "tests").str())};
    args.insert(args.end(), extra.begin(), extra.end());
    return dftu_utils_test::run_tool_result(tool, args);
}

// `check` of the fixture's plugin over the golden tests in its folder, `extra`
// last.
dftu_utils_test::ProcessResult check_tests(
    dftu_utils_test::ToolFixture& f, dstd::Vector<dstd::String> extra = {}) {
    return check_golden(f.tool(), f.at(1), f.env().dir().str(),
                        std::move(extra));
}

// The same over a golden folder holding `sample` as data/sample.<ext>.
dftu_utils_test::ProcessResult check_sample(dftu_utils_test::ToolFixture& f,
                                            dstd::StringView ext,
                                            dstd::StringView sample) {
    make_sample_golden(f.env(), ext, sample);
    return check_tests(f);
}

// check_sample, whose run must fail: each of `found` names itself when the
// tool did not print it.
dftu_utils_test::ProcessResult check_failed(dftu_utils_test::ToolFixture& f,
                                            dstd::StringView ext,
                                            dstd::StringView sample,
                                            dstd::Vector<dstd::String> found) {
    dftu_utils_test::ProcessResult checked = check_sample(f, ext, sample);
    CAPTURE(checked.text);
    CHECK(checked.exit_code != 0);
    dftu_utils_test::check_all(checked.text, std::move(found));
    return checked;
}

// What the tool says of a child that called abort().
#ifdef _WIN32
const dstd::Vector<dstd::String> CRASH_REPORT = {"died from status",
                                                 "fail fast"};
#else
const dstd::Vector<dstd::String> CRASH_REPORT = {"died from signal", "SIGABRT"};
#endif

// The plugin tool with its duration_udfs plugin over a fresh golden folder of
// `events` events, so every golden case starts from the same state. `golden`
// is the folder's basic.test.
struct GoldenCase {
    dftu_utils_test::ToolFixture f;
    dstd::Path golden;

    explicit GoldenCase(int events)
        : f({{"DFTRACER_UTILS_PLUGIN_PATH", "dftracer_plugin"},
             {"DFTRACER_UTILS_DURATION_UDFS_PLUGIN_PATH", "duration_udfs.so"}},
            0) {
        if (!f.is_ready()) return;
        make_golden_folder(f.env(), events);
        golden = f.env().dir() / "tests" / "basic.test";
    }

    bool is_ready() const { return f.is_ready(); }
};

}  // namespace

TEST_SUITE("DFTracerPlugin") {
    TEST_CASE("new writes one project per kind, with the name in it") {
        dstd::String tool = plugin_tool();
        if (tool.empty()) {
            MESSAGE("dftracer_plugin not found, skipping.");
            return;
        }
        dftu_utils_test::TestEnvironment env(4);
        REQUIRE(env.is_valid());
        const dstd::Path root = env.dir() / "scaffolds";
        REQUIRE(make_dir(root.str()));

        for (const char* kind :
             {"fold", "udf", "aggregate", "format", "sink", "node"}) {
            const dstd::Path dir = root / kind;
            REQUIRE(make_dir(dir.str()));
            const dstd::String name = dstd::String("my_") + kind;
            dftu_utils_test::ProcessResult made =
                dftu_utils_test::run_tool_result(
                    tool,
                    {"new", kind, name, "--dir", dstd::String(dir.str())});
            CAPTURE(kind);
            REQUIRE(made.exit_code == 0);

            const dstd::Path project = dir / name;
            auto exists = dstd::fs::exists(project);
            REQUIRE(exists.has_value());
            REQUIRE(*exists);

            for (const char* file : {"CMakeLists.txt", "plugin.cpp",
                                     "README.md", "tests/basic.test"}) {
                auto is_file =
                    dstd::fs::is_regular_file(dstd::PathView(project / file));
                REQUIRE(is_file.has_value());
                CHECK_MESSAGE(*is_file, kind, " must write ", file);
            }

            // The name replaced every placeholder, in every file it wrote.
            auto walked = dstd::fs::walk(
                project,
                [&](dstd::PathView path, dstd::fs::FileKind file_kind) {
                    if (file_kind != dstd::fs::FileKind::File)
                        return dstd::fs::WalkAction::Continue;
                    const dstd::String body = read(dstd::String(path.str()));
                    CHECK_MESSAGE(!has(body, "@NAME@"), path.str(),
                                  " keeps @NAME@");
                    return dstd::fs::WalkAction::Continue;
                });
            CHECK(walked.has_value());

            const dstd::String cmake = read((project / "CMakeLists.txt").str());
            CHECK(has(cmake, "find_package(dftracer_utils"));
            CHECK(has(cmake, name));

            const dstd::String source = read((project / "plugin.cpp").str());
            CHECK(has(source, "DFTU_PLUGIN(\"my_"));

            // A README of 5 to 10 lines, with the name in it.
            const dstd::String readme = read((project / "README.md").str());
            std::size_t lines = 0;
            for (std::size_t at = 0; at < readme.size(); ++at)
                if (readme[at] == '\n') ++lines;
            const bool readme_len_ok = lines >= 5 && lines <= 10;
            CHECK_MESSAGE(readme_len_ok, kind, " README has ", lines, " lines");
            const dstd::String named = dstd::String("my_") + kind;
            CHECK(has(readme, dstd::StringView(named)));

            // The golden test it writes comes with its input file.
            const dstd::String golden =
                read((project / "tests" / "basic.test").str());
            CHECK(has(golden, "query"));
            CHECK(has(golden, "----"));

            const dstd::String trace =
                read((project / "data" / "sample.pfw.gz").str());
            CHECK(trace.starts_with("\x1f\x8b"));

            // A second run into the same folder refuses.
            dftu_utils_test::ProcessResult again =
                dftu_utils_test::run_tool_result(
                    tool,
                    {"new", kind, name, "--dir", dstd::String(dir.str())});
            CHECK(again.exit_code != 0);
            CHECK(has(again.text, "exists"));
        }
    }

    TEST_CASE("new refuses a name that is not a C identifier") {
        dstd::String tool = plugin_tool();
        if (tool.empty()) {
            MESSAGE("dftracer_plugin not found, skipping.");
            return;
        }
        dftu_utils_test::TestEnvironment env(4);
        REQUIRE(env.is_valid());
        for (const char* bad : {"2nope", "no-dash", "has space", ""}) {
            dftu_utils_test::ProcessResult made =
                dftu_utils_test::run_tool_result(
                    tool, {"new", "udf", bad, "--dir",
                           dstd::String(env.dir().str())});
            CAPTURE(bad);
            CHECK(made.exit_code != 0);
            CHECK(has(made.text, "identifier"));
        }
        dftu_utils_test::ProcessResult unknown =
            dftu_utils_test::run_tool_result(tool,
                                             {"new", "widgets", "ok", "--dir",
                                              dstd::String(env.dir().str())});
        CHECK(unknown.exit_code != 0);
        CHECK(has(unknown.text, "fold"));
    }

    TEST_CASE("check prints every kind list of a real plugin") {
        dstd::String tool = plugin_tool();
        dstd::String plugin = env_or_probe(
            "DFTRACER_UTILS_DURATION_UDFS_PLUGIN_PATH", "duration_udfs.so");
        if (tool.empty() || plugin.empty()) {
            MESSAGE("dftracer_plugin or the duration_udfs plugin not found.");
            return;
        }
        dftu_utils_test::ProcessResult checked =
            dftu_utils_test::run_tool_result(tool, {"check", plugin});
        CAPTURE(checked.text);
        CHECK(checked.exit_code == 0);
        dftu_utils_test::check_all(
            checked.text,
            {"name: duration_udfs", "version: 1.0",
             "abi_version:", "udfs: to_ms, is_slow", "file_formats: (none)",
             "sinks: (none)", "plugin unloaded", "no leaks"});
    }

    TEST_CASE("check reports a leak and fails") {
        dftu_utils_test::ToolFixture f(
            {{"DFTRACER_UTILS_PLUGIN_PATH", "dftracer_plugin"},
             {"DFTRACER_UTILS_LEAKY_PLUGIN_PATH", "leaky_plugin.so"}},
            0);
        if (!f.is_ready()) return;

        check_failed(f, "leaky", "1\n2\n",
                     {"name: leaky", "file_formats: leaky", "PASS", "leak",
                      "exit check", "check: failed"});
    }

    TEST_CASE("check reports a crash by signal and fails") {
        dftu_utils_test::ToolFixture f(
            {{"DFTRACER_UTILS_PLUGIN_PATH", "dftracer_plugin"},
             {"DFTRACER_UTILS_CRASH_PLUGIN_PATH", "crash_plugin.so"}},
            0);
        if (!f.is_ready()) return;

        dftu_utils_test::ProcessResult checked =
            check_failed(f, "crash", "1\n", CRASH_REPORT);
        // The tool itself returns; only the child died.
        CHECK(checked.signal == 0);
    }

    TEST_CASE("a golden test fails with a diff, and --record fixes it") {
        GoldenCase c(50);
        if (!c.is_ready()) return;

        REQUIRE(write(c.golden.str(),
                      "# a wrong expectation, recorded below\n"
                      "input ../data/trace.pfw.gz\n"
                      "query\n"
                      "select name\n"
                      "----\n"
                      "nope\n"));

        dftu_utils_test::ProcessResult failed = check_tests(c.f);
        CAPTURE(failed.text);
        CHECK(failed.exit_code != 0);
        dftu_utils_test::check_all(failed.text, {"FAIL", "- nope", "+ ",
                                                 "golden: 0 passed, 1 failed"});

        dftu_utils_test::ProcessResult recorded =
            check_tests(c.f, {"--record"});
        CAPTURE(recorded.text);
        CHECK(recorded.exit_code == 0);
        dftu_utils_test::check_all(recorded.text, {"RECORDED"});
        const dstd::String rewritten = read(c.golden.str());
        dftu_utils_test::check_all(rewritten,
                                   {"# a wrong expectation, recorded below",
                                    "input ../data/trace.pfw.gz"});
        CHECK(!has(rewritten, "nope"));

        dftu_utils_test::ProcessResult passed = check_tests(c.f);
        CAPTURE(passed.text);
        CHECK(passed.exit_code == 0);
        dftu_utils_test::check_all(passed.text,
                                   {"PASS", "golden: 1 passed, 0 failed"});
    }

    TEST_CASE("--record leaves a block whose query failed alone and fails") {
        GoldenCase c(4);
        if (!c.is_ready()) return;

        REQUIRE(write(c.golden.str(),
                      "# a query that fails, then one that runs\n"
                      "input ../data/trace.pfw.gz\n"
                      "query\n"
                      "select name | nonsense 2\n"
                      "----\n"
                      "kept\n"
                      "\n"
                      "query\n"
                      "select name | take 1\n"
                      "----\n"
                      "wrong\n"));

        dftu_utils_test::ProcessResult recorded =
            check_tests(c.f, {"--record"});
        CAPTURE(recorded.text);
        CHECK(recorded.exit_code != 0);
        dftu_utils_test::check_all(recorded.text, {"FAIL", "RECORDED"});

        const dstd::String rewritten = read(c.golden.str());
        CAPTURE(rewritten);
        // The failed block kept its expected output and names the error; the
        // run that worked was recorded.
        dftu_utils_test::check_all(rewritten,
                                   {"kept", "select name | nonsense 2"});
        CHECK(!has(rewritten, "wrong"));
    }

    TEST_CASE("a check writes no .dftindex beside the input trace") {
        GoldenCase c(4);
        if (!c.is_ready()) return;
        REQUIRE(write(c.golden.str(),
                      "input ../data/trace.pfw.gz\n"
                      "query error duql parse error\n"
                      "select name | nonsense 2\n"
                      "----\n"));

        dftu_utils_test::ProcessResult checked = check_tests(c.f);
        CAPTURE(checked.text);
        CHECK(checked.exit_code == 0);
        dftu_utils_test::check_all(checked.text, {"PASS"});
        // The index the query built went to a temporary folder, so the user's
        // trace folder holds nothing new.
        auto index = dstd::fs::exists(
            dstd::PathView(c.f.env().dir() / "data" / ".dftindex"));
        REQUIRE(index.has_value());
        CHECK(!*index);
    }
}
