// SPDX-License-Identifier: MIT
// `dftracer_plugin`: the scaffolds `new` writes and the child process `check`
// runs.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <cstdlib>
using namespace dftracer::utils;

namespace {

dstd::String env_or_probe(dstd::CStringView var, dstd::String name) {
    return dftu_utils_test::env_or_probe(var, name, R_OK);
}

bool has(dstd::StringView haystack, dstd::StringView needle) {
    return haystack.find(needle) != dstd::String::npos;
}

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
        CHECK(has(checked.text, "name: duration_udfs"));
        CHECK(has(checked.text, "version: 1.0"));
        CHECK(has(checked.text, "abi_version:"));
        CHECK(has(checked.text, "udfs: to_ms, is_slow"));
        CHECK(has(checked.text, "file_formats: (none)"));
        CHECK(has(checked.text, "sinks: (none)"));
        CHECK(has(checked.text, "plugin unloaded"));
        CHECK(has(checked.text, "no leaks"));
    }

    TEST_CASE("check reports a leak and fails") {
        dstd::String tool = plugin_tool();
        dstd::String plugin =
            env_or_probe("DFTRACER_UTILS_LEAKY_PLUGIN_PATH", "leaky_plugin.so");
        if (tool.empty() || plugin.empty()) {
            MESSAGE("dftracer_plugin or leaky_plugin not found, skipping.");
            return;
        }
        dftu_utils_test::TestEnvironment env(4);
        REQUIRE(env.is_valid());
        make_sample_golden(env, "leaky", "1\n2\n");

        dftu_utils_test::ProcessResult checked =
            check_golden(tool, plugin, env.dir().str());
        CAPTURE(checked.text);
        CHECK(checked.exit_code != 0);
        CHECK(has(checked.text, "name: leaky"));
        CHECK(has(checked.text, "file_formats: leaky"));
        CHECK(has(checked.text, "PASS"));
        CHECK(has(checked.text, "leak"));
        CHECK(has(checked.text, "exit check"));
        CHECK(has(checked.text, "check: failed"));
    }

    TEST_CASE("check reports a crash by signal and fails") {
        dstd::String tool = plugin_tool();
        dstd::String plugin =
            env_or_probe("DFTRACER_UTILS_CRASH_PLUGIN_PATH", "crash_plugin.so");
        if (tool.empty() || plugin.empty()) {
            MESSAGE("dftracer_plugin or crash_plugin not found, skipping.");
            return;
        }
        dftu_utils_test::TestEnvironment env(4);
        REQUIRE(env.is_valid());
        make_sample_golden(env, "crash", "1\n");

        dftu_utils_test::ProcessResult checked =
            check_golden(tool, plugin, env.dir().str());
        CAPTURE(checked.text);
        // The tool itself returns; only the child died.
        CHECK(checked.signal == 0);
        CHECK(checked.exit_code != 0);
        CHECK(has(checked.text, "died from signal"));
        CHECK(has(checked.text, "SIGABRT"));
    }

    TEST_CASE("a golden test fails with a diff, and --record fixes it") {
        dstd::String tool = plugin_tool();
        dstd::String plugin = env_or_probe(
            "DFTRACER_UTILS_DURATION_UDFS_PLUGIN_PATH", "duration_udfs.so");
        if (tool.empty() || plugin.empty()) {
            MESSAGE("dftracer_plugin or the duration_udfs plugin not found.");
            return;
        }
        dftu_utils_test::TestEnvironment env(50);
        REQUIRE(env.is_valid());
        make_golden_folder(env, 50);

        const dstd::Path golden = env.dir() / "tests" / "basic.test";
        REQUIRE(write(golden.str(),
                      "# a wrong expectation, recorded below\n"
                      "input ../data/trace.pfw.gz\n"
                      "query\n"
                      "select name\n"
                      "----\n"
                      "nope\n"));

        dftu_utils_test::ProcessResult failed =
            check_golden(tool, plugin, env.dir().str());
        CAPTURE(failed.text);
        CHECK(failed.exit_code != 0);
        CHECK(has(failed.text, "FAIL"));
        CHECK(has(failed.text, "- nope"));
        CHECK(has(failed.text, "+ "));
        CHECK(has(failed.text, "golden: 0 passed, 1 failed"));

        dftu_utils_test::ProcessResult recorded =
            check_golden(tool, plugin, env.dir().str(), {"--record"});
        CAPTURE(recorded.text);
        CHECK(recorded.exit_code == 0);
        CHECK(has(recorded.text, "RECORDED"));
        const dstd::String rewritten = read(golden.str());
        CHECK(has(rewritten, "# a wrong expectation, recorded below"));
        CHECK(has(rewritten, "input ../data/trace.pfw.gz"));
        CHECK(!has(rewritten, "nope"));

        dftu_utils_test::ProcessResult passed =
            check_golden(tool, plugin, env.dir().str());
        CAPTURE(passed.text);
        CHECK(passed.exit_code == 0);
        CHECK(has(passed.text, "PASS"));
        CHECK(has(passed.text, "golden: 1 passed, 0 failed"));
    }

    TEST_CASE("--record leaves a block whose query failed alone and fails") {
        dstd::String tool = plugin_tool();
        dstd::String plugin = env_or_probe(
            "DFTRACER_UTILS_DURATION_UDFS_PLUGIN_PATH", "duration_udfs.so");
        if (tool.empty() || plugin.empty()) {
            MESSAGE("dftracer_plugin or the duration_udfs plugin not found.");
            return;
        }
        dftu_utils_test::TestEnvironment env(4);
        REQUIRE(env.is_valid());
        make_golden_folder(env, 4);

        const dstd::Path golden = env.dir() / "tests" / "basic.test";
        REQUIRE(write(golden.str(),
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
            check_golden(tool, plugin, env.dir().str(), {"--record"});
        CAPTURE(recorded.text);
        CHECK(recorded.exit_code != 0);
        CHECK(has(recorded.text, "FAIL"));
        CHECK(has(recorded.text, "RECORDED"));

        const dstd::String rewritten = read(golden.str());
        CAPTURE(rewritten);
        // The failed block kept its expected output and names the error; the
        // run that worked was recorded.
        CHECK(has(rewritten, "kept"));
        CHECK(!has(rewritten, "wrong"));
        CHECK(has(rewritten, "select name | nonsense 2"));
    }

    TEST_CASE("a check writes no .dftindex beside the input trace") {
        dstd::String tool = plugin_tool();
        dstd::String plugin = env_or_probe(
            "DFTRACER_UTILS_DURATION_UDFS_PLUGIN_PATH", "duration_udfs.so");
        if (tool.empty() || plugin.empty()) {
            MESSAGE("dftracer_plugin or the duration_udfs plugin not found.");
            return;
        }
        dftu_utils_test::TestEnvironment env(4);
        REQUIRE(env.is_valid());
        make_golden_folder(env, 4);
        REQUIRE(write((env.dir() / "tests" / "basic.test").str(),
                      "input ../data/trace.pfw.gz\n"
                      "query error duql parse error\n"
                      "select name | nonsense 2\n"
                      "----\n"));

        dftu_utils_test::ProcessResult checked =
            check_golden(tool, plugin, env.dir().str());
        CAPTURE(checked.text);
        CHECK(checked.exit_code == 0);
        CHECK(has(checked.text, "PASS"));
        // The index the query built went to a temporary folder, so the user's
        // trace folder holds nothing new.
        auto index =
            dstd::fs::exists(dstd::PathView(env.dir() / "data" / ".dftindex"));
        REQUIRE(index.has_value());
        CHECK(!*index);
    }
}
