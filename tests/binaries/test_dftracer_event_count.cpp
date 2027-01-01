// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

dstd::String find_event_count_binary() {
    return dftu_utils_test::find_binary_by_name(
        "DFTRACER_UTILS_EVENT_COUNT_PATH", "dftracer_event_count");
}

// Run binary, capture stdout, return it as a string.
dstd::String run_event_count_capture(dstd::String binary,
                                     dstd::Vector<dstd::String> args) {
    return dftu_utils_test::run_process_capture(binary, args);
}

dstd::String find_index_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_INDEX_PATH",
                                                "dftracer_index");
}

dstd::String event_line(int id, dstd::CStringView ph) {
    return R"({"id":)" + dstd::to_string(id) + R"(,"pid":1,"tid":1,)" +
           R"("name":"read","cat":"POSIX","ph":")" + ph.c_str() + R"(","ts":)" +
           dstd::to_string(1000 + id) + R"(,"dur":5,"args":{"ret":1}})";
}

// Lines the index counts under the dftracer decoder: 4 X and 2 C, one X of
// them a line the DOM parser refuses for a number too large for a double and an
// invalid escape. It skips metadata, two cropped lines (one of them refused by
// the DOM parser and cut after a nested "}"), the blank line, the
// brackets and the last event, which has no trailing newline. With
// `no_phase_line` the file has an object with no "ph", so schema detection
// picks the path decoder, which counts every object line, metadata included:
// 9 in all.
dstd::String mixed_fixture(bool no_phase_line) {
    dstd::String text = "[\n";
    text += event_line(1, "X") + "\n";
    text += event_line(2, "C") + "\n";
    text += event_line(3, "M") + "\n";
    text += event_line(4, "X") + "\n";
    if (no_phase_line)
        text += R"({"id":5,"name":"no_phase","cat":"POSIX"})"
                "\n";
    text += R"({"id":6,"name":"broken","ph":1)"
            "\n";
    text += R"({"id":12,"name":"cut","ph":1,"a":1e400,"b":{"c":1})"
            "\n";
    text += "\n";
    text += event_line(7, "C") + "\n";
    text += event_line(8, "M") + "\n";
    text += event_line(9, "X") + "\n";
    text += R"({"id":11,"pid":1,"tid":1,"name":"odd","cat":"POSIX","ph":1,)"
            R"("ts":1,"dur":1,"args":{"ret":1e400,"s":"a\q"}})"
            "\n";
    text += "]\n";
    text += event_line(10, "X");
    return text;
}

constexpr int DFTRACER_UTILS_FIXTURE_EVENTS = 6;
constexpr int PATH_FIXTURE_EVENTS = 9;

bool dir_has_dftindex(dstd::PathView dir) {
    for (const auto& entry : dftu_utils_test::walk_dir(dir)) {
        if (entry.path.view().filename() == ".dftindex") return true;
    }
    return false;
}

// Extract the last non-empty line from a string and parse it as int.
// Returns -1 on parse failure.
int parse_event_count(dstd::StringView output) {
    dstd::String last;
    dftu_utils_test::LineStream iss(output);
    dstd::String line;
    while (iss.next(line)) {
        auto start = line.find_first_not_of(" \t\r\n");
        if (start != dstd::String::npos) last = line.substr(start);
    }
    const auto end = last.find_last_not_of(" \t\r\n");
    const auto count =
        dstd::from_chars<int>(dstd::StringView(last).substr(0, end + 1));
    return count.has_value() ? *count : -1;
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerEventCount") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(find_event_count_binary(),
                                             "dftracer_event_count",
                                             "DFTRACER_UTILS_EVENT_COUNT_PATH");
    }

    TEST_CASE("count events single file") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");

        dftu_utils_test::OneTrace one(50);

        auto output = run_event_count_capture(
            binary, {dstd::String(one.env.dir().str()), "-f"});
        int count = parse_event_count(output);
        CHECK(count == 50);
    }

    TEST_CASE("count events multiple files") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        REQUIRE(!dftu_utils_test::create_pfw_gz(env, 10, 0).empty());
        REQUIRE(!dftu_utils_test::create_pfw_gz(env, 20, 1).empty());
        REQUIRE(!dftu_utils_test::create_pfw_gz(env, 30, 2).empty());

        auto output = run_event_count_capture(
            binary, {dstd::String(env.dir().str()), "-f"});
        int count = parse_event_count(output);
        CHECK(count == 60);
    }

    TEST_CASE("empty directory returns zero or non-zero") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        // No trace files -- binary either exits non-zero or prints 0.
        auto output = run_event_count_capture(
            binary, {dstd::String(env.dir().str()), "-f"});
        int count = parse_event_count(output);
        // Either the binary reports 0 events or fails; both are acceptable.
        CHECK((count == 0 || count == -1));
    }

    TEST_CASE("force flag rebuilds index") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");

        dftu_utils_test::OneTrace one(25);

        // Both runs stream, since --force ignores any index.
        auto out1 = run_event_count_capture(
            binary, {dstd::String(one.env.dir().str()), "-f"});
        int count1 = parse_event_count(out1);
        CHECK(count1 == 25);

        auto out2 = run_event_count_capture(
            binary, {dstd::String(one.env.dir().str()), "-f"});
        int count2 = parse_event_count(out2);
        CHECK(count2 == 25);
    }

    TEST_CASE("executor threads flag accepted") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");

        dftu_utils_test::OneTrace one(15);

        auto output =
            run_event_count_capture(binary, {dstd::String(one.env.dir().str()),
                                             "-f", "--executor-threads", "2"});
        int count = parse_event_count(output);
        CHECK(count == 15);
    }

    TEST_CASE("custom index dir") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");

        dftu_utils_test::OneTrace one(20);

        dstd::Path idx_dir = one.env.dir() / "idx";
        REQUIRE(dstd::fs::create_directories(idx_dir).has_value());

        auto output = run_event_count_capture(
            binary, {dstd::String(one.env.dir().str()), "-f", "--index-dir",
                     dftu_utils_test::cli_arg(idx_dir)});
        int count = parse_event_count(output);
        CHECK(count == 20);
    }

    TEST_CASE("the index and a stream count the same records as events") {
        const auto binary = find_event_count_binary();
        const auto index_binary = find_index_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(index_binary, "dftracer_index");
        constexpr int PLAIN = 40;
        const dstd::StringView rest =
            R"("name":"odd","cat":"POSIX","pid":1,"tid":1,"ts":9,"dur":5)";
        const struct {
            dstd::StringView name;
            dstd::StringView ph;
            int events;
        } cases[] = {
            {"null", R"("ph":null,)", 0}, {"list", R"("ph":[],)", 0},
            {"missing", "", 0},           {"text", R"("ph":"M",)", 0},
            {"digit", R"("ph":"4",)", 0}, {"fraction", R"("ph":4.0,)", 0},
            {"known", R"("ph":"1",)", 1}, {"unknown", R"("ph":"B",)", 1},
        };
        dftu_utils_test::ScopedTestDir dir("event_count_phase");
        const dstd::String index = dftu_utils_test::cli_arg(dir.file("idx"));
        for (const auto& c : cases) {
            CAPTURE(c.name);
            dstd::String text = "[\n";
            for (int i = 0; i < PLAIN; ++i) text += event_line(i, "X") + "\n";
            text += dstd::fmt<"{ {}{} }\n">(c.ph, rest);
            const dstd::Path folder = dir.file(c.name);
            REQUIRE(dstd::fs::create_directories(folder).has_value());
            dftu_utils_test::write_gz_trace(folder / "t.pfw.gz", text);
            const dstd::String traces = dftu_utils_test::cli_arg(folder);
            int exit_code = -1;
            dftu_utils_test::run_process_capture(
                index_binary,
                dftu_utils_test::span_of<dstd::String>(
                    {traces, "--index-dir", index}),
                false, &exit_code);
            REQUIRE(exit_code == 0);
            CHECK(parse_event_count(run_event_count_capture(
                      binary, {traces, "--index-dir", index})) ==
                  PLAIN + c.events);
            CHECK(parse_event_count(run_event_count_capture(
                      binary, {traces, "--index-dir", index, "--force"})) ==
                  PLAIN + c.events);
        }
    }

    TEST_CASE("cold count matches the index and writes nothing") {
        auto binary = find_event_count_binary();
        auto index_binary = find_index_binary();
        if (binary.empty() || index_binary.empty()) {
            MESSAGE("dftracer binaries not found, skipping.");
            return;
        }

        for (const bool no_phase_line : {false, true}) {
            const int expected = no_phase_line ? PATH_FIXTURE_EVENTS
                                               : DFTRACER_UTILS_FIXTURE_EVENTS;
            dftu_utils_test::ScopedTestDir dir("event_count_mixed");
            dftu_utils_test::write_gz_trace(dir.file("mixed.pfw.gz"),
                                            mixed_fixture(no_phase_line));
            const dstd::String idx_dir =
                dftu_utils_test::cli_arg(dir.file("idx"));

            auto cold = run_event_count_capture(
                binary,
                {dftu_utils_test::cli_arg(dir.path()), "--index-dir", idx_dir});
            CHECK(parse_event_count(cold) == expected);
            const auto warned = dftu_utils_test::run_process_capture(
                binary,
                dftu_utils_test::span_of<dstd::String>(
                    {dftu_utils_test::cli_arg(dir.path()), "--index-dir",
                     idx_dir}),
                true);
            CHECK(warned.find("2 line(s) could not be read in full") !=
                  dstd::String::npos);
            CHECK(!dstd::fs::exists(idx_dir).value());
            CHECK(!dir_has_dftindex(dir.path()));

            int exit_code = -1;
            dftu_utils_test::run_process_capture(
                index_binary,
                dftu_utils_test::span_of<dstd::String>(
                    {dftu_utils_test::cli_arg(dir.path()), "--index-dir",
                     idx_dir}),
                false, &exit_code);
            REQUIRE(exit_code == 0);
            REQUIRE(dstd::fs::exists(idx_dir).value());

            auto warm = run_event_count_capture(
                binary,
                {dftu_utils_test::cli_arg(dir.path()), "--index-dir", idx_dir});
            CHECK(parse_event_count(warm) == expected);

            auto forced = run_event_count_capture(
                binary, {dftu_utils_test::cli_arg(dir.path()), "--index-dir",
                         idx_dir, "-f"});
            CHECK(parse_event_count(forced) == expected);
        }
    }

    TEST_CASE(
        "count includes files indexed with another aggregation interval") {
        dftu_utils_test::OneTrace one(10);
        trace::index::IndexerOptions options;
        options.aggregation.time_interval_us = 50000;
        auto indexer = trace::index::Indexer::open({one.trace}, options);
        REQUIRE(indexer.has_value());
        REQUIRE(indexer->build().has_value());
        auto count =
            run_event_count_capture(find_event_count_binary(), {one.trace});
        CHECK(parse_event_count(count) == 10);
    }

    TEST_CASE("a record with two ph members counts by the first one") {
        auto binary = find_event_count_binary();
        auto index_binary = find_index_binary();
        if (binary.empty() || index_binary.empty()) {
            MESSAGE("dftracer binaries not found, skipping.");
            return;
        }

        // Five lines count: a plain event, and the four whose first "ph" is
        // not metadata (two of them read on demand, as the DOM parser refuses
        // the number). The lines whose first "ph" is metadata do not, however
        // their last "ph" reads.
        const auto line = [](dstd::CStringView phases, bool refused) {
            dstd::String text =
                R"({"id":1,"pid":1,"tid":1,"name":"read","cat":"POSIX",)";
            text += phases.c_str();
            text += R"(,"ts":5,"dur":1)";
            if (refused) text += R"(,"big":1e400)";
            text += "}\n";
            return text;
        };
        dstd::String fixture = "[\n";
        fixture += line(R"("ph":"X")", false);
        fixture += line(R"("ph":"X","ph":"M")", false);
        fixture += line(R"("ph":"X","ph":"M")", false);
        fixture += line(R"("ph":"M","ph":"X")", false);
        fixture += line(R"("ph":"X","ph":"M")", true);
        fixture += line(R"("ph":"X","ph":"M")", true);
        fixture += line(R"("ph":"M","ph":"X")", true);
        fixture += "]\n";

        dftu_utils_test::ScopedTestDir dir("event_count_two_ph");
        dftu_utils_test::write_gz_trace(dir.file("two.pfw.gz"), fixture);
        const dstd::String idx_dir = dftu_utils_test::cli_arg(dir.file("idx"));

        auto cold = run_event_count_capture(
            binary, {dftu_utils_test::cli_arg(dir.path()), "-f"});
        CHECK(parse_event_count(cold) == 5);

        int exit_code = -1;
        dftu_utils_test::run_process_capture(
            index_binary,
            dftu_utils_test::span_of<dstd::String>(
                {dftu_utils_test::cli_arg(dir.path()), "--index-dir", idx_dir}),
            false, &exit_code);
        REQUIRE(exit_code == 0);
        auto warm = run_event_count_capture(
            binary,
            {dftu_utils_test::cli_arg(dir.path()), "--index-dir", idx_dir});
        CHECK(parse_event_count(warm) == 5);
    }

    TEST_CASE("cold count without an index dir leaves no index beside inputs") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");

        dftu_utils_test::ScopedTestDir dir("event_count_cold");
        dftu_utils_test::write_gz_trace(dir.file("mixed.pfw.gz"),
                                        mixed_fixture(false));
        auto out = run_event_count_capture(
            binary, {dftu_utils_test::cli_arg(dir.path())});
        CHECK(parse_event_count(out) == DFTRACER_UTILS_FIXTURE_EVENTS);
        CHECK(!dir_has_dftindex(dir.path()));
    }

    TEST_CASE("a file with no gzip start that holds records is counted") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");

        dftu_utils_test::OneTrace one(10);
        dftu_utils_test::ScopedTestDir dir("event_count_no_magic");
        dstd::Path file = dir.file("odd.pfw.gz");
        dstd::String text = "[\n";
        int expected = 10;
        SUBCASE("plain text named .pfw.gz") {
            text += event_line(1, "X") + "\n" + event_line(2, "X") + "\n";
            expected = 12;
        }
        SUBCASE("plain text named .pfw") {
            file = dir.file("odd.pfw");
            text += event_line(1, "X") + "\n";
            expected = 11;
        }
        SUBCASE("only metadata") {
            for (int i = 0; i < 3; ++i) text += event_line(i, "M") + "\n";
        }
        SUBCASE("a first line that is not whole yet") {
            text = event_line(1, "X").substr(0, 20);
        }
        SUBCASE("a first line after spaces that is not whole yet") {
            text = "\n  " + event_line(1, "X").substr(0, 20);
        }
        SUBCASE("only a bracket") {}
        SUBCASE("no bytes") { text.clear(); }
        SUBCASE("zeros around gzip members") {
            const auto member = dstd::fs::read_file(one.trace);
            REQUIRE(member.has_value());
            const dstd::String zeros(700, '\0');
            text = zeros + *member + zeros + *member + zeros;
            expected = 30;
        }
        REQUIRE(dstd::fs::write_file(file, text).has_value());

        for (int run = 0; run < 2; ++run) {
            CAPTURE(run);
            const auto out = dftu_utils_test::run_tool_result(
                binary, {one.trace, dftu_utils_test::cli_arg(file)});
            CAPTURE(out.text);
            CHECK(out.exit_code == 0);
            CHECK(parse_event_count(out.text) == expected);
        }
    }

    TEST_CASE("zeros before the first member do not change the count") {
        auto binary = find_event_count_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_event_count");
        dftu_utils_test::ScopedTestDir dir("event_count_zeros");
        const dstd::Path gz = dir.file("t.pfw.gz");
        REQUIRE(!dftu_utils_test::write_gz_trace(
                     gz, "[\n" + event_line(1, "M") + "\n" +
                             event_line(2, "X") + "\n" + event_line(3, "X") +
                             "\n")
                     .empty());
        const auto bytes = dstd::fs::read_file(gz);
        REQUIRE(bytes.has_value());
        for (const std::size_t zeros : {0u, 20u, 200'000u}) {
            CAPTURE(zeros);
            REQUIRE(dstd::fs::write_file(gz, dstd::String(zeros, '\0') + *bytes)
                        .has_value());
            const auto out = run_event_count_capture(
                binary, {dftu_utils_test::cli_arg(dir.path())});
            CHECK_MESSAGE(out.starts_with("2\n"), out);
        }
    }

    TEST_CASE("multi-member gzip counts every member") {
        auto binary = find_event_count_binary();
        auto index_binary = find_index_binary();
        if (binary.empty() || index_binary.empty()) {
            MESSAGE("dftracer binaries not found, skipping.");
            return;
        }

        dftu_utils_test::ScopedTestDir dir("event_count_members");
        constexpr int EVENTS = 300;
        const dstd::String plain =
            dftu_utils_test::cli_arg(dir.file("plain.txt"));
        {
            dftu_utils_test::FileOut ofs(plain);
            ofs << "[\n";
            for (int i = 1; i <= EVENTS; ++i) ofs << event_line(i, "X") << "\n";
        }
        const dstd::String gz =
            dftu_utils_test::cli_arg(dir.file("members.pfw.gz"));
        REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(plain, gz,
                                                                   4096));
        dstd::fs::remove(plain).discard();
        const dstd::String idx_dir = dftu_utils_test::cli_arg(dir.file("idx"));

        auto cold = run_event_count_capture(
            binary,
            {dftu_utils_test::cli_arg(dir.path()), "--index-dir", idx_dir});
        CHECK(parse_event_count(cold) == EVENTS);

        int exit_code = -1;
        dftu_utils_test::run_process_capture(
            index_binary,
            dftu_utils_test::span_of<dstd::String>(
                {dftu_utils_test::cli_arg(dir.path()), "--index-dir", idx_dir}),
            false, &exit_code);
        REQUIRE(exit_code == 0);
        auto warm = run_event_count_capture(
            binary,
            {dftu_utils_test::cli_arg(dir.path()), "--index-dir", idx_dir});
        CHECK(parse_event_count(warm) == EVENTS);
    }
}
