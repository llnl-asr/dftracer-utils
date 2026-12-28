// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

#include <sstream>

using namespace dftracer::utils;

namespace {

constexpr int EVENTS_PER_FILE = 20;

dstd::String trace(int file) {
    dftu_utils_test::TextOut out;
    out << "[\n";
    for (int i = 0; i < EVENTS_PER_FILE; ++i)
        out << R"({"id":)" << i << R"(,"name":"read","cat":"POSIX","pid":)"
            << file + 1 << R"(,"tid":1,"ph":1,"ts":)" << 1000 + i * 10
            << R"(,"dur":3,"args":{"fname":"/data/f)" << file << R"("}})"
            << "\n";
    out << "]\n";
    return out.str();
}

dstd::Set<dstd::String> files_under(dstd::StringView dir) {
    dstd::Set<dstd::String> out;
    for (const auto& e : dftu_utils_test::walk_dir(dir))
        if ((e.kind == dstd::fs::FileKind::File))
            out.insert(dstd::String(e.path.str()));
    return out;
}

dstd::String tool(dstd::CStringView env, dstd::String name) {
    const dstd::String path =
        dftu_utils_test::find_binary_by_name(env.c_str(), name);
    REQUIRE_MESSAGE(!path.empty(), name << " not found");
    dftu_utils_test::set_test_library_path(path);
    return path;
}

int run(dstd::String binary, dstd::Vector<dstd::String> args,
        dstd::String* out = nullptr) {
    int rc = -1;
    const auto text =
        dftu_utils_test::run_process_capture(binary, args, true, &rc);
    if (out) *out = text;
    if (rc != 0) MESSAGE(binary << " said: " << text);
    return rc;
}

// Runs the tool `name` over `in`, its index under `idx`.
int run_indexed(dstd::CStringView var, dstd::String name, dstd::PathView in,
                dstd::PathView idx, dstd::String* out = nullptr) {
    return run(tool(var, name),
               {dstd::String(in.str()), "--index-dir", dstd::String(idx.str())},
               out);
}

}  // namespace

TEST_SUITE("NestedInputs") {
    // ctest runs this case, the first one, apart from the others.
    TEST_CASE("a count stops at a file that an index refuses, in each run") {
        SUBCASE("dftracer_event_count") {
            dftu_utils_test::check_stops_at_refused_file(
                tool("DFTRACER_UTILS_EVENT_COUNT_PATH", "dftracer_event_count"),
                {}, "(?:^|\n)([0-9]+)\n");
        }
        const dstd::CStringView view_total = "\"count\":([0-9]+)";
        SUBCASE("dftracer_view") {
            dftu_utils_test::check_stops_at_refused_file(
                tool("DFTRACER_UTILS_VIEW_PATH", "dftracer_view"),
                {"--group-by", "hhash"}, view_total);
        }
        SUBCASE("dftracer_view --index-records") {
            dftu_utils_test::check_stops_at_refused_file(
                tool("DFTRACER_UTILS_VIEW_PATH", "dftracer_view"),
                {"--group-by", "hhash", "--index-records"}, view_total);
        }
    }

    TEST_CASE(
        "every tool reads the traces in the subfolders of -d and "
        "writes nothing beside them") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path in = env.dir() / "in";
        const dstd::Path work = env.dir() / "work";
        const dstd::Vector<dstd::String> dirs = {
            dstd::String((in / "a").str()),
            dstd::String((in / "a" / "b").str()),
            dstd::String((in / "c" / "d" / "e").str())};
        for (std::size_t i = 0; i < dirs.size(); ++i) {
            REQUIRE(dstd::fs::create_directories(dirs[i]).has_value());
            dftu_utils_test::write_gz_trace(
                dstd::PathView(dirs[i]) /
                    (dstd::String("t") + dstd::to_string(i) + ".pfw.gz"),
                trace(static_cast<int>(i)));
        }
        REQUIRE(dstd::fs::create_directories(work).has_value());
        const auto inputs = files_under(in.str());
        REQUIRE(inputs.size() == dirs.size());
        const dstd::String total =
            dstd::to_string(EVENTS_PER_FILE * static_cast<int>(dirs.size()));

        dstd::String out;
        SUBCASE("dftracer_index") {
            CHECK(run_indexed("DFTRACER_UTILS_INDEX_PATH", "dftracer_index", in,
                              work / "idx") == 0);
        }
        SUBCASE("dftracer_event_count") {
            CHECK(run_indexed("DFTRACER_UTILS_EVENT_COUNT_PATH",
                              "dftracer_event_count", in, work / "idx",
                              &out) == 0);
            CHECK(out.find(total) != dstd::String::npos);
        }
        SUBCASE("dftracer_info") {
            CHECK(run_indexed("DFTRACER_UTILS_INFO_PATH", "dftracer_info", in,
                              work / "idx", &out) == 0);
            CHECK(out.find("Total Files:        " +
                           dstd::to_string(dirs.size())) != dstd::String::npos);
            CHECK(out.find("Valid Events:       " + total) !=
                  dstd::String::npos);
        }
        SUBCASE("dftracer_stats") {
            CHECK(run_indexed("DFTRACER_UTILS_STATS_PATH", "dftracer_stats", in,
                              work / "idx") == 0);
        }
        SUBCASE("dftracer_split") {
            CHECK(run(tool("DFTRACER_UTILS_SPLIT_PATH", "dftracer_split"),
                      {dstd::String(in.str()), "-o",
                       dstd::String((work / "split").str()), "--verify"}) == 0);
            CHECK_FALSE(files_under((work / "split").str()).empty());
        }
        SUBCASE("dftracer_comparator") {
            CHECK(
                run(tool("DFTRACER_UTILS_COMPARATOR_PATH",
                         "dftracer_comparator"),
                    {"--baseline", dstd::String(in.str()), "--variant",
                     dstd::String(in.str()), "--baseline-index-dir",
                     dstd::String((work / "idx").str()), "--variant-index-dir",
                     dstd::String((work / "idx").str())}) == 0);
        }
        SUBCASE("dftracer_replay") {
            CHECK(run(tool("DFTRACER_UTILS_REPLAY_PATH", "dftracer_replay"),
                      {"--dry-run", "--dftracer-mode", "--no-sleep",
                       dstd::String(in.str())},
                      &out) == 0);
        }
        CHECK(files_under(in.str()) == inputs);
    }

    TEST_CASE("a tool reads its folder and its files, each file once") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path in = env.dir() / "in";
        const dstd::Path a = in / "a.pfw.gz";
        const dstd::Path b = env.dir() / "b.pfw.gz";
        const dstd::Path link = env.dir() / "link.pfw.gz";
        const dstd::Path dotted = in / ".." / "b.pfw.gz";
        REQUIRE(dstd::fs::create_directories(in).has_value());
        dftu_utils_test::write_gz_trace(a, trace(0));
        dftu_utils_test::write_gz_trace(b, trace(1));
        REQUIRE(dstd::fs::create_symlink(a.view(), link.view()).has_value());

        // `texts` gives what the output holds for so many files and events.
        dstd::String binary;
        dstd::Vector<dstd::String> extra;
        dstd::Vector<dstd::String> (*texts)(int, int) = nullptr;
        SUBCASE("dftracer_event_count") {
            binary =
                tool("DFTRACER_UTILS_EVENT_COUNT_PATH", "dftracer_event_count");
            texts = [](int, int events) -> dstd::Vector<dstd::String> {
                return {dstd::fmt<"\n{}\n">(events)};
            };
        }
        SUBCASE("dftracer_info") {
            binary = tool("DFTRACER_UTILS_INFO_PATH", "dftracer_info");
            texts = [](int files, int events) -> dstd::Vector<dstd::String> {
                return {dstd::fmt<"Total Files:        {}\n">(files),
                        dstd::fmt<"Valid Events:       {}\n">(events)};
            };
        }
        SUBCASE("dftracer_stats") {
            binary = tool("DFTRACER_UTILS_STATS_PATH", "dftracer_stats");
            texts = [](int files, int events) -> dstd::Vector<dstd::String> {
                return {dstd::fmt<"Consolidated ({} files">(files),
                        dstd::fmt<"Events Scanned: {}\n">(events)};
            };
        }
        SUBCASE("dftracer_validate") {
            binary = tool("DFTRACER_UTILS_VALIDATE_PATH", "dftracer_validate");
            texts = [](int files, int events) -> dstd::Vector<dstd::String> {
                return {
                    dstd::fmt<"{} passed, 0 failed, {} lines">(files, events)};
            };
        }
        SUBCASE("dftracer_view") {
            binary = tool("DFTRACER_UTILS_VIEW_PATH", "dftracer_view");
            extra = {"-q", "dur >= 0"};
            texts = [](int files, int events) -> dstd::Vector<dstd::String> {
                return {dstd::fmt<"Files: {} |">(files),
                        dstd::fmt<"Events/rows: {} ">(events)};
            };
        }
        SUBCASE("dftracer_replay") {
            binary = tool("DFTRACER_UTILS_REPLAY_PATH", "dftracer_replay");
            extra = {"--dry-run", "--no-sleep", "--dftracer-mode"};
            texts = [](int files, int events) -> dstd::Vector<dstd::String> {
                return {dstd::fmt<"Found {} trace file(s)">(files),
                        dstd::fmt<"Total events: {}\n">(events)};
            };
        }
        if (binary.empty()) return;

        struct Shape {
            dstd::StringView name;
            dstd::Vector<dstd::Path> inputs;
            int files;
        };
        const Shape shapes[] = {
            {"a folder and a file", {in, b}, 2},
            {"a file and a folder", {b, in}, 2},
            {"one file twice", {b, b}, 1},
            {"one file by two spellings", {b, dotted}, 1},
            {"a folder and a file in it", {in, a}, 1},
            {"a folder and a link to a file in it", {in, link}, 1},
        };
        for (const Shape& shape : shapes) {
            CAPTURE(shape.name);
            dstd::Vector<dstd::String> args;
            for (const auto& input : shape.inputs)
                args.push_back(dftu_utils_test::cli_arg(input));
            args.insert(args.end(), extra.begin(), extra.end());
            dstd::String out;
            CHECK(run(binary, args, &out) == 0);
            out.insert(0, "\n");
            CAPTURE(out);
            dftu_utils_test::check_all(
                out, texts(shape.files, shape.files * EVENTS_PER_FILE));
        }
    }
}
