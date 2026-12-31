// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/files.h>
#include <artifact/partitions.h>
#include <binaries/cli_tool.h>
#include <binaries/json_root.h>
#include <binaries/temp_dir.h>
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/writer/output_writer.h>
#include <dftracer/utils/trace/writer/sink_plan.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unix_process.h>

#ifndef _WIN32
#include <fcntl.h>
#include <poll.h>
#endif

#include <algorithm>
#include <cstdint>
#include <cstdlib>

using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using dftu_utils_test::Capture;
using dftu_utils_test::has;
using dftu_utils_test::JsonRoot;
using dftu_utils_test::ProcessResult;
using dftu_utils_test::read_text;

namespace {

dstd::String tool() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_ARTIFACT_PATH",
                                                "dftracer_artifact");
}

dstd::Vector<dstd::String> lines_of(dstd::StringView text) {
    dstd::Vector<dstd::String> out;
    dftu_utils_test::LineStream lines(text);
    for (dstd::String line; lines.next(line);) out.push_back(line);
    return out;
}

/// A folder with the artifact `run.dfa`, which is not there yet.
struct ArtifactCase {
    dftu_utils_test::TempDir dir{"dfa_cli"};
    dstd::String dfa = dir.file("run.dfa");

    ProcessResult run(dstd::Vector<dstd::String> args, Capture capture) const {
        return dftu_utils_test::run_tool_result(tool(), args, capture);
    }

    /// Runs a command that must succeed, and gives its stdout.
    dstd::String good(dstd::Vector<dstd::String> args) const {
        const ProcessResult result = run(args, Capture::Stdout);
        CAPTURE(result.text);
        CHECK(result.exit_code == 0);
        return result.text;
    }

    /// The command fails with `text` on stderr and nothing on stdout.
    void refused(dstd::Vector<dstd::String> args, dstd::StringView text) const {
        const ProcessResult err = run(args, Capture::Stderr);
        CAPTURE(text);
        CAPTURE(err.text);
        CHECK(err.exit_code == 1);
        CHECK(has(err.text, text));
        CHECK(run(args, Capture::Stdout).text.empty());
    }

    dstd::String write(dstd::StringView name, dstd::StringView text) const {
        const dstd::String path = dir.file(name);
        require_ok(dstd::fs::write_file(path, text), "write_file");
        return path;
    }

    dstd::Vector<dstd::String> files() const {
        return others_in(dir.path(), {});
    }

    /// The one item of `list --json` with the name `name`.
    JsonRoot item(dstd::StringView name) const {
        for (const dstd::String& line : lines_of(good({"list", dfa, "--json"})))
            if (has(line, dstd::fmt<R"("name":"{}")">(name)))
                return JsonRoot(line);
        REQUIRE_MESSAGE(false, "the item is not in the list");
        return JsonRoot("{}");
    }
};

dstd::StringView text_at(const JsonRoot& json, dstd::StringView key) {
    return json.root[key].get_string().value_unsafe();
}

std::uint64_t number_at(const JsonRoot& json, dstd::StringView key) {
    return json.root[key].get_uint64().value_unsafe();
}

/// The two rows 1 and 2 of `v` as a dftu.table file.
dstd::String table_file(const ArtifactCase& c) {
    const dstd::String path = c.dir.file("rows.pfw.gz");
    auto plan = trace::writer::output_sink_plan(
        dataframe::lazy(one("v", numbers_column({1, 2}))),
        trace::writer::OutputRows::Records, dstd::Path(path), {});
    require_ok(plan, "output_sink_plan");
    require_ok(collect(*plan), "collect");
    return path;
}

#ifndef _WIN32
/// Runs the tool with `out` as its stdout.
pid_t run_with_stdout(dstd::Vector<dstd::String> args, int out) {
    const dstd::String binary = tool();
    dftu_utils_test::set_test_library_path(binary);
    dstd::Vector<const char*> argv = {binary.c_str()};
    for (const dstd::String& a : args) argv.push_back(a.c_str());
    argv.push_back(nullptr);
    const pid_t child = ::fork();
    if (child == 0) {
        ::dup2(out, STDOUT_FILENO);
        ::execv(binary.c_str(), const_cast<char* const*>(argv.data()));
        ::_exit(127);
    }
    REQUIRE(child > 0);
    return child;
}
#endif

}  // namespace

TEST_CASE("a note comes back as the text that was saved") {
    const ArtifactCase c;
    CHECK(c.good({"save", c.dfa, "why", "--text", "Rank 7 was slow"}).empty());
    CHECK(c.good({"read", c.dfa, "why"}) == "Rank 7 was slow");
    CHECK(c.good({"save", c.dfa, "why", "--text", ""}).empty());
    CHECK(c.good({"read", c.dfa, "why"}).empty());
    CHECK(text_at(c.item("why"), "kind") == "note");
}

TEST_CASE("a file is saved as it is, with the type of its extension") {
    const ArtifactCase c;
    const struct {
        const char* file;
        const char* type;
    } cases[] = {{"a.png", "image/png"},
                 {"a.JPG", "image/jpeg"},
                 {"a.svg", "image/svg+xml"},
                 {"a.pdf", "application/pdf"},
                 {"a.html", "text/html"},
                 {"a.json", "application/json"},
                 {"a.csv", "text/csv"},
                 {"a.txt", "text/plain"},
                 {"a.gz", "application/gzip"},
                 {"a.xyz", nullptr},
                 {"none", nullptr}};
    const dstd::String bytes("\x89PNG\0\n\xff", 7);
    for (const auto& [name, type] : cases) {
        CAPTURE(name);
        c.good({"save", c.dfa, "plot", c.write(name, bytes)});
        CHECK(text_at(c.item("plot"), "media_type") ==
              (type == nullptr ? "application/octet-stream" : type));
    }
    c.good({"save", c.dfa, "plot", c.write("a.png", bytes), "--media-type",
            "image/webp"});
    const JsonRoot item = c.item("plot");
    CHECK(text_at(item, "media_type") == "image/webp");
    CHECK(text_at(item, "kind") == "blob");
    CHECK(item.root["rows"].is_null());

    CHECK(c.good({"read", c.dfa, "plot"}) == bytes);
    const dstd::Vector<dstd::String> before = c.files();
    const dstd::String out = c.dir.file("a.png");
    c.good({"read", c.dfa, "plot", "-o", out});
    CHECK(read_text(out) == bytes);
    CHECK(c.files() == before);
}

TEST_CASE("a table prints its rows as JSON lines") {
    const ArtifactCase c;
    save(c.dfa, "events", numbers(7, 5000));
    const dstd::String all = c.good({"read", c.dfa, "events"});
    const auto lines = lines_of(all);
    REQUIRE(lines.size() == 5000);
    CHECK(lines[0] == R"({"id":7,"s":"v7"})");
    CHECK(lines[4999] == R"({"id":5006,"s":"v5006"})");
    CHECK(c.good({"read", c.dfa, "events", "--limit", "2"}) ==
          "{\"id\":7,\"s\":\"v7\"}\n{\"id\":8,\"s\":\"v8\"}\n");
    CHECK(c.good({"read", c.dfa, "events", "--limit", "0"}) == all);
    const dstd::String out = c.dir.file("rows.jsonl");
    c.good({"read", c.dfa, "events", "-o", out});
    CHECK(read_text(out) == all);
}

TEST_CASE("a table with no columns prints a line for each row") {
    const ArtifactCase c;
    RawTable raw;
    raw.directory.parts = {16'384, 9};
    write_bytes(dstd::Path(c.dfa), raw.file(0));
    const auto lines = lines_of(c.good({"read", c.dfa, "t"}));
    REQUIRE(lines.size() == 16'393);
    CHECK(lines[0] == "{}");
    CHECK(lines.back() == "{}");
    CHECK(c.good({"read", c.dfa, "t", "--limit", "2"}) == "{}\n{}\n");
}

TEST_CASE("--table saves the rows of a trace") {
    const ArtifactCase c;
    const dstd::Path trace = dftu_utils_test::write_gz_trace(
        c.dir.file("t.pfw.gz"),
        "[\n"
        R"({"id":1,"pid":1,"tid":1,"name":"read","cat":"POSIX","ph":1,"ts":10,"dur":5,"args":{"ret":64}})"
        "\n"
        R"({"id":2,"pid":1,"tid":1,"name":"open","cat":"POSIX","ph":1,"ts":20,"dur":5,"args":{"fname":"/a"}})"
        "\n]\n");
    const dstd::String trace_arg = dftu_utils_test::cli_arg(trace);
    {
        const dftu_utils_test::ScopedEnv stage("DFTRACER_UTILS_INDEX_STAGE",
                                               "never");
        const dstd::String no_folder = c.write(".dftindex", "x");
        c.refused({"save", c.dfa, "events", trace_arg, "--table"},
                  "failed to index");
        dstd::fs::remove(no_folder).discard();
    }
    const dstd::String index_dir = c.dir.file("indexes");
    c.good({"save", c.dfa, "events", trace_arg, "--table", "--index-dir",
            index_dir});
    CHECK(dstd::fs::exists(dstd::Path(index_dir)).value_or(false));
    CHECK_FALSE(
        dstd::fs::exists(dstd::Path(c.dir.file(".dftindex"))).value_or(true));
    c.good({"save", c.dfa, "events", trace_arg, "--table"});
    const auto lines = lines_of(c.good({"read", c.dfa, "events"}));
    REQUIRE(lines.size() == 2);
    CHECK(has(lines[0], R"("name":"read")"));
    CHECK(has(lines[1], R"("name":"open")"));

    trace::views::register_trace_reader();
    auto whole = collect(dataframe::LazyFrame::scan_file(trace));
    require_ok(whole, "collect");
    auto saved = load(c.dfa, "events");
    require_ok(saved, "load");
    auto want = whole->names;
    auto got = saved->names;
    std::sort(want.begin(), want.end());
    std::sort(got.begin(), got.end());
    CHECK(got == want);
}

TEST_CASE("--table saves the rows of a table file") {
    const ArtifactCase c;
    c.good({"save", c.dfa, "t", table_file(c), "--table"});
    CHECK(c.good({"read", c.dfa, "t"}) == "{\"v\":1}\n{\"v\":2}\n");
}

TEST_CASE("partitions make one table when all are there") {
    const ArtifactCase c;
    const dstd::String rows = table_file(c);
    c.good({"save", c.dfa, "t", rows, "--table", "--partition", "1",
            "--num-partitions", "2"});
    c.refused({"read", c.dfa, "t"}, "misses 1 of its 2 partitions: 0");
    CHECK(has(c.good({"list", c.dfa}), "1/2"));
    CHECK(number_at(c.item("t"), "partitions") == 1);
    CHECK(number_at(c.item("t"), "num_partitions") == 2);

    const dstd::String out = c.write("out", "old");
    const dstd::Vector<dstd::String> before = c.files();
    c.refused({"read", c.dfa, "t", "-o", out}, "misses 1");
    CHECK(read_text(out) == "old");
    CHECK(c.files() == before);

    c.good({"save", c.dfa, "t", rows, "--table", "--partition", "0",
            "--num-partitions", "2"});
    CHECK(c.good({"read", c.dfa, "t"}) ==
          "{\"v\":1}\n{\"v\":2}\n{\"v\":1}\n{\"v\":2}\n");
    c.refused({"save", c.dfa, "t", rows, "--table", "--partition", "2",
               "--num-partitions", "2"},
              "partition");
}

TEST_CASE("list shows each item") {
    const ArtifactCase c;
    save(c.dfa, "events", numbers(0, 3));
    c.good({"save", c.dfa, "plot", c.write("a.png", "12345"), "--media-type",
            "a\x1b[31m"});
    const auto lines = lines_of(c.good({"list", c.dfa}));
    REQUIRE(lines.size() == 3);
    CHECK(has(lines[0], "name"));
    CHECK(has(lines[0], "media type"));
    CHECK(has(lines[1], "events"));
    CHECK(has(lines[1], "table"));
    CHECK(has(lines[2], "a\\u001b[31m"));
    CHECK(lines[0].find("created") == lines[1].find("20"));
    CHECK(lines[0].find("created") == lines[2].find("20"));

    const JsonRoot table = c.item("events");
    CHECK(number_at(table, "rows") == 3);
    CHECK(number_at(table, "columns") == 2);
    CHECK(number_at(table, "size") > 0);
    CHECK(table.root["partitions"].is_null());
    CHECK(table.root["num_partitions"].is_null());
    CHECK(table.root["media_type"].is_null());
    CHECK(text_at(table, "created").size() ==
          sizeof "2026-01-01T00:00:00Z" - 1);

    auto writer = artifact::Writer::open(c.dfa);
    require_ok(writer, "open");
    require_ok(writer->add_table("events", numbers(0, 3),
                                 {.meta = R"({"media_type":"text/csv"})"}),
               "add_table");
    require_ok(writer->commit(), "commit");
    CHECK(c.item("events").root["media_type"].is_null());

    c.good({"remove", c.dfa, "events"});
    c.good({"remove", c.dfa, "plot"});
    CHECK(c.good({"list", c.dfa}) == "no items\n");
    CHECK(c.good({"list", c.dfa, "--json"}).empty());
}

TEST_CASE("remove takes the item out and compact gives its bytes back") {
    const ArtifactCase c;
    c.good({"save", c.dfa, "why", "--text", "slow"});
    save(c.dfa, "events", rows_of(1, LARGE));
    CHECK(c.good({"remove", c.dfa, "events"}).empty());
    c.refused({"read", c.dfa, "events"}, "the file has no item 'events'");
    c.refused({"remove", c.dfa, "events"}, "the file has no item 'events'");
    const auto before = dstd::fs::stat(c.dfa)->size;
    CHECK(c.good({"compact", c.dfa}).empty());
    CHECK(dstd::fs::stat(c.dfa)->size < before / 2);
    CHECK(c.good({"read", c.dfa, "why"}) == "slow");
}

TEST_CASE("verify names a damaged item and exits with 1") {
    const ArtifactCase c;
    save(c.dfa, "events", numbers(7, 5000));
    c.good({"save", c.dfa, "why", "--text", "Rank 7 was slow"});
    const dstd::String good = c.good({"verify", c.dfa});
    CHECK(has(good, "events: ok\nwhy: ok\n"));
    CHECK(has(good, "ok, 2 items checked"));

    dstd::String bytes = read_text(c.dfa);
    const std::size_t at = bytes.find("Rank 7");
    REQUIRE(at != dstd::String::npos);
    bytes[at] ^= 1;
    c.write("run.dfa", bytes);
    const ProcessResult bad = c.run({"verify", c.dfa}, Capture::Stdout);
    CAPTURE(bad.text);
    CHECK(bad.exit_code == 1);
    CHECK(has(bad.text, "events: ok\nwhy: damaged\n  "));
    CHECK(has(bad.text, "damaged, 2 items checked"));
}

TEST_CASE("a file that is not there or no artifact is an error") {
    const ArtifactCase c;
    const dstd::String nope = c.dir.file("nope");
    for (const char* command : {"list", "compact", "verify"})
        c.refused({command, nope}, "nope");
    c.refused({"read", nope, "x"}, "nope");
    c.refused({"remove", nope, "x"}, "x");
    c.refused({"save", c.dfa, "x", nope}, "No such file");
    c.refused({"save", c.dfa, "x", nope, "--table"}, "nope");
    c.refused({"save", c.dfa, "x", dftu_utils_test::cli_arg(c.dir.path())},
              "not a file");
    c.refused({"list", c.write("text", "hello")}, "no artifact file");
    CHECK(c.files() == dstd::Vector<dstd::String>{"text"});
}

TEST_CASE("a wrong call says what to do") {
    const ArtifactCase c;
    const dstd::String file = c.write("a.png", "x");
    c.refused({}, "Give a command");
    c.refused({"show", c.dfa}, "Unknown command 'show'");
    c.refused({"list"}, "list FILE");
    c.refused({"read", c.dfa}, "read FILE NAME");
    c.refused({"remove", c.dfa, "a", "b"}, "remove FILE NAME");
    c.refused({"save", c.dfa, "x"}, "give --text or a file");
    c.refused({"save", c.dfa, "x", file, "--text", "y"}, "--text");
    c.refused({"save", c.dfa, "x", "--table", "--text", "y"}, "--text");
    c.refused({"save", c.dfa, "x", "--table"}, "--table needs a file");
    c.refused({"save", c.dfa, "x", "--text", "y", "--media-type", "a/b"},
              "--media-type");
    c.refused({"save", c.dfa, "x", file, "--table", "--media-type", "a/b"},
              "--media-type");
    c.refused({"save", c.dfa, "x", file, "--media-type", ""}, "is empty");
    c.refused({"save", c.dfa, "x", file, "--partition", "0"}, "add --table");
    c.refused({"save", c.dfa, "x", file, "--index-dir", "i"}, "add --table");
    c.refused({"save", c.dfa, "x", file, "--table", "--num-partitions", "2"},
              "needs --partition");
    c.refused({"save", c.dfa, "x", file, "--table", "--partition", "-1"},
              "Invalid number for --partition: '-1'");
    c.refused({"list", c.dfa, "--limit", "2"}, "--limit is for read");
    c.refused({"list", c.dfa, "--limit", "0"}, "--limit is for read");
    c.refused({"read", c.dfa, "x", "--limit", "all"},
              "Invalid number for --limit: 'all'");
    c.refused({"list", c.dfa, "--text", "x"}, "--text is for save");
    c.refused({"read", c.dfa, "x", "--json"}, "--json is for list");
    c.refused({"read", c.dfa, "x", "-o", ""}, "-o is empty");
    CHECK(c.files() == dstd::Vector<dstd::String>{"a.png"});

    c.good({"save", c.dfa, "why", "--text", "slow"});
    c.refused({"read", c.dfa, "why", "--limit", "1"}, "'why' is a note");
    c.refused({"read", c.dfa, "why", "--limit", "0"}, "'why' is a note");
    c.refused({"read", c.dfa, "why", "-o", c.dfa}, "the artifact itself");
    c.refused(
        {"read", c.dfa, "why", "-o", dftu_utils_test::cli_arg(c.dir.path())},
        "not a file");
    CHECK(c.good({"read", c.dfa, "why"}) == "slow");
}

TEST_CASE("the help names each command that is there") {
    const ArtifactCase c;
    const dstd::String help = c.good({"--help"});
    dftu_utils_test::check_all(
        help,
        {"list FILE", "read FILE NAME", "save FILE NAME", "remove FILE NAME",
         "compact FILE", "verify FILE", "--partition"});
}

TEST_CASE("a file that the memory cannot hold twice is refused") {
    const ArtifactCase c;
    const dstd::String file = c.write("a.png", dstd::String(3000, 'x'));
    c.refused({"save", c.dfa, "x", file, "--memory-budget", "5000"},
              "--memory-budget");
    c.good({"save", c.dfa, "x", file, "--memory-budget", "6000"});
}

#ifndef _WIN32  // where test_cli_output has the pipe and the console
TEST_CASE("a reader that goes away ends the rows without an error") {
    const ArtifactCase c;
    save(c.dfa, "events", numbers(0, 50'000));
    int out[2];
    REQUIRE(::pipe(out) == 0);
    const dstd::String errors = c.dir.file("errors");
    const pid_t child = start_child([&] {
        ::close(out[0]);
        const int err = ::open(errors.c_str(), O_CREAT | O_WRONLY, 0600);
        ::dup2(err, STDERR_FILENO);
        return code_of(run_with_stdout({"read", c.dfa, "events"}, out[1]));
    });
    ::close(out[1]);
    char some[16];
    CHECK(::read(out[0], some, sizeof some) == sizeof some);
    ::close(out[0]);
    CHECK(code_of(child) == 0);
    CHECK_FALSE(has(read_text(errors), "ERROR"));
}

TEST_CASE("a terminal gets text and no bytes of a blob") {
    const ArtifactCase c;
    c.good({"save", c.dfa, "plot", c.write("a.png", "x")});
    c.good({"save", c.dfa, "why", "--text", "slow"});
    const int terminal = ::posix_openpt(O_RDWR | O_NOCTTY);
    REQUIRE(terminal >= 0);
    REQUIRE(::grantpt(terminal) == 0);
    REQUIRE(::unlockpt(terminal) == 0);
    const int screen = ::open(::ptsname(terminal), O_RDWR | O_NOCTTY);
    REQUIRE(screen >= 0);
    CHECK(code_of(run_with_stdout({"read", c.dfa, "plot"}, screen)) == 1);
    CHECK(code_of(run_with_stdout({"read", c.dfa, "why"}, screen)) == 0);
    pollfd ready{terminal, POLLIN, 0};
    REQUIRE(::poll(&ready, 1, 60000) == 1);
    char seen[16] = {};
    CHECK(::read(terminal, seen, sizeof seen - 1) == 4);
    CHECK(dstd::StringView(seen) == "slow");
    ::close(screen);
    ::close(terminal);
}
#endif
