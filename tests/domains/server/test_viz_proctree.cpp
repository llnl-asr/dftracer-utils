// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <domains/server/viz_serve.h>
#include <simdjson.h>

#include <cstdint>
#include <initializer_list>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;
using namespace dftracer::utils::domains::server::viz_test;

namespace {

dstd::String call(dstd::StringView name, dstd::StringView cat, int pid, int ts,
                  dstd::StringView args) {
    return dstd::fmt<
        "{\"name\":\"{}\",\"cat\":\"{}\",\"pid\":{},\"tid\":{},\"ts\":{},"
        "\"dur\":5,\"ph\":1,\"args\":{ {} }}\n">(name, cat, pid, pid, ts, args);
}

dstd::String run(int pid, int ts) { return call("work", "app", pid, ts, ""); }

dstd::String metadata(dstd::StringView name, int pid, dstd::StringView key,
                      dstd::StringView value) {
    return dstd::fmt<
        "{\"name\":\"{}\",\"cat\":\"dftracer\",\"pid\":{},\"tid\":{},"
        "\"ph\":4,\"args\":{\"name\":\"{}\",\"value\":\"{}\"}}\n">(
        name, pid, pid, key, value);
}

struct Node {
    std::int64_t parent = 0;
    std::uint64_t spawn_ts = 0;
    std::uint64_t first_ts = 0;
    std::uint64_t bytes = 0;
    std::uint64_t io_ops = 0;
    double io_busy = 0;
    dstd::String host;
    dstd::String rank;
};
using Tree = dstd::Map<std::int64_t, Node>;

Tree parse_tree(dstd::StringView body) {
    simdjson::dom::parser parser;
    simdjson::dom::element root;
    REQUIRE(parser.parse(simdjson::padded_string(body)).get(root) ==
            simdjson::SUCCESS);
    simdjson::dom::array nodes;
    REQUIRE(root["nodes"].get(nodes) == simdjson::SUCCESS);
    Tree out;
    for (const simdjson::dom::element n : nodes) {
        std::int64_t pid = 0;
        REQUIRE(n["pid"].get(pid) == simdjson::SUCCESS);
        CHECK(!out.contains(pid));
        Node& node = out[pid];
        REQUIRE(n["parent"].get(node.parent) == simdjson::SUCCESS);
        REQUIRE(n["spawn_ts"].get(node.spawn_ts) == simdjson::SUCCESS);
        REQUIRE(n["first_ts"].get(node.first_ts) == simdjson::SUCCESS);
        REQUIRE(n["bytes"].get(node.bytes) == simdjson::SUCCESS);
        REQUIRE(n["io_ops"].get(node.io_ops) == simdjson::SUCCESS);
        REQUIRE(n["io_busy"].get(node.io_busy) == simdjson::SUCCESS);
        dstd::StringView text;
        REQUIRE(n["host"].get(text) == simdjson::SUCCESS);
        node.host = text;
        if (n["rank"].get(text) == simdjson::SUCCESS) node.rank = text;
    }
    return out;
}

// The tree of the one-file trace of `parts`. The answer for the folder comes
// from the summary and the one for the file from a scan, and they must agree.
Tree tree_of(std::initializer_list<dstd::String> parts,
             dstd::StringView params = "ts_normalize=0") {
    dstd::String content = "[\n";
    for (const auto& part : parts) content += part;
    content += "]\n";
    const auto s = serve("viz_proctree", content);
    const auto folder = get(*s, dstd::fmt<"/api/viz/proctree?{}">(params));
    const auto file = get(*s, dstd::fmt<"/api/viz/proctree?{}&file={}">(
                                  params, s->dir.path() / "trace.pfw.gz"));
    CHECK(folder == file);
    return parse_tree(folder);
}

}  // namespace

TEST_CASE("a process hangs under the one whose fork returned it") {
    const auto t = tree_of({run(10, 1000), run(20, 2001), run(30, 3001),
                            call("fork", "POSIX", 10, 2000, R"("ret":20)"),
                            // The nearest fork before 30 is one of 20.
                            call("clone", "POSIX", 10, 2500, R"("ret":30)"),
                            call("fork", "POSIX", 20, 2900, R"("ret":77)")});
    REQUIRE(t.size() == 3);
    CHECK(t.at(10).parent == -1);
    CHECK(t.at(10).spawn_ts == 0);
    CHECK(t.at(10).first_ts == 1000);
    CHECK(t.at(20).parent == 10);
    CHECK(t.at(20).spawn_ts == 2000);
    CHECK(t.at(30).parent == 10);
    CHECK(t.at(30).spawn_ts == 2500);
}

TEST_CASE("times start at the first event of the trace") {
    const auto t = tree_of({run(10, 1000), run(20, 2001),
                            call("fork", "POSIX", 10, 2000, R"("ret":20)")},
                           "");
    CHECK(t.at(10).first_ts == 0);
    CHECK(t.at(20).first_ts == 1001);
    CHECK(t.at(20).spawn_ts == 1000);
}

TEST_CASE("the metadata names the parent where no fork does") {
    const auto t = tree_of({call("start", "dftracer", 10, 1000, R"("ppid":1)"),
                            call("start", "dftracer", 20, 2000, R"("ppid":10)"),
                            call("start", "dftracer", 30, 3000, R"("ppid":30)"),
                            call("start", "dftracer", 40, 4000, R"("ppid":10)"),
                            call("fork", "POSIX", 20, 3999, R"("ret":40)")});
    CHECK(t.at(10).parent == 1);
    CHECK(t.at(20).parent == 10);
    CHECK(t.at(20).spawn_ts == 0);
    CHECK(t.at(30).parent == -1);
    CHECK(t.at(40).parent == 20);
}

TEST_CASE("a fork without a child takes the next process that starts") {
    const auto t =
        tree_of({run(10, 1000), run(20, 2005), run(30, 2006), run(40, 9000),
                 call("__arm64_sys_clone", "sys", 10, 2000, ""),
                 call("posix_spawn", "POSIX", 20, 2005, R"("ret":0)"),
                 // A name that only holds the word.
                 call("ibv_fork_init", "app", 30, 8000, "")});
    CHECK(t.at(20).parent == 10);
    CHECK(t.at(20).spawn_ts == 2000);
    CHECK(t.at(30).parent == 20);
    CHECK(t.at(40).parent == -1);
}

TEST_CASE("a fork that made no child has no child") {
    // The child side of a fork returns 0, a failed one -1, and posix_spawn
    // returns the error number.
    const auto t =
        tree_of({run(10, 1000), run(20, 2001), run(2, 5000), run(40, 5001),
                 call("fork", "POSIX", 10, 2000, R"("ret":20)"),
                 call("fork", "POSIX", 20, 2001, R"("ret":0)"),
                 call("fork", "POSIX", 10, 3000, R"("ret":-1)"),
                 call("posix_spawn", "POSIX", 10, 3500, R"("ret":2)")});
    CHECK(t.at(20).parent == 10);
    CHECK(t.at(2).parent == -1);
    CHECK(t.at(40).parent == -1);
}

TEST_CASE("a result that is no number tells nothing about the child") {
    // As without a result, the fork made the next process that starts.
    for (const char* ret : {"null", "\"20\"", "true"}) {
        CAPTURE(ret);
        const auto t =
            tree_of({run(10, 1000), run(20, 2001),
                     call("fork", "POSIX", 10, 2000,
                          dstd::fmt<R"("ret":{})">(dstd::CStringView(ret)))});
        CHECK(t.at(20).parent == 10);
        CHECK(t.at(20).spawn_ts == 2000);
    }
}

TEST_CASE("no process is its own parent") {
    const auto t = tree_of({run(10, 1000), run(20, 2001),
                            call("fork", "POSIX", 10, 1500, R"("ret":20)"),
                            call("fork", "POSIX", 20, 2001, R"("ret":20)")});
    CHECK(t.at(20).parent == 10);
    CHECK(t.at(20).spawn_ts == 1500);
}

TEST_CASE("metadata with a time does not start its process") {
    const dstd::StringView app = R"("name":"app","value":"train")";
    const auto t = tree_of(
        {call("CM", "dftracer", 10, 400, app),
         call("PR", "dftracer", 10, 500, R"("name":"rank","value":"1")"),
         run(10, 1000)});
    CHECK(t.at(10).first_ts == 1000);
}

TEST_CASE("a process id that is used again keeps its first parent") {
    // 20 starts under 10. Later 30 forks a process that also gets the id 20.
    const auto t = tree_of({run(10, 1000), run(20, 2001), run(30, 3000),
                            call("fork", "POSIX", 10, 1500, R"("ret":20)"),
                            call("fork", "POSIX", 10, 2000, R"("ret":20)"),
                            call("fork", "POSIX", 30, 9000, R"("ret":20)"),
                            run(20, 9001)});
    CHECK(t.at(20).parent == 10);
    CHECK(t.at(20).spawn_ts == 2000);

    // Without the first fork, the metadata still knows the parent.
    const auto m =
        tree_of({run(10, 1000), run(30, 3000),
                 call("start", "dftracer", 20, 2001, R"("ppid":10)"),
                 call("fork", "POSIX", 30, 9000, R"("ret":20)"),
                 call("start", "dftracer", 20, 9001, R"("ppid":30)")});
    CHECK(m.at(20).parent == 10);
    CHECK(m.at(20).spawn_ts == 0);
}

TEST_CASE("the first record of a process names its parent") {
    // The id 20 comes again under 30, and the order of the lines is free.
    const dstd::String first =
        call("start", "dftracer", 20, 2000, R"("ppid":10)");
    const dstd::String again =
        call("start", "dftracer", 20, 9000, R"("ppid":30)");
    CHECK(tree_of({run(10, 1000), first, again}).at(20).parent == 10);
    CHECK(tree_of({run(10, 1000), again, first}).at(20).parent == 10);
    // The start of the process has no record of its parent.
    CHECK(tree_of({run(20, 1000), again, first}).at(20).parent == 10);
    const dstd::String other =
        call("start", "dftracer", 20, 2000, R"("ppid":5)");
    CHECK(tree_of({first, other}).at(20).parent == 5);
    CHECK(tree_of({other, first}).at(20).parent == 5);
}

TEST_CASE("the order of the lines does not pick the host or the rank") {
    // The hashes sort in the other order than the names.
    const dstd::String lines[] = {
        metadata("HH", 1, "node02", "h1"),
        metadata("HH", 1, "node01", "h2"),
        metadata("PR", 10, "rank", "7"),
        metadata("PR", 10, "rank", "3"),
        call("open", "POSIX", 10, 1000, R"("hhash":"h2")"),
        call("open", "POSIX", 10, 1100, R"("hhash":"h1")")};
    const auto forward =
        tree_of({lines[0], lines[1], lines[2], lines[3], lines[4], lines[5]});
    const auto backward =
        tree_of({lines[5], lines[4], lines[3], lines[2], lines[1], lines[0]});
    CHECK(forward.at(10).host == "node01");
    CHECK(forward.at(10).rank == "3");
    CHECK(backward.at(10).host == "node01");
    CHECK(backward.at(10).rank == "3");
}

TEST_CASE("a host hash without a name yields to one with a name") {
    const dstd::String name = metadata("HH", 1, "node01", "h5");
    const dstd::String known =
        call("open", "POSIX", 10, 1000, R"("hhash":"h5")");
    const dstd::String unknown =
        call("open", "POSIX", 10, 1100, R"("hhash":"h0")");
    CHECK(tree_of({name, known, unknown}).at(10).host == "node01");
    CHECK(tree_of({unknown, known, name}).at(10).host == "node01");
    CHECK(tree_of({name, unknown}).at(10).host == "");
}

TEST_CASE("a record without a clock does not start its process") {
    const auto t = tree_of({run(10, 1000), run(20, 2001), run(20, 0),
                            call("fork", "POSIX", 10, 2000, R"("ret":20)"),
                            call("start", "dftracer", 30, 0, R"("ppid":5)"),
                            call("start", "dftracer", 30, 3000, R"("ppid":10)"),
                            // No event of 40 has a time, and 50 has no event.
                            run(40, 0), metadata("PR", 50, "rank", "1")});
    REQUIRE(t.size() == 4);
    CHECK(t.at(20).first_ts == 2001);
    CHECK(t.at(20).parent == 10);
    CHECK(t.at(30).first_ts == 3000);
    CHECK(t.at(30).parent == 10);
    CHECK(t.at(40).first_ts == 0);
}

TEST_CASE("only a call that moves bytes counts them") {
    const auto t = tree_of(
        {call("readlink", "POSIX", 10, 1000, R"("ret":40)"),
         call("pthread_create", "POSIX", 10, 1001, R"("ret":11)"),
         call("readdir", "POSIX", 10, 1002, R"("ret":140000000)"),
         call("fread", "STDIO", 20, 1003, R"("size":8,"count":10,"ret":5)"),
         call("fputs", "STDIO", 20, 1004, R"("str_len":9,"ret":1)"),
         call("fputs", "STDIO", 20, 1005, R"("str_len":9,"ret":-1)"),
         // The kernel call of the read of 30 is not counted again.
         call("read", "POSIX", 30, 1006, R"("ret":100)"),
         call("__arm64_sys_read", "sys", 30, 1007, R"("ret":100)"),
         call("__arm64_sys_pread64", "sys", 40, 1008, R"("ret":100)")});
    CHECK(t.at(10).bytes == 0);
    CHECK(t.at(20).bytes == 49);
    CHECK(t.at(30).bytes == 100);
    CHECK(t.at(40).bytes == 0);
}

TEST_CASE("the counters take the bytes of the same calls") {
    const auto s = serve(
        "viz_proctree",
        call("readlink", "POSIX", 10, 1000, R"("ret":40)") +
            call("fread", "STDIO", 10, 1010, R"("size":8,"count":10,"ret":5)") +
            call("fputs", "STDIO", 10, 1020, R"("str_len":9,"ret":1)") +
            run(10, 2000));
    // The first answer is from the summary and the filtered one from a scan.
    for (const char* filter : {"", "&duql=dur%20%3E%200"}) {
        CAPTURE(filter);
        simdjson::dom::parser parser;
        simdjson::dom::element root;
        const auto body =
            get(*s, dstd::fmt<"/api/viz/counters?begin=0&end=1100&summary=1{}">(
                        dstd::CStringView(filter)));
        CAPTURE(body);
        REQUIRE(parser.parse(simdjson::padded_string(body)).get(root) ==
                simdjson::SUCCESS);
        const auto sum = [&](dstd::StringView key) {
            double total = 0;
            for (const simdjson::dom::element v : root[key])
                total += v.get_double().value_unsafe();
            return total;
        };
        CHECK(sum("read_bytes") == 40);
        CHECK(sum("write_bytes") == 9);
        CHECK(sum("ops") == 3);
    }
}

TEST_CASE("a node has the records whose pid reads as its number") {
    const auto read = [](dstd::StringView fields, dstd::StringView args) {
        return dstd::fmt<
            "{\"name\":\"read\",\"cat\":\"POSIX\",\"tid\":1,{},"
            "\"args\":{ {} }}\n">(fields, args);
    };
    const auto t = tree_of(
        {metadata("HH", 1, "node01", "5"),
         read(R"("ph":1,"pid":7,"ts":1000,"dur":5)", R"("ret":100)"),
         read(R"("ph":"X","pid":"7","ts":"1001","dur":"5")", R"("ret":100)"),
         read(R"("ph":1.0,"ts":1002.0,"dur":5.0)", R"("pid":7,"ret":100)"),
         read(R"("ph":1,"args.pid":7,"ts":1003,"dur":-5)",
              R"("hhash":5,"ret":100)"),
         // None of these is a row or has a pid.
         read(R"("ph":null,"pid":7,"ts":1004,"dur":5)", R"("ret":100)"),
         read(R"("pid":7,"ts":1005,"dur":5)", R"("ph":1,"ret":100)"),
         read(R"("ph":1,"pid":-7,"ts":1006,"dur":5)", R"("ret":100)"),
         read(R"("ph":1,"pid":null,"ts":1007,"dur":5)", R"("pid":7,"ret":1)"),
         read(R"("ph":1,"ts":1008,"dur":5)", R"("ret":100)"),
         read(R"("ph":1,"pid":0,"ts":1009,"dur":5)", R"("ret":10)")});
    REQUIRE(t.size() == 2);
    CHECK(t.at(7).io_ops == 4);
    CHECK(t.at(7).bytes == 400);
    CHECK(t.at(7).io_busy == 15);
    CHECK(t.at(7).first_ts == 1000);
    CHECK(t.at(7).host == "node01");
    CHECK(t.at(0).io_ops == 1);
    CHECK(t.at(0).bytes == 10);
}

TEST_CASE(
    "the rows of a statistic have the names and pids that a query reads") {
    dstd::String text;
    // Plain records, so that the file is a dftracer trace.
    for (int i = 0; i < 20; ++i)
        text += dstd::fmt<
            "{\"ph\":1,\"name\":\"write\",\"cat\":\"c\",\"pid\":1,"
            "\"tid\":1,\"ts\":{},\"dur\":5}\n">(1100 + i);
    text +=
        R"({"ph":1,"name":"read","cat":"c","pid":7,"tid":1,"ts":1000,"dur":5}
{"ph":"X","name":5,"cat":"c","pid":"7","tid":1,"ts":1001,"dur":5}
{"ph":1,"cat":"c","tid":1,"ts":1002,"dur":5,"args":{"name":"read","pid":7}}
{"ph":1,"name":"read","cat":"c","pid":0,"tid":1,"ts":1003,"dur":5}
{"ph":1,"name":"read","cat":"c","tid":1,"ts":1004,"dur":5}
{"ph":1,"name":"read","cat":"c","pid":-7,"tid":1,"ts":1005,"dur":5}
{"ph":null,"name":"read","cat":"c","pid":7,"tid":1,"ts":1006,"dur":5}
{"ph":4.0,"name":"read","cat":"c","pid":7,"tid":1,"ts":1007,"dur":5}
)";
    const auto s = serve("viz_odd_stats", text);
    using Counts = dstd::Map<dstd::String, std::uint64_t>;
    const auto counts = [&](dstd::StringView params) {
        const auto body = get(*s, dstd::fmt<"/api/viz/stats?{}">(params));
        simdjson::dom::parser parser;
        const auto root = parser.parse(simdjson::padded_string(body)).value();
        Counts out;
        for (const simdjson::dom::element row : root["names"].get_array())
            out[dstd::String(row["name"].get_string().value())] =
                row["count"].get_uint64().value();
        return out;
    };
    // The first answer is from the summary and the filtered one from a scan.
    for (const char* filter : {"", "&duql=dur%20%3E%200"}) {
        CAPTURE(filter);
        const dstd::StringView scan(filter);
        CHECK(counts(dstd::fmt<"begin=0&end=2000&summary=2{}">(scan)) ==
              Counts{{"5", 1}, {"read", 5}, {"write", 20}});
        CHECK(counts(dstd::fmt<"begin=0&end=2000&group=pid&summary=2{}">(
                  scan)) == Counts{{"", 2}, {"0", 1}, {"1", 20}, {"7", 3}});
    }
}

TEST_CASE("a node has the host, the rank and the I/O of its process") {
    const auto t = tree_of(
        {metadata("HH", 10, "node01", "h1"), metadata("PR", 10, "rank", "7"),
         call("read", "POSIX", 10, 1000, R"("hhash":"h1","ret":100)"),
         call("fwrite", "STDIO", 10, 1100, R"("hhash":"h1","ret":20)"),
         call("read", "POSIX", 10, 1200, R"("hhash":"h1","ret":-1)"),
         call("open", "POSIX", 10, 1300, R"("hhash":"h1","ret":3)"),
         run(20, 2000)});
    CHECK(t.at(10).host == "node01");
    CHECK(t.at(10).rank == "7");
    CHECK(t.at(10).bytes == 120);
    CHECK(t.at(10).io_ops == 4);
    CHECK(t.at(10).io_busy == 20);
    CHECK(t.at(20).host == "");
    CHECK(t.at(20).rank == "");
    CHECK(t.at(20).io_ops == 0);
}

TEST_CASE("the largest pid is a process and not one with no pid") {
    const auto s = serve(
        "viz_proctree_top",
        "[\n"
        R"({"name":"work","cat":"app","pid":7,"tid":7,"ts":1000,"dur":5,"ph":1})"
        "\n"
        R"({"name":"fork","cat":"POSIX","pid":7,"tid":7,"ts":1500,"dur":5,"ph":1,"args":{"ret":18446744073709551615}})"
        "\n"
        R"({"name":"work","cat":"app","pid":18446744073709551615,"tid":7,"ts":2000,"dur":5,"ph":1})"
        "\n"
        R"({"name":"work","cat":"app","pid":9,"tid":9,"ts":3000,"dur":5,"ph":1,"args":{"ppid":18446744073709551615}})"
        "\n]\n");
    const auto folder = get(*s, "/api/viz/proctree?ts_normalize=0");
    CHECK(folder ==
          get(*s, dstd::fmt<"/api/viz/proctree?ts_normalize=0&file={}">(
                      s->dir.path() / "trace.pfw.gz")));
    CHECK(folder.find(R"("pid":7,"parent":-1,)") != dstd::String::npos);
    CHECK(folder.find(R"("pid":18446744073709551615,"parent":7,)") !=
          dstd::String::npos);
    CHECK(folder.find(R"("pid":9,"parent":18446744073709551615,)") !=
          dstd::String::npos);
}
