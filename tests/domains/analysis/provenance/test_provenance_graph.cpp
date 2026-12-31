// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/analysis/provenance/constant_query.h>
#include <dftracer/utils/domains/analysis/provenance/provenance_graph.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <simdjson.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <cstdint>
#include <initializer_list>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::analysis::provenance;

namespace {

using Strings = dstd::Vector<dstd::String>;

ProvenanceGraph graph_of(dstd::Span<const dstd::Path> paths, std::size_t slots,
                         const ProvenanceOptions& options) {
    dstd::Vector<trace::views::ViewFile> files;
    for (const auto& path : paths) {
        trace::views::ViewFile file;
        file.file_path = path;
        files.push_back(std::move(file));
    }
    const auto view = trace::views::View::from_files(std::move(files));
    return test_view_common::run(
        extract_provenance_graph(view, slots, options));
}

// The graph of the traces `texts`, one file each. It must be the same for each
// slot count and file order.
ProvenanceGraph extract(std::initializer_list<dstd::String> texts,
                        const ProvenanceOptions& options = {}) {
    dftu_utils_test::ScopedTestDir dir("provenance");
    dstd::Vector<dstd::Path> paths;
    for (const auto& text : texts) {
        paths.push_back(dir.file(dstd::fmt<"{}.pfw.gz">(paths.size())));
        gzip_member_helpers::write_single_member(paths.back(), text);
    }
    ProvenanceGraph graph = graph_of(paths, 1, options);
    const dstd::String expected = graph.to_json();
    for (int order = 0; order < 2; ++order) {
        for (const std::size_t slots : {0, 1, 2, 8})
            CHECK(graph_of(paths, slots, options).to_json() == expected);
        std::reverse(paths.begin(), paths.end());
    }
    return graph;
}

dstd::String record(dstd::StringView name, int pid, dstd::StringView args) {
    return dstd::fmt<
        "{\"name\":\"{}\",\"cat\":\"dftracer\",\"pid\":{},\"tid\":{},"
        "\"ph\":4,\"args\":{ {} }}\n">(name, pid, pid, args);
}

dstd::String event(dstd::StringView name, dstd::StringView cat, int id, int pid,
                   int ts, int dur, dstd::StringView args) {
    return dstd::fmt<
        "{\"id\":{},\"name\":\"{}\",\"cat\":\"{}\",\"pid\":{},\"tid\":{},"
        "\"ts\":{},\"dur\":{},\"ph\":1,\"args\":{ {} }}\n">(id, name, cat, pid,
                                                            pid, ts, dur, args);
}

// An activity that used the entity `in`.
dstd::String activity(int id, int pid, int ts, int dur) {
    return event("step", "moirai", id, pid, ts, dur,
                 R"("relations":{"used":["in"]})");
}

dstd::String file_hash(int pid, dstd::StringView path, dstd::StringView hash) {
    return record("FH", pid,
                  dstd::fmt<R"("name":"{}","value":"{}")">(path, hash));
}

const ProvenanceAccess* access_of(const ProvenanceGraph& g,
                                  dstd::StringView aid, dstd::StringView path,
                                  dstd::StringView op) {
    const ProvenanceAccess* found = nullptr;
    for (const auto& a : g.accesses) {
        if (a.aid != aid || a.path != path || a.op != op) continue;
        CHECK_MESSAGE(found == nullptr, "two rows for one file and op");
        found = &a;
    }
    return found;
}

Strings paths_of(const ProvenanceGraph& g) {
    Strings out;
    for (const auto& f : g.files) out.push_back(f.path);
    return out;
}

}  // namespace

TEST_CASE("a constant query that parses gives its query") {
    const auto query = constant_query("cat == \"POSIX\"");
    CHECK(!query.source().empty());
}

TEST_CASE("a constant query that does not parse ends the process") {
    auto result = fresh_process::run("constant query fatal scenario");
    CHECK(result.aborted_with("provenance: a constant query does not parse"));
}

TEST_CASE("constant query fatal scenario" * doctest::skip()) {
    fresh_process::announce_abort();
    constant_query("cat ==");
}

TEST_CASE("an empty trace gives an empty graph") {
    const auto g = extract({event("read", "POSIX", 1, 1, 10, 5, "")});
    CHECK(g.entities.empty());
    CHECK(g.activities.empty());
    CHECK(g.stats.io_events == 0);
}

TEST_CASE("structured records give entities, types, relations and events") {
    const auto g = extract({
        record("ET", 1, R"("type":"dataset","role":1,"description":"raw|in")") +
            record("ET", 1, R"("type":"model","role":"output")") +
            record("EH", 1,
                   R"("id":"a1","type":"dataset","store":3,"uri":"/p/a")") +
            record("EH", 1, R"("id":"b2","type":"model","store":"tape")") +
            record("ER", 1, R"("relation":16,"subject":"b2","object":"a1")") +
            record("ER", 1,
                   R"("relation":"contains","subject":"b2",)"
                   R"("object":"a1")") +
            record("ER", 1, R"("relation":99,"subject":"b2","object":"a1")") +
            record("ER", 1, R"("relation":16,"subject":"b2")") +
            event(
                "train", "moirai", 7, 1, 100, 50,
                R"("activity":"fit","relations":{"used":["a1"],)"
                R"("generated":["b2"],"invalidated":["a1"],"updated":["b2"]})"),
        event("open", "POSIX", 8, 2, 90, 5,
              R"("used":["a1",12],"generated":[])"),
    });
    REQUIRE(g.types.size() == 2);
    CHECK(g.types[0].name == "dataset");
    CHECK(g.types[0].role == "input");
    CHECK(g.types[0].description == "raw|in");
    CHECK(g.types[1].role == "output");
    REQUIRE(g.entities.size() == 2);
    CHECK(g.entities[0].hash == "a1");
    CHECK(g.entities[0].type == "dataset");
    CHECK(g.entities[0].store == "parallel_fs");
    CHECK(g.entities[0].uri == "/p/a");
    CHECK(g.entities[0].pids == dstd::Vector<std::int64_t>{1});
    CHECK(g.entities[1].store == "tape");
    REQUIRE(g.entity_relations.size() == 3);
    CHECK(g.entity_relations[0].relation == "contains");
    CHECK(g.entity_relations[1].relation == "derived_from");
    CHECK(g.entity_relations[1].subject == "b2");
    CHECK(g.entity_relations[1].object == "a1");
    CHECK(g.entity_relations[2].relation == "related");
    REQUIRE(g.activities.size() == 2);
    const auto& open = g.activities[0];
    CHECK(open.aid == "2:8:90");
    CHECK(open.activity == "POSIX");
    CHECK(open.used == Strings{"a1", "12"});
    const auto& train = g.activities[1];
    CHECK(train.aid == "1:7:100");
    CHECK(train.name == "train");
    CHECK(train.cat == "moirai");
    CHECK(train.activity == "fit");
    CHECK(train.ts == 100);
    CHECK(train.dur == 50);
    CHECK(train.used == Strings{"a1"});
    CHECK(train.generated == Strings{"b2"});
    CHECK(train.invalidated == Strings{"a1"});
    CHECK(train.updated == Strings{"b2"});
    CHECK(g.stats.entity_records == 2);
    CHECK(g.stats.prov_events == 2);
    CHECK(g.stats.dangling_hashes == 1);
    CHECK(g.stats.isolated_entities == 0);
}

TEST_CASE("every store, role and relation code has its name") {
    dstd::String text = activity(1, 1, 10, 1);
    const char* const stores[] = {"memory",      "gpu_memory",   "local_disk",
                                  "parallel_fs", "burst_buffer", "object_store",
                                  "database",    "network",      "other",
                                  "other"};
    const char* const roles[] = {"unknown",      "input",     "output",
                                 "intermediate", "parameter", "reference",
                                 "unknown"};
    const char* const relations[] = {
        "derived_from",      "revision_of",  "contains",  "part_of",
        "specialization_of", "alternate_of", "depends_on"};
    for (int i = 0; i < 10; ++i)
        text += record("EH", 1,
                       dstd::fmt<R"("id":"e{}","type":"t","store":{})">(i, i));
    for (int i = 0; i < 7; ++i) {
        text += record("ET", 1, dstd::fmt<R"("type":"t{}","role":{})">(i, i));
        text +=
            record("ER", 1,
                   dstd::fmt<R"("relation":{},"subject":"s{}","object":"o")">(
                       16 + i, i));
    }
    // A name that starts with a digit is a name.
    text += record("EH", 1, R"("id":"x","type":"z","store":"3dstore")");
    const auto g = extract({text});
    REQUIRE(g.entities.size() == 11);
    for (int i = 0; i < 10; ++i) CHECK(g.entities[i].store == stores[i]);
    CHECK(g.entities[10].store == "3dstore");
    REQUIRE(g.types.size() == 7);
    for (int i = 0; i < 7; ++i) CHECK(g.types[i].role == roles[i]);
    REQUIRE(g.entity_relations.size() == 7);
    for (const auto& r : g.entity_relations)
        CHECK(r.relation == relations[r.subject[1] - '0']);
}

TEST_CASE("the older name and value form gives the same records") {
    const auto g =
        extract({record("ET", 1, R"("name":"dataset","value":"1|raw|in")") +
                 record("EH", 1, R"("name":"a1","value":"dataset|3|/p/a|b")") +
                 record("EH", 1, R"("name":"b2","value":"model")") +
                 record("ER", 1, R"("name":"18","value":"b2|a1")") +
                 record("EH", 1, R"("value":"no|id")")});
    REQUIRE(g.types.size() == 1);
    CHECK(g.types[0].role == "input");
    CHECK(g.types[0].description == "raw|in");
    REQUIRE(g.entities.size() == 2);
    CHECK(g.entities[0].id == "a1");
    CHECK(g.entities[0].type == "dataset");
    CHECK(g.entities[0].store == "parallel_fs");
    CHECK(g.entities[0].uri == "/p/a|b");
    CHECK(g.entities[1].type == "model");
    CHECK(g.entities[1].store == "memory");
    REQUIRE(g.entity_relations.size() == 1);
    CHECK(g.entity_relations[0].relation == "contains");
    CHECK(g.stats.entity_records == 3);
}

TEST_CASE("helper records give entities, types and activities") {
    const auto g = extract(
        {record("CM", 1, R"("name":"prov_type:pdb","value":"output|a|b")") +
         record("CM", 1, R"("name":"prov_type:seq","value":"plain")") +
         record("CM", 1,
                R"("name":"prov_entity:aa","value":"seq|s1|file|/d/s|1")") +
         record("CM", 1, R"("name":"prov_entity:bb","value":"pdb|p1")") +
         event("fold", "PROV", 1, 4, 100, 20,
               R"("prov_aid":"x","prov_activity":"infer","prov_used":"aa",)"
               R"("prov_generated":"bb,,","prov_nused":"1","prov_ngen":1)") +
         event("fold", "PROV", 2, 4, 200, 20, R"("prov_used":"aa")")});
    REQUIRE(g.types.size() == 2);
    CHECK(g.types[0].role == "output");
    CHECK(g.types[0].description == "a|b");
    CHECK(g.types[1].role == "");
    CHECK(g.types[1].description == "plain");
    REQUIRE(g.entities.size() == 2);
    CHECK(g.entities[0].hash == "bb");
    CHECK(g.entities[0].store == "memory");
    CHECK(g.entities[1].id == "s1");
    CHECK(g.entities[1].store == "file");
    CHECK(g.entities[1].uri == "/d/s|1");
    REQUIRE(g.activities.size() == 1);
    CHECK(g.activities[0].aid == "x");
    CHECK(g.activities[0].name == "fold");
    CHECK(g.activities[0].cat == "PROV");
    CHECK(g.activities[0].activity == "infer");
    CHECK(g.activities[0].used == Strings{"aa"});
    CHECK(g.activities[0].generated == Strings{"bb"});
    CHECK(g.stats.truncated_activities == 0);
    CHECK(g.stats.prov_events == 1);
}

TEST_CASE("chunks in other files join their activity") {
    const auto chunk = [](int id, int ts, dstd::StringView args) {
        return event("chunk", "PROV_CONT", id, 4, ts, 0, args);
    };
    const auto g = extract({
        chunk(3, 103, R"("prov_aid":"x","prov_used":"u3")"),
        event("fold", "PROV", 1, 4, 100, 20,
              R"("prov_aid":"x","prov_used":"u1","prov_generated":"g1",)"
              R"("prov_nused":3,"prov_ngen":2)") +
            event("cut", "PROV", 5, 4, 300, 20,
                  R"("prov_aid":"y","prov_used":"u1","prov_nused":2)"),
        chunk(2, 102,
              R"("prov_aid":"x","prov_used":"u2","prov_generated":"g2")"),
        chunk(8, 400, R"("prov_aid":"lost","prov_used":"u9")"),
        chunk(9, 401, R"("prov_aid":"lost","prov_used":"u8")"),
    });
    REQUIRE(g.activities.size() == 3);
    const auto by_aid = [&](dstd::StringView aid) {
        for (const auto& a : g.activities)
            if (a.aid == aid) return a;
        return ProvenanceActivity{};
    };
    const auto x = by_aid("x");
    CHECK(x.name == "fold");
    CHECK(x.cat == "PROV");
    CHECK(x.pid == 4);
    CHECK(x.dur == 20);
    CHECK(x.used == Strings{"u1", "u2", "u3"});
    CHECK(x.generated == Strings{"g1", "g2"});
    const auto lost = by_aid("lost");
    CHECK(!lost.has_main);
    CHECK(lost.used == Strings{"u9", "u8"});
    CHECK(g.stats.cont_events == 4);
    CHECK(g.stats.prov_events == 2);
    CHECK(g.stats.orphan_chunks == 2);
    CHECK(g.stats.truncated_activities == 1);
    CHECK(g.stats.dangling_hashes == 7);
}

TEST_CASE("the processes that declare one thing agree on it") {
    dstd::String texts[4];
    for (int pid = 1; pid <= 4; ++pid) {
        auto& t = texts[pid - 1];
        // Only process 3 knows where the entity is.
        t += record("EH", pid,
                    pid == 3 ? R"("id":"a1","type":"d","store":3,"uri":"/p/a")"
                             : R"("id":"a1","type":"d","store":0)");
        t += record(
            "CM", pid,
            dstd::fmt<R"("name":"prov_entity:bb","value":"d|b|file{}")">(pid));
        t += record("ET", pid,
                    pid == 2 ? R"("type":"d","role":1,"description":"raw")"
                             : R"("type":"d")");
        t += record("ER", pid, R"("relation":16,"subject":"bb","object":"a1")");
        t += record("ER", pid,
                    dstd::fmt<R"("relation":18,"subject":"bb","object":"c{}")">(
                        5 - pid));
    }
    const auto g = extract({texts[0], texts[1], texts[2], texts[3]});
    REQUIRE(g.entities.size() == 2);
    CHECK(g.entities[0].hash == "a1");
    CHECK(g.entities[0].uri == "/p/a");
    CHECK(g.entities[0].store == "parallel_fs");
    CHECK(g.entities[0].pids == dstd::Vector<std::int64_t>{1, 2, 3, 4});
    CHECK(g.entities[1].store == "file1");
    REQUIRE(g.types.size() == 1);
    CHECK(g.types[0].role == "input");
    CHECK(g.types[0].description == "raw");
    // One edge each, whatever the number of processes that wrote it.
    REQUIRE(g.entity_relations.size() == 5);
    CHECK(g.entity_relations[0].object == "c1");
    CHECK(g.entity_relations[4].relation == "derived_from");
    CHECK(g.stats.entity_records == 8);
}

TEST_CASE("two events with the same process, id and time stay two") {
    const auto other = [](dstd::StringView name, dstd::StringView used) {
        return event(name, "app", 0, 1, 10, 5,
                     dstd::fmt<R"("used":["{}"])">(used));
    };
    const auto check = [](const ProvenanceGraph& g) {
        REQUIRE(g.activities.size() == 2);
        CHECK(g.activities[0].name == "left");
        CHECK(g.activities[0].used == Strings{"a"});
        CHECK(g.activities[1].name == "right");
        CHECK(g.activities[1].used == Strings{"b"});
        CHECK(g.activities[0].aid != g.activities[1].aid);
    };
    check(extract({other("left", "a") + other("right", "b")}));
    check(extract({other("right", "b"), other("left", "a")}));
}

TEST_CASE("each aid names one activity") {
    const auto prov = [](dstd::StringView aid, int ts) {
        return event(dstd::fmt<"prov {}">(aid), "PROV", 0, 1, ts, 5,
                     dstd::fmt<R"("prov_aid":"{}")">(aid));
    };
    const auto step = [](dstd::StringView name, int id, int ts) {
        return event(name, "app", id, 1, ts, 5, R"("used":["a"])");
    };
    const auto check = [](const ProvenanceGraph& g) {
        dstd::HashMap<dstd::String, dstd::String> names;
        for (const auto& act : g.activities)
            CHECK(names.emplace(act.aid, act.name).second);
        REQUIRE(names.size() == 6);
        // An activity keeps the aid that its trace gave it.
        CHECK(names["1:7:100:1"] == "prov 1:7:100:1");
        CHECK(names["1:8:200"] == "prov 1:8:200");
        CHECK(names["1:7:100"] == "left");
        CHECK(names["1:7:100:2"] == "middle");
        CHECK(names["1:7:100:3"] == "right");
        CHECK(names["1:8:200:1"] == "late");
    };
    const dstd::String recorded = prov("1:7:100:1", 900) + prov("1:8:200", 50);
    const dstd::String derived = step("right", 7, 100) + step("left", 7, 100) +
                                 step("middle", 7, 100) + step("late", 8, 200);
    check(extract({recorded + derived}));
    check(extract({derived, recorded}));
}

TEST_CASE("white space in a record does not hide it") {
    const auto g = extract(
        {R"({"name" : "EH", "pid": 1, "ph": 4, "args": {"id": "a1", "type": "d"}})"
         "\n"
         R"({"name": "ET", "pid": 1, "ph": 4, "args": {"type": "d", "role": 1}})"
         "\n"
         R"({"name": "ER", "pid": 1, "ph": 4, "args": )"
         R"({"relation": 18, "subject": "a1", "object": "b"}})"
         "\n"
         R"({"id": 1, "name": "x", "cat": "app", "pid": 1, "tid": 1, "ts": 5, )"
         R"("dur": 1, "ph": 1, "args": {"relations" : { "used" : [ "a1" ] }}})"
         "\n"
         R"({"id": 2, "name": "y", "cat": "app", "pid": 1, "tid": 1, "ts": 6, )"
         R"("dur": 1, "ph": 1, "args": {"generated": ["a1"]}})"
         "\n"});
    CHECK(g.entities.size() == 1);
    CHECK(g.types.size() == 1);
    CHECK(g.entity_relations.size() == 1);
    REQUIRE(g.activities.size() == 2);
    CHECK(g.activities[0].used == Strings{"a1"});
    CHECK(g.activities[1].generated == Strings{"a1"});
}

TEST_CASE("text that is no number is no count") {
    const auto counts = [](int id, dstd::StringView used) {
        return event(
            "cut", "PROV", id, 1, id, 1,
            dstd::fmt<R"("prov_aid":"a{}","prov_used":"u",{})">(id, used));
    };
    const auto g = extract({counts(1, R"("prov_nused":"none")") +
                            counts(2, R"("prov_ngen":"2x")") +
                            counts(3, R"("prov_nused":"1")") +
                            counts(4, R"("prov_nused":"2")")});
    CHECK(g.activities.size() == 4);
    CHECK(g.stats.truncated_activities == 1);
}

TEST_CASE("relation arrays beside a relations object count too") {
    const auto g = extract(
        {event("x", "app", 1, 1, 5, 1,
               R"("relations":{"note":["n"]},"used":["a"],"updated":"text")") +
         event("y", "app", 2, 1, 6, 1, R"("used":5,"generated":["b"])") +
         event("z", "app", 3, 1, 7, 1, R"("used":[],"relations":{})")});
    REQUIRE(g.activities.size() == 2);
    CHECK(g.activities[0].used == Strings{"a"});
    CHECK(g.activities[0].updated.empty());
    CHECK(g.activities[1].generated == Strings{"b"});
}

TEST_CASE("numbers written as text or with a fraction are read") {
    const auto g = extract(
        {R"({"id":"3","name":"x","cat":"app","pid":"12","tid":1,"ts":"100",)"
         R"("dur":"50","ph":1,"args":{"used":["a"]}})"
         "\n"
         R"({"id":4,"name":"y","cat":"app","pid":12,"tid":1,"ts":200.0,)"
         R"("dur":10.75,"ph":1,"args":{"used":["a"]}})"
         "\n"});
    REQUIRE(g.activities.size() == 2);
    CHECK(g.activities[0].aid == "12:3:100");
    CHECK(g.activities[0].pid == 12);
    CHECK(g.activities[0].dur == 50);
    CHECK(g.activities[1].ts == 200);
    CHECK(g.activities[1].dur == 10);
}

TEST_CASE("I/O belongs to the innermost activity of its process") {
    dstd::String text = file_hash(1, "/data/f", "h1");
    text += activity(1, 1, 1000, 100000);
    // The inner one starts with the outer one.
    text += activity(2, 1, 1000, 10);
    // More ended children than a bounded search looks at.
    for (int i = 0; i < 400; ++i) text += activity(10 + i, 1, 2000 + i * 10, 5);
    const auto read = [](int pid, int ts) {
        return event("read", "POSIX", 5000 + ts, pid, ts, 1,
                     R"("fhash":"h1","ret":10)");
    };
    text += read(1, 1005) + read(1, 1010);   // in 2, its last microsecond too
    text += read(1, 1500);                   // in 1
    text += read(1, 2001);                   // in 10
    text += read(1, 2007) + read(1, 90000);  // in 1
    text += read(1, 500) + read(1, 101001) + read(2, 1005);  // in none
    text += event("read", "POSIX", 1, 1, 1500, 1, R"("ret":10)");
    const auto g = extract({text});
    REQUIRE(access_of(g, "1:1:1000", "/data/f", "read") != nullptr);
    CHECK(access_of(g, "1:1:1000", "/data/f", "read")->calls == 3);
    REQUIRE(access_of(g, "1:2:1000", "/data/f", "read") != nullptr);
    CHECK(access_of(g, "1:2:1000", "/data/f", "read")->calls == 2);
    REQUIRE(access_of(g, "1:10:2000", "/data/f", "read") != nullptr);
    CHECK(access_of(g, "1:10:2000", "/data/f", "read")->bytes == 10);
    CHECK(g.stats.io_events == 10);
    CHECK(g.stats.io_attributed == 6);
}

TEST_CASE("each call counts the bytes it moved") {
    dstd::String text = file_hash(1, "/data/f", "h1") +
                        file_hash(1, "/data/g", "h2") + activity(1, 1, 0, 9999);
    int ts = 10;
    const auto call = [&](dstd::StringView name, dstd::StringView cat,
                          dstd::StringView args) {
        text += event(name, cat, ts, 1, ts, 1,
                      dstd::fmt<R"("fhash":"h1",{})">(args));
        ++ts;
    };
    call("read", "POSIX", R"("ret":100)");
    call("read", "POSIX", R"("ret":-1)");
    call("preadv2", "POSIX", R"("ret":1000)");
    call("fread", "STDIO", R"("size":8,"count":10,"ret":5)");
    call("fread_unlocked", "STDIO", R"("size":2,"n":10,"ret":10)");
    call("fgetc", "STDIO", R"("ret":65)");
    call("fgetc", "STDIO", R"("ret":-1)");
    call("fgetc", "STDIO", R"("ret":"none")");
    call("fgets", "STDIO", R"("num":4096,"ret_len":7)");
    call("fscanf", "STDIO", R"("ret":3)");
    call("mmap", "POSIX", R"("length":4096,"address":140000000)");
    call("write", "POSIX", R"("ret":100)");
    call("fwrite", "STDIO", R"("size":4,"count":3,"ret":3)");
    call("fputs", "STDIO", R"("str_len":9,"ret":1)");
    call("fputs", "STDIO", R"("str_len":9,"ret":-1)");
    call("fputs", "STDIO", R"("str_len":3)");
    call("fgets", "STDIO", R"("num":4096)");
    call("fread", "STDIO", R"("size":8,"count":10,"ret":0)");
    call("fputc", "STDIO", R"("ret":90)");
    call("fprintf", "STDIO", R"("ret":20)");
    call("open64", "POSIX", R"("flags":0)");
    call("fstat", "POSIX", R"("ret":0)");
    call("unlink", "POSIX", R"("ret":0)");
    call("rename", "POSIX", R"("oldpath_hash":"h1","newpath_hash":"h2")");
    call("renameat2", "POSIX", R"("oldpath_hash":"h1","newpath_hash":"h2")");
    const auto g = extract({text});
    const auto check = [&](dstd::StringView path, dstd::StringView op,
                           std::uint64_t calls, std::uint64_t bytes) {
        CAPTURE(op);
        const auto* a = access_of(g, "1:1:0", path, op);
        REQUIRE(a != nullptr);
        CHECK(a->calls == calls);
        CHECK(a->bytes == bytes);
    };
    check("/data/f", "read", 13, 100 + 1000 + 40 + 20 + 1 + 7);
    check("/data/f", "write", 7, 100 + 12 + 9 + 3 + 1 + 20);
    check("/data/f", "open", 1, 0);
    check("/data/f", "meta", 1, 0);
    check("/data/f", "delete", 3, 0);
    check("/data/g", "write", 2, 0);
}

TEST_CASE("a relative path is read from the folder of its process") {
    const auto touch = [](int pid, int ts, dstd::StringView hash) {
        return event("write", "POSIX", ts, pid, ts, 1,
                     dstd::fmt<R"("fhash":"{}","ret":1)">(hash));
    };
    const auto start = [](int pid, dstd::StringView cwd) {
        return event("start", "dftracer", 0, pid, 1, 0,
                     dstd::fmt<R"("cwd":"{}")">(cwd));
    };
    const auto g = extract({
        // DFTracer writes the folder as a file record.
        file_hash(1, "/run/a", "c1") + start(1, "c1") +
            file_hash(1, "out/x.dat", "r1") + file_hash(1, ".", "dot") +
            file_hash(1, "../b/./y.dat", "up") + activity(1, 1, 10, 100) +
            touch(1, 11, "r1") + touch(1, 12, "dot") + touch(1, 13, "up"),
        // Older traces write it as a string record. Process 2 inherited the
        // record of r1 from process 1.
        record("SH", 2, R"("name":"/run/b/","value":"c2")") + start(2, "c2") +
            activity(1, 2, 10, 100) + touch(2, 11, "r1") +
            file_hash(2, "/run/b/y.dat", "abs") + touch(2, 12, "abs"),
        // No start record: the path has no known place.
        activity(1, 3, 10, 100) + touch(3, 11, "r1") + touch(3, 12, "nohash"),
        record("EH", 2, R"("id":"b","type":"d","uri":"/run/b/out/x.dat")"),
    });
    CHECK(paths_of(g) == Strings{"/run/a", "/run/a/out/x.dat",
                                 "/run/b/out/x.dat", "/run/b/y.dat"});
    CHECK(access_of(g, "1:1:10", "/run/a", "write") != nullptr);
    CHECK(access_of(g, "1:1:10", "/run/b/y.dat", "write") != nullptr);
    CHECK(access_of(g, "2:1:10", "/run/b/y.dat", "write") != nullptr);
    CHECK(access_of(g, "2:1:10", "/run/b/out/x.dat", "write") != nullptr);
    CHECK(g.stats.io_attributed == 7);
    // Only process 1 has a record of this file, and process 2 used it.
    REQUIRE(g.entity_files.size() == 1);
    CHECK(g.entity_files[0].entity == "b");
    CHECK(g.entity_files[0].fhash == "r1");
    CHECK(g.entity_files[0].path == "/run/b/out/x.dat");
}

TEST_CASE("two hashes of one file give one row") {
    const auto touch = [](int ts, dstd::StringView hash) {
        return event("write", "POSIX", ts, 1, ts, 1,
                     dstd::fmt<R"("fhash":"{}","ret":4)">(hash));
    };
    const auto g =
        extract({file_hash(1, "/run", "c") + file_hash(1, "x", "h2") +
                 file_hash(1, "/run/x", "h1") +
                 event("start", "dftracer", 0, 1, 1, 0, R"("cwd":"c")") +
                 activity(1, 1, 10, 100) + touch(11, "h2") + touch(12, "h1")});
    REQUIRE(g.accesses.size() == 1);
    CHECK(g.accesses[0].calls == 2);
    CHECK(g.accesses[0].bytes == 8);
    CHECK(g.accesses[0].fhash == "h1");
    REQUIRE(g.files.size() == 1);
    CHECK(g.files[0].fhash == "h1");
}

TEST_CASE("system files are left out unless all files are asked for") {
    const char* const noise[] = {
        "/x/a.py",         "/x/a.pyc",         "/x/liba.so",
        "/x/liba.so.1",    "/proc/1/maps",     "/sys/x",
        "/dev/null",       "/etc/passwd",      "/usr/lib/a",
        "/usr/lib64/a",    "/usr/share/a",     "/lib/a",
        "/lib64/a",        "/opt/rocm-6/a",    "/opt/cray/a",
        "/x/.cache/a",     "/x/__pycache__/a", "/x/site-packages/a",
        "/x/lib/python3/a"};
    const char* const kept[] = {"/data/in.h5", "/dev/shm/a", "/libdata/a"};
    dstd::String text = activity(1, 1, 0, 1000);
    int n = 0;
    const auto add = [&](dstd::StringView path) {
        const dstd::String hash = dstd::fmt<"h{}">(++n);
        text += file_hash(1, path, hash);
        text += event("read", "POSIX", n, 1, n, 1,
                      dstd::fmt<R"("fhash":"{}","ret":1)">(hash));
    };
    for (const char* p : noise) add(p);
    for (const char* p : kept) add(p);
    const auto g = extract({text});
    CHECK(paths_of(g) == Strings{"/data/in.h5", "/dev/shm/a", "/libdata/a"});
    CHECK(g.accesses.size() == 3);
    CHECK(g.stats.files_excluded == std::size(noise));

    ProvenanceOptions all;
    all.include_all_files = true;
    const auto every = extract({text}, all);
    CHECK(every.files.size() == std::size(noise) + 3);
    CHECK(every.stats.files_excluded == 0);

    ProvenanceOptions no_io;
    no_io.include_io = false;
    const auto none = extract({text}, no_io);
    CHECK(none.activities.size() == 1);
    CHECK(none.files.empty());
    CHECK(none.accesses.empty());
    CHECK(none.stats.io_events == 0);
}

TEST_CASE("an entity is linked to the files its uri names") {
    const auto entity = [](dstd::StringView id, dstd::StringView uri) {
        return record("EH", 1,
                      dstd::fmt<R"("id":"{}","type":"d","uri":"{}")">(id, uri));
    };
    const auto g = extract({
        entity("db", "/d/pdb70") + entity("dir", "/d/run/") +
            entity("file", "file:///d/run/x") +
            entity("host", "file://node1/d/run/x") + entity("s3", "s3://b/x") +
            entity("root", "/") + entity("rel", "/w/r.dat"),
        file_hash(1, "/d/pdb70_a3m.ffdata", "h1") +
            file_hash(1, "/d/pdb70.idx", "h2") +
            file_hash(1, "/d/pdb701", "h3") + file_hash(1, "/d/run/x", "h4") +
            file_hash(1, "/d/run/y.py", "h5") + file_hash(1, "/d/pdb70", "h6") +
            file_hash(1, "/w", "cwd") + file_hash(1, "r.dat", "h7") +
            event("start", "dftracer", 0, 1, 1, 0, R"("cwd":"cwd")"),
    });
    Strings links;
    for (const auto& l : g.entity_files)
        links.push_back(dstd::fmt<"{} {} {}">(l.entity, l.fhash, l.path));
    CHECK(links == Strings{"db h6 /d/pdb70", "db h2 /d/pdb70.idx",
                           "db h1 /d/pdb70_a3m.ffdata", "dir h4 /d/run/x",
                           "file h4 /d/run/x", "host h4 /d/run/x",
                           "rel h7 /w/r.dat"});
    CHECK(paths_of(g) == Strings{"/d/pdb70", "/d/pdb70.idx",
                                 "/d/pdb70_a3m.ffdata", "/d/run/x",
                                 "/w/r.dat"});
}

TEST_CASE("each file names its mount") {
    ProvenanceOptions options;
    options.mounts = {"/proj/a/", "/proj/a/deep", "", "/"};
    dstd::String text = activity(1, 1, 0, 1000);
    int n = 0;
    for (const char* p : {"/proj/a/x", "/proj/a/deep/y", "/proj/ab/z/w",
                          "/mnt/nnf/123/dir/f"}) {
        const dstd::String hash = dstd::fmt<"h{}">(++n);
        text += file_hash(1, p, hash);
        text += event("read", "POSIX", n, 1, n, 1,
                      dstd::fmt<R"("fhash":"{}","ret":1)">(hash));
    }
    const auto g = extract({text}, options);
    REQUIRE(g.files.size() == 4);
    CHECK(g.files[0].mount == "/mnt/nnf/123");
    CHECK(g.files[0].rel == "dir/f");
    CHECK(g.files[1].mount == "/proj/a/deep");
    CHECK(g.files[1].rel == "y");
    CHECK(g.files[2].mount == "/proj/a");
    CHECK(g.files[3].mount == "/proj/ab");
    CHECK(g.files[3].rel == "z/w");
    REQUIRE(g.mounts.size() == 4);
    CHECK(g.mounts[0].fstype == "rabbit");
    CHECK(g.mounts[1].fstype == "user");
    CHECK(g.mounts[3].fstype == "unknown");
}

TEST_CASE("a file takes the longest mount, then the first two parts") {
    ProvenanceOptions options;
    options.mounts = {"/", "/nx/lustre5", "/nx/lustre5/sub"};
    const auto split = [&](dstd::StringView path) {
        const auto g = extract(
            {activity(1, 1, 0, 1000) + file_hash(1, path, "h") +
             event("read", "POSIX", 1, 1, 1, 1, R"("fhash":"h","ret":1)")},
            options);
        REQUIRE(g.files.size() == 1);
        return dstd::fmt<"{} {}">(g.files[0].mount, g.files[0].rel);
    };
    CHECK(split("/nx/lustre5/u/f") == "/nx/lustre5 u/f");
    CHECK(split("/nx/lustre5/sub/f") == "/nx/lustre5/sub f");
    CHECK(split("/nx/lustre5") == "/nx/lustre5 .");
    CHECK(split("/nx/lustre5/") == "/nx/lustre5 .");
    CHECK(split("/nx/lustre55/f") == "/nx/lustre55 f");
    CHECK(split("/nx/WS2/me/f") == "/nx/WS2 me/f");
    CHECK(split("/nx/x") == "/nx/x .");
    CHECK(split("/nx") == "/nx .");
    CHECK(split("/mnt/nnf/12/a/b") == "/mnt/nnf/12 a/b");
    CHECK(split("/mnt/nnf/12") == "/mnt/nnf/12 .");
}

TEST_CASE("the JSON holds each name as it was written") {
    const auto g = extract({
        record("EH", 1,
               R"("id":"q\"\\","type":"a\nb\u0001","store":7,)"
               R"("uri":"/d/\u00e9\ud83d\ude00")") +
            event("n\\\"\\t", "app", 1, 1, 5, 1,
                  R"("relations":{"used":["q\"\\"],"generated":["\u00e9"]})") +
            file_hash(1, R"(/d/\u00e9\ud83d\ude00)", "h1") +
            event("read", "POSIX", 2, 1, 5, 1, R"("fhash":"h1","ret":3)"),
    });
    const dstd::String json = g.to_json();
    simdjson::dom::parser parser;
    simdjson::dom::element root;
    REQUIRE(parser.parse(simdjson::padded_string(json)).get(root) ==
            simdjson::SUCCESS);
    const auto text = [](simdjson::simdjson_result<simdjson::dom::element> v) {
        return dstd::String(v.get_string().value());
    };
    const auto entity = root["entities"].at(0);
    CHECK(text(entity["hash"]) == "q\"\\");
    CHECK(text(entity["type"]) == "a\nb\x01");
    CHECK(text(entity["uri"]) == "/d/\xc3\xa9\xf0\x9f\x98\x80");
    CHECK(entity["pids"].at(0).get_int64().value() == 1);
    const auto act = root["activities"].at(0);
    CHECK(text(act["name"]) == "n\"\t");
    CHECK(text(act["used"].at(0)) == "q\"\\");
    CHECK(text(act["generated"].at(0)) == "\xc3\xa9");
    CHECK(text(act["cat"]) == "app");
    CHECK(text(root["files"].at(0)["path"]) == "/d/\xc3\xa9\xf0\x9f\x98\x80");
    CHECK(root["accesses"].at(0)["bytes"].get_uint64().value() == 3);
    CHECK(text(root["entity_files"].at(0)["fhash"]) == "h1");
    CHECK(root["stats"]["activities"].get_uint64().value() == 1);
    CHECK(root["stats"]["dangling_hashes"].get_uint64().value() == 1);
    CHECK(root["stats"]["io_attributed"].get_uint64().value() == 1);
}
