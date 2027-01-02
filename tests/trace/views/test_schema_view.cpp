// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <type_traits>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

constexpr int RECORDS = 3000;

// Records of the sv_log schema, in time order: `ts_ms` is 1000 + i (absent
// for every 100th record), `took` is (i % 7) * 0.5 seconds, `worker` cycles
// w0..w2, `status` is "n/a" for every 11th record and an integer otherwise,
// and `tags` is an array written with and without spaces.
dstd::Path write_log(TestEnvironment& env) {
    const dstd::Path plain = env.dir() / "log.ndjson";
    {
        dftu_utils_test::FileOut out(plain);
        for (int i = 0; i < RECORDS; ++i) {
            out << R"({"op":")" << (i % 2 ? "read" : "write") << '"';
            if (i % 100 != 99) out << R"(,"ts_ms":)" << 1000 + i;
            out << R"(,"took":)" << (i % 7) * 0.5 << R"(,"worker":"w)" << i % 3
                << '"';
            if (i % 11 == 0)
                out << R"(,"status":"n/a")";
            else
                out << R"(,"status":)" << (i % 2 ? 200 : 404);
            if (i % 4 == 0)
                out << R"(,"tags":[ "a" , "b" ])";
            else if (i % 4 == 1)
                out << R"(,"tags":["a","b"])";
            else if (i % 4 == 2)
                out << R"(,"tags":[1,2])";
            else
                out << R"(,"tags":[1, 2.0])";
            out << "}\n";
        }
    }
    return gzip_and_index(plain, 16 * 1024);
}

void register_log_schema() {
    dftu_utils_test::ok_ref(dftracer::utils::trace::index::register_schema(
        "id: sv_log\n"
        "fields:\n"
        "  op: {type: string}\n"
        "  ts_ms: {type: int, role: time, unit: ms, optional: true}\n"
        "  took: {type: float, role: duration, unit: s}\n"
        "  worker: {type: string, role: entity}\n"
        "  status: {type: int, optional: true}\n"
        "  tags: {type: json, optional: true}\n"
        "  host: {type: string, path: meta.host, optional: true}\n",
        "test_schema_view"));
}

std::size_t rows(const View& v) {
    return dftu_utils_test::ok(v.collect().get()).num_rows();
}

}  // namespace

TEST_SUITE("SchemaView") {
    TEST_CASE("declared types fix the column types") {
        register_log_schema();
        TestEnvironment env(10);
        const auto gz = write_log(env);
        dstd::Map<dstd::String, dstd::String> types;
        for (const auto& c : dftu_utils_test::ok(view_of(gz).column_info()))
            types[dstd::String(c.name)] = dstd::String(c.type);
        CHECK(types["status"] == "int64");
        CHECK(types["took"] == "float64");
        CHECK(types["tags"] == "json");

        const auto df =
            dftu_utils_test::ok(view_of(gz).select({"status"}).collect().get());
        REQUIRE(df.num_rows() == RECORDS);
        CHECK(df.columns[0].type() == dataframe::TypeId::Int64);
        CHECK(df.columns[0].null_count() == (RECORDS + 10) / 11);
    }

    TEST_CASE("a json field reads as canonical text and compares by json()") {
        register_log_schema();
        TestEnvironment env(10);
        const auto gz = write_log(env);
        const auto df =
            dftu_utils_test::ok(view_of(gz).select({"tags"}).collect().get());
        REQUIRE(df.num_rows() == RECORDS);
        dstd::Set<dstd::String> texts;
        for (std::int64_t i = 0; i < 4; ++i)
            texts.insert(dstd::String(df.columns[0].string_at(i)));
        CHECK(texts == dstd::Set<dstd::String>{R"(["a","b"])", "[1,2]"});
        CHECK(rows(view_of(gz).duql(R"(json(tags) == '["a","b"]')")) ==
              RECORDS / 2);
        CHECK(rows(view_of(gz).duql(R"(json(tags) == "[1,2]")")) ==
              RECORDS / 2);
        CHECK(rows(view_of(gz).duql(R"(json(tags) != "[1,2]")")) ==
              RECORDS / 2);
        CHECK(rows(view_of(gz).duql(R"(tags == "[1,2]")")) == 0);
        CHECK(rows(view_of(gz).duql("len(tags) == 2")) == RECORDS);
    }

    TEST_CASE("time operations read the schema's roles") {
        register_log_schema();
        TestEnvironment env(10);
        const auto gz = write_log(env);
        std::size_t timed = 0, in_range = 0;
        for (int i = 0; i < RECORDS; ++i) {
            if (i % 100 == 99) continue;
            ++timed;
            in_range += 1000 + i >= 2000 && 1000 + i < 2500;
        }
        // ts_ms 2000..2499 is 2,000,000..2,499,999 microseconds.
        CHECK(rows(view_of(gz).time_range(2000000, 2500000)) == in_range);

        struct Null : ExportSink {
            void write(dstd::StringView) override {}
        } sink;
        const auto stats = dftu_utils_test::ok(
            view_of(gz).time_range(2000000, 2500000).sink_json(sink).get());
        CHECK(stats.events_matched == in_range);
        CHECK(stats.chunks_skipped > 0);

        const auto buckets =
            dftu_utils_test::ok(view_of(gz)
                                    .time_bucket(1000000)
                                    .agg({{AggOp::Count, "", "n"}})
                                    .collect()
                                    .get());
        // ts_ms 1000..3999 falls in the 1 s buckets starting at 1, 2 and 3 s.
        const auto per_bucket = bucket_counts_of(buckets);
        CHECK(per_bucket ==
              dstd::Map<std::int64_t, std::int64_t>{
                  {1000000, 990}, {2000000, 990}, {3000000, 990}});

        // Busy time is the union of [ts, ts + took) over the timed records.
        std::int64_t busy = 0, end = 0;
        for (int i = 0; i < RECORDS; ++i) {
            if (i % 100 == 99) continue;
            const std::int64_t t = (1000 + i) * 1000;
            const std::int64_t e = t + (i % 7) * 500000;
            if (e <= end) continue;
            busy += e - std::max(t, end);
            end = e;
        }
        const auto occ = dftu_utils_test::ok(
            view_of(gz).agg({{AggOp::Busy, "", "busy"}}).collect().get());
        const auto& bc = occ.columns[occ.column_index("busy")];
        CHECK(bc.values<double>()[0] ==
              doctest::Approx(static_cast<double>(busy)));

        const auto tree = run(
            view_of(gz).call_tree({"pid", "tid"}, "ts", "dur", "op").collect());
        CHECK(tree.num_rows() == timed);
        dstd::Set<std::int64_t> lanes;
        const auto& pid = tree.columns[tree.column_index("pid")];
        for (const std::int64_t v : pid.values<std::int64_t>()) lanes.insert(v);
        CHECK(lanes.size() == 3);
        // Times come back in the role units: took is in seconds.
        double max_dur = 0;
        const auto& dur = tree.columns[tree.column_index("dur")];
        REQUIRE(dur.type() == dftracer::utils::dataframe::TypeId::Float64);
        for (const double v : dur.values<double>())
            max_dur = std::max(max_dur, v);
        CHECK(max_dur == 3.0);
    }

    TEST_CASE("the planned types of a call tree are those of its rows") {
        register_log_schema();
        TestEnvironment env(10);
        const auto agree = [](const dataframe::LazyFrame& tree,
                              std::size_t rows_wanted) {
            const dataframe::Schema planned = tree.output_schema();
            const dataframe::DataFrame got = run(tree.collect());
            CHECK(got.num_rows() == rows_wanted);
            REQUIRE(planned.fields.size() == got.names.size());
            for (std::size_t i = 0; i < got.names.size(); ++i) {
                CAPTURE(got.names[i]);
                CHECK(planned.fields[i].name == got.names[i]);
                CHECK(planned.fields[i].type.id == got.columns[i].type());
            }
        };
        agree(view_of(write_log(env))
                  .call_tree({"pid", "tid"}, "ts", "dur", "op"),
              RECORDS - RECORDS / 100);

        const dstd::Path plain = env.dir() / "late.pfw";
        {
            dftu_utils_test::FileOut out(plain);
            out << "[\n"
                   R"({"name":"a","cat":"c","pid":1,"tid":1,"ph":1,)"
                   R"("ts":9223372036854775808,"dur":5,"args":{"at":-3}})"
                   "\n";
        }
        const View late = view_of(gzip_pfw(plain));
        agree(late.call_tree(), 1);
        agree(late.call_tree({"pid", "tid"}, "args.at", "dur", "name"), 1);
        agree(late.filter(ok(duql::Query::from_string("pid == 2"))).call_tree(),
              0);
    }

    TEST_CASE("a declared field takes very large integers and their text") {
        register_log_schema();
        TestEnvironment env(10);
        const dstd::Path plain = env.dir() / "large.ndjson";
        {
            dftu_utils_test::FileOut out(plain);
            for (
                const char* fields :
                {R"("took":18446744073709551616,"status":"9223372036854775808")",
                 R"("took":-9223372036854775809,"status":"18446744073709551615")",
                 R"("took":"18446744073709551616","status":"7")"})
                out << R"({"op":"read","worker":"w0","ts_ms":5,)" << fields
                    << "}\n";
        }
        const View v = view_of(gzip_and_index(plain, 16 * 1024));
        const auto df =
            dftu_utils_test::ok(v.select({"took", "status"}).collect().get());
        const auto& took = df.column("took");
        REQUIRE(took.type() == dataframe::TypeId::Float64);
        CHECK(took.null_count() == 0);
        dstd::Set<double> seconds;
        for (const double s : took.values<double>()) seconds.insert(s);
        CHECK(seconds == dstd::Set<double>{-9223372036854775809.0,
                                           18446744073709551616.0});
        const auto& status = df.column("status");
        REQUIRE(status.type() == dataframe::TypeId::Uint64);
        CHECK(status.null_count() == 0);
        dstd::Set<std::uint64_t> codes;
        for (const std::uint64_t c : status.values<std::uint64_t>())
            codes.insert(c);
        CHECK(codes == dstd::Set<std::uint64_t>{7, 9223372036854775808ULL,
                                                18446744073709551615ULL});
        // Too long for the duration of an event, which then has none.
        const auto busy = dftu_utils_test::ok(
            v.agg({{AggOp::Busy, "", "busy"}}).collect().get());
        CHECK(busy.column("busy").values<double>()[0] == 0.0);
    }

    TEST_CASE("buckets from the first time start at the only time of a file") {
        register_log_schema();
        TestEnvironment env(10);
        const dstd::Path plain = env.dir() / "one.ndjson";
        {
            dftu_utils_test::FileOut out(plain);
            out << R"({"op":"read","ts_ms":17,"took":1,"worker":"w0"})"
                << "\n";
        }
        const auto df =
            dftu_utils_test::ok(view_of(gzip_and_index(plain, 16 * 1024))
                                    .time_bucket_min(10000)
                                    .agg({{AggOp::Count, "", "n"}})
                                    .collect()
                                    .get());
        CHECK(bucket_counts_of(df) ==
              dstd::Map<std::int64_t, std::int64_t>{{17000, 1}});
    }

    TEST_CASE("a saved view holds the records with no time too") {
        register_log_schema();
        TestEnvironment env(10);
        const View v = view_of(write_log(env)).duql("worker == \"w0\"");
        const View saved = v.views_root(env.dir() / "views");
        dftu_utils_test::ok(saved.time_bucket(1000000).materialize().get());
        CHECK(dftu_utils_test::ok(saved.mv_source()).size() == 1);
        const auto written = [](const View& read) {
            StringSink sink;
            dftu_utils_test::ok(read.sink_json(sink).get());
            return sink.lines().size();
        };
        CHECK(written(saved) == RECORDS / 3);
        CHECK(written(saved.time_range(0, 1e9)) ==
              written(v.time_range(0, 1e9)));
    }

    TEST_CASE("exports of several scans write to a sink one at a time") {
        register_log_schema();
        TestEnvironment env(10);
        const View v = view_of(write_log(env)).duql("status == 200");
        struct OneAtATime final : ExportSink {
            std::atomic<int> inside{0};
            std::atomic<int> overlaps{0};
            void write(dstd::StringView) override {
                if (inside.fetch_add(1) != 0) ++overlaps;
                std::this_thread::sleep_for(std::chrono::microseconds(20));
                --inside;
            }
            void flush() override { write(""); }
        } sink;
        struct Bytes final : ExportSink {
            std::size_t bytes = 0;
            void write(dstd::StringView data) override { bytes += data.size(); }
        };
        CHECK(std::is_nothrow_copy_constructible_v<Bytes>);
        CHECK(std::is_nothrow_copy_assignable_v<Bytes>);
        const auto start = [&](const View& read) {
            return default_runtime().submit(
                read.sink_json(sink, LAZY).collect());
        };
        auto first = start(v);
        auto second = start(v.time_range(0, 1e9));
        dftu_utils_test::ok(first.get());
        dftu_utils_test::ok(second.get());
        CHECK(sink.overlaps == 0);
    }

    TEST_CASE("the schema tree shows observed paths and declared fields") {
        register_log_schema();
        TestEnvironment env(10);
        const auto gz = write_log(env);
        dstd::Map<dstd::String, SchemaLeaf> tree;
        for (auto& leaf : dftu_utils_test::ok(view_of(gz).schema_tree()))
            tree[dstd::String(leaf.path)] = std::move(leaf);
        REQUIRE(tree.count("status"));
        CHECK(tree["status"].type == "mixed");
        CHECK(tree["status"].declared_type == "int");
        CHECK(tree["status"].count == RECORDS);
        CHECK(tree["ts_ms"].count == RECORDS - RECORDS / 100);
        CHECK(tree["tags.0"].type == "mixed");
        CHECK(tree["tags"].declared_type == "json");
        CHECK_FALSE(tree["tags"].count.has_value());
        CHECK(tree["meta.host"].field == "host");
        CHECK(tree["meta.host"].count == 0);
        CHECK(tree["meta.host"].type.empty());
        CHECK(tree["op"].field == "op");
        const SchemaLeaf host_leaf[] = {tree["meta.host"]};
        CHECK(dstd::String(schema_tree_json(host_leaf)) ==
              R"([{"path":"meta.host","type":null,"count":0,"field":"host",)"
              R"("declared_type":"string"}])");
    }
}
