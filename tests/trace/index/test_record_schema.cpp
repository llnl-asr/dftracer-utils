// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <index_test_helpers.h>
#include <refused_lines.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/index/trace_index_helpers.h>

#include <algorithm>

using namespace dftracer::utils;
using trace_index_helpers::count_rows;
using namespace dftracer::utils::trace::index;

namespace {

const char* OPS[] = {"read", "write", "open", "close"};

// Generic NDJSON over small gzip members: `op` is constant for runs of 400
// records, so chunks hold disjoint ops; `io.off` grows with the record.
dstd::Path write_ndjson(dstd::PathView dir, int records) {
    dstd::String out;
    for (int i = 0; i < records; ++i)
        dstd::fmt_append<
            "{\"host\":\"n{}\",\"lat\":{}.5,\"op\":\"{}\",\"io\":{\"off\":{}},"
            "\"hosts\":[\"h1\",\"h2\"],\"ok\":{}}\n">(
            out, i % 3, i % 17, OPS[(i / 400) % 4], i,
            (i % 2 ? "true" : "false"));
    return trace_index_helpers::write_multimember_gz(dir, "generic.ndjson", out,
                                                     8 * 1024);
}

trace::index::IndexerOptions options(dstd::PathView dir,
                                     dstd::String schema = "") {
    trace::index::IndexerOptions o;
    o.index_dir = dstd::Path(dir);
    o.schema = std::move(schema);
    return o;
}

}  // namespace

TEST_SUITE("Schemas") {
    TEST_CASE("the built-in hashes are the ones existing indexes hold") {
        // A change here marks every existing index stale. dftracer's covers
        // its source, whose row sets an older index does not hold.
        CHECK(dftu_utils_test::ok_ref(trace::index::get_schema("dftracer"))
                  .params_hash() == 3999216331681324496ULL);
        CHECK(dftu_utils_test::ok_ref(trace::index::get_schema("generic"))
                  .params_hash() == 7825305221053757732ULL);
    }

    TEST_CASE("detection picks the most specific matching schema") {
        const dstd::Vector<dstd::StringView> dft = {
            R"({"id":1,"name":"read","cat":"POSIX","ph":1,"ts":1})", "[",
            R"({"name":"FH","ph":4,"args":{"name":"/a","value":"1"}})"};
        const dstd::Vector<dstd::StringView> plain = {R"({"op":"read"})",
                                                      R"({"op":"write"})"};
        const dstd::Vector<dstd::StringView> mixed = {
            R"({"name":"read","ph":1})", R"({"op":"read"})"};
        CHECK(dftu_utils_test::ok_ref(detect_schema(dft)).id == "dftracer");
        CHECK(dftu_utils_test::ok_ref(detect_schema(plain)).id == "generic");
        CHECK(dftu_utils_test::ok_ref(detect_schema(mixed)).id == "generic");
        CHECK(dftu_utils_test::ok_ref(detect_schema({})).id == "generic");
        CHECK(dftu_utils_test::ok_ref(trace::index::get_schema("generic"))
                  .require.empty());
        CHECK(dftu_utils_test::ok_ref(trace::index::get_schema("dftracer"))
                  .params_hash() !=
              dftu_utils_test::ok_ref(trace::index::get_schema("generic"))
                  .params_hash());
        dftu_utils_test::expect_error(trace::index::get_schema("nope"),
                                      common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("detection reads the lines the DOM parser refuses") {
        dstd::Vector<dstd::String> owned;
        // The record parser reads a 24-digit integer, kind 2.
        for (int k : {0, 1, 3, 4, 5})
            owned.push_back(dftu_utils_test::refused_line(
                k, R"("id":1,"name":"read","cat":"POSIX","ph":1,"ts":1)"));
        dstd::Vector<dstd::StringView> lines(owned.begin(), owned.end());
        CHECK(dftu_utils_test::ok_ref(detect_schema(lines)).id == "dftracer");
    }

    TEST_CASE("a file's schema is detected from its first lines") {
        dftu_utils_test::TestEnvironment env(10);
        CHECK(dftu_utils_test::ok_ref(trace::index::detect_file_schema(
                                          env.create_dft_test_gzip_file(50)))
                  .id == "dftracer");
        CHECK(dftu_utils_test::ok_ref(
                  trace::index::detect_file_schema(write_ndjson(env.dir(), 50)))
                  .id == "generic");
    }

    TEST_CASE("zeros around the members do not change the schema") {
        const dftu_utils_test::TestEnvironment env(1);
        const dstd::Path gz = env.dir() / "t.pfw.gz";
        // The first member ends in a line, so both decide the schema.
        const auto member = [&](dstd::StringView text) {
            REQUIRE(!dftu_utils_test::write_gz_trace(gz, text).empty());
            return dstd::fs::read_file(gz).value();
        };
        const dstd::String meta =
            R"({"name":"FH","cat":"dftracer","pid":1,"tid":1,"ph":"M"})";
        const dstd::String event =
            R"({"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1,"dur":1,)"
            R"("ph":"X"})";
        const dstd::String first = member("[\n" + meta + "\n" + event);
        const dstd::String second = member("\n" + event + "\n");
        for (const std::size_t size : {1u, 20u, 200'000u}) {
            CAPTURE(size);
            const dstd::String zeros(size, '\0');
            for (const auto& bytes :
                 {first + second, zeros + first + second,
                  first + zeros + second, member("") + zeros + first}) {
                REQUIRE(dstd::fs::write_file(gz, bytes).has_value());
                CHECK(dftu_utils_test::ok(trace::index::detect_file_schema(gz))
                          ->id == "dftracer");
            }
        }
    }

    TEST_CASE("generic NDJSON is indexed and pruned by path") {
        dftu_utils_test::TestEnvironment env(10);
        const auto trace = write_ndjson(env.dir(), 4000);
        const auto dir = env.dir() / "idx";
        auto ix = dftu_utils_test::ok(trace::index::Indexer::open(
            {dstd::String(trace.str())}, options(dir)));
        CHECK(dftu_utils_test::ok(ix.build()).indexed == 1);
        const auto files = dftu_utils_test::ok(ix.files());
        REQUIRE(files.size() == 1);
        CHECK(files[0].schema == "generic");

        {
            const auto snapshot = dftu_utils_test::ok(
                trace::index::plan::open_snapshot(files[0].index_path));
            const auto file = dftu_utils_test::index_take(
                snapshot.file(fileio::get_logical_path(trace)));
            REQUIRE(file.has_value());
            dstd::Map<dstd::String, trace::index::store::PathStat> cat;
            for (auto& [p, st] :
                 dftu_utils_test::ok(trace::index::catalog(snapshot, *file)))
                cat.emplace(dstd::String(p.data(), p.size()), st);
            for (const char* p :
                 {"op", "host", "lat", "io.off", "hosts.0", "hosts.1", "ok"})
                CHECK_MESSAGE(cat.count(p), p);
            CHECK(cat.at("op").count == 4000);
            CHECK(cat.at("ok").type == trace::index::store::PathType::Bool);
            const auto blooms = dftu_utils_test::ok(trace::index::paths(
                snapshot, *file, trace::index::store::IndexExtension::Bloom));
            const auto has = [&](dstd::StringView name) {
                return std::any_of(
                    blooms.begin(), blooms.end(), [&](const auto& b) {
                        return dstd::StringView(b.data(), b.size()) == name;
                    });
            };
            CHECK(has("op"));
            CHECK(!has("cat"));
            // Records without a metadata phase: every chunk counts none.
            const auto meta =
                dftu_utils_test::ok(trace::index::chunk_meta(snapshot, *file));
            REQUIRE(meta.has_value());
            CHECK(!meta->empty());
            for (const auto& [chunk, m] : *meta) CHECK(m.records == 0);
        }

        for (const char* q : {R"(op == "read")", "io.off > 3500",
                              R"(host == "n1" and op == "close")", "lat < 2"}) {
            CAPTURE(q);
            const auto full = count_rows(trace, dir, q, true);
            CHECK(full > 0);
            CHECK(count_rows(trace, dir, q, false) == full);
        }
        const auto explained =
            dftu_utils_test::ok(ix.explain(R"(op == "read")"));
        REQUIRE(explained.size() == 1);
        CHECK(explained[0].read.size() < explained[0].chunks);
    }

    TEST_CASE("a forced schema rebuilds a file indexed under another") {
        dftu_utils_test::TestEnvironment env(10);
        const auto trace = env.create_dft_test_gzip_file(200);
        const auto dir = env.dir() / "idx";
        dftu_utils_test::ok(
            dftu_utils_test::ok(trace::index::Indexer::open(
                                    {dstd::String(trace.str())}, options(dir)))
                .build());
        CHECK(dftu_utils_test::ok(
                  dftu_utils_test::ok(
                      trace::index::Indexer::open({dstd::String(trace.str())},
                                                  options(dir)))
                      .files())[0]
                  .schema == "dftracer");
        auto forced = dftu_utils_test::ok(trace::index::Indexer::open(
            {dstd::String(trace.str())}, options(dir, "generic")));
        CHECK(dftu_utils_test::ok(forced.status()).needs_work.size() == 1);
        CHECK(dftu_utils_test::ok(forced.build()).indexed == 1);
        CHECK(dftu_utils_test::ok(forced.files())[0].schema == "generic");
        // Detection accepts the recorded schema rather than rebuilding.
        CHECK(dftu_utils_test::ok(
                  dftu_utils_test::ok(
                      trace::index::Indexer::open({dstd::String(trace.str())},
                                                  options(dir)))
                      .status())
                  .needs_work.empty());
        dftu_utils_test::expect_error(
            trace::index::Indexer::open({dstd::String(trace.str())},
                                        options(dir, "nope")),
            common::ErrorCode::InvalidArgument);
    }
}
