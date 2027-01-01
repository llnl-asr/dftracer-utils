// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

std::int64_t count_rows_in_phase(dstd::PathView gz, Phase ph,
                                 dstd::StringView q) {
    return run(view_of(gz).phase(ph).duql(q).collect()).num_rows();
}

struct QueryRows {
    dstd::StringView query;
    std::int64_t rows;
};

template <std::size_t N>
void check_event_rows(dstd::PathView gz, const QueryRows (&expected)[N]) {
    for (const auto& row : expected) {
        CAPTURE(row.query);
        CHECK(count_rows_in_phase(gz, Phase::Events, row.query) == row.rows);
    }
}

// A plain trace of read events, one per index the case writes, whose `key`
// argument reads whatever the case gives it. index() returns the trace gzipped
// and indexed at 16 KB, as the chunk pruner tests need.
class ArgTrace {
   public:
    ArgTrace(TestEnvironment& env, dstd::StringView name, dstd::StringView key)
        : key_(key), path_(env.dir() / name), out_(path_) {}

    // Event `i`, its `key` argument reading `value`.
    void value(int i, dstd::StringView value) {
        out_ << R"({"name":"read","cat":"POSIX","pid":1,"tid":7,"ts":)"
             << 1000 + i * 10 << R"(,"dur":10,"ph":1,"args":{")" << key_
             << R"(":)" << value << "}}\n";
    }

    dstd::Path index() {
        out_.close();
        return gzip_and_index(path_, 16 * 1024);
    }

   private:
    dstd::StringView key_;
    dstd::Path path_;
    dftu_utils_test::FileOut out_;
};

}  // namespace

TEST_SUITE("View unified F filter") {
    TEST_CASE("F predicate pushes down like the query DSL") {
        const auto& s = shared_trace();
        StringSink sink;
        auto stats = dftu_utils_test::ok(
            View::from_file(dstd::Path(s.gz), s.idx)
                .filter(dataframe::field::F("cat") == "POSIX")
                .sink_json(sink)
                .get());

        auto lines = sink.lines();
        CHECK(lines.size() == 30);
        CHECK(count_containing(lines, "POSIX") == 30);
        CHECK(count_containing(lines, "STDIO") == 0);
        CHECK(stats.events_matched == 30);
    }

    TEST_CASE("F numeric comparison filters events") {
        const auto& s = shared_trace();
        StringSink sink;
        // POSIX dur is 10..39, STDIO dur is 20..39; dur >= 30 keeps a subset.
        dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                .filter(dataframe::field::F("dur") >= 30)
                                .sink_json(sink)
                                .get());
        CHECK(sink.lines().size() > 0);
        CHECK(sink.lines().size() < 50);
    }

    TEST_CASE("args keys named like fixed fields do not replace their zones") {
        // Events carry args.pid, args.tid and args.dur unlike their top-level
        // fields, and aggregated records hold only args.dur, which `dur`
        // reads for them. Pruning must answer as a full scan does.
        TestEnvironment env(10);
        const dstd::Path plain = env.dir() / "shadow.pfw";
        {
            dftu_utils_test::FileOut out(plain);
            for (int i = 0; i < 4000; ++i)
                out << R"({"name":"read","cat":"POSIX","pid":1,"tid":7,"ts":)"
                    << 1000 + i * 10 << R"(,"dur":)" << 1000 + i
                    << R"(,"ph":1,"args":{"pid":)" << 900 + i % 3
                    << R"(,"tid":5000,"dur":)" << i % 100 << "}}\n";
            for (int i = 0; i < 400; ++i)
                out << R"({"name":"mmap","cat":"POSIX","pid":1,"tid":7,"ts":)"
                    << 1000 + i * 100 << R"(,"ph":3,"args":{"dur":)" << i % 100
                    << R"(,"dft_cnt":2}})" << "\n";
        }
        const dstd::Path gz = gzip_and_index(plain, 16 * 1024);
        auto count = [&](Phase ph, dstd::StringView q) {
            return count_rows_in_phase(gz, ph, q);
        };
        CHECK(count(Phase::Events, "dur >= 4500") == 500);
        CHECK(count(Phase::Events, "tid == 7") == 4000);
        CHECK(count(Phase::Events, "pid == 1") == 4000);
        CHECK(count(Phase::Any, "dur <= 49") == 200);
    }

    TEST_CASE("typed value hashes prune only what the evaluator rejects") {
        // args.size is an int in the first members, a double in the next and a
        // string in the last, so every chunk holds one type. The counts are
        // those of a scan: the evaluator compares ints and doubles as numbers
        // and never equates a string with a number.
        TestEnvironment env(10);
        ArgTrace trace(env, "typed.pfw", "size");
        for (int i = 0; i < 3000; ++i) trace.value(i, "5");
        for (int i = 3000; i < 6000; ++i)
            trace.value(i, i % 2 == 0 ? "5.5" : "7.0");
        for (int i = 6000; i < 9000; ++i)
            trace.value(i, i % 2 == 0 ? "\"5\"" : "\"7\"");
        const dstd::Path gz = trace.index();
        const QueryRows expected[] = {
            {"args.size == 5", 3000},
            {"args.size == 5.0", 3000},
            {"args.size == 5.5", 1500},
            {"args.size == 7", 1500},
            {"args.size == 7.0", 1500},
            {"args.size == 5.25", 0},
            {R"(args.size == "5")", 1500},
            {R"(args.size == "7")", 1500},
            {R"(args.size == "5.5")", 0},
            {"args.size in [5, 7]", 4500},
            {"pid == 1", 9000},
            {"pid == 1.0", 9000},
            {R"(pid == "1")", 0},
            {"tid == 7", 9000},
            {"tid == 8", 0},
        };
        check_event_rows(gz, expected);
    }

    TEST_CASE("a zone keeps the real value of a small double") {
        // A chunk of doubles near 1e-7 must not be pruned as if they were 0.
        TestEnvironment env(10);
        ArgTrace trace(env, "small.pfw", "lat");
        const char* small[] = {"1e-7", "2e-7", "3e-7"};
        for (int i = 0; i < 3000; ++i) trace.value(i, small[i % 3]);
        for (int i = 3000; i < 6000; ++i)
            trace.value(i, i % 2 == 0 ? "5.0" : "6.5");
        const dstd::Path gz = trace.index();
        const QueryRows expected[] = {
            {"args.lat > 1.5e-7", 5000}, {"args.lat >= 3e-7", 4000},
            {"args.lat < 1.5e-7", 1000}, {"args.lat < 1e-7", 0},
            {"args.lat == 2e-7", 1000},
        };
        check_event_rows(gz, expected);
    }

    TEST_CASE("a zone over ints and doubles prunes by exact numbers") {
        // Chunk A holds ints, chunk B ints and doubles in one path.
        TestEnvironment env(10);
        ArgTrace trace(env, "mixed_num.pfw", "v");
        const char* ints[] = {"1", "2", "3"};
        for (int i = 0; i < 3000; ++i) trace.value(i, ints[i % 3]);
        for (int i = 3000; i < 6000; ++i)
            trace.value(i, i % 2 == 0 ? "2.5" : "7");
        const dstd::Path gz = trace.index();
        const QueryRows expected[] = {
            {"args.v > 3.5", 1500},  {"args.v < 2.5", 2000},
            {"args.v >= 3", 2500},   {"args.v == 2.5", 1500},
            {"args.v == 7.0", 1500}, {"args.v == 4", 0},
            {"args.v > 7", 0},
        };
        check_event_rows(gz, expected);
    }

    TEST_CASE("a negated predicate keeps the events its positive form drops") {
        // Regression: the chunk pruner answered a NotNode with the set
        // difference of its operand's MAY-match chunks, but a chunk holding
        // events on both sides of `dur >= 30` is a may-match for the operand
        // AND holds matches for the negation. The difference dropped every
        // such chunk, so this exported nothing at all.
        const auto& s = shared_trace();

        StringSink pos;
        dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                .filter(dataframe::field::F("dur") >= 30)
                                .sink_json(pos)
                                .get());

        StringSink neg;
        dftu_utils_test::ok(View::from_file(dstd::Path(s.gz), s.idx)
                                .filter(!(dataframe::field::F("dur") >= 30))
                                .sink_json(neg)
                                .get());

        StringSink all;
        dftu_utils_test::ok(
            View::from_file(dstd::Path(s.gz), s.idx).sink_json(all).get());

        CHECK(pos.lines().size() > 0);
        CHECK(neg.lines().size() > 0);
        // The two halves partition the trace exactly.
        CHECK(pos.lines().size() + neg.lines().size() == all.lines().size());
    }

    TEST_CASE("non-pushable F predicate is an error kept at filter") {
        const auto& s = shared_trace();
        View base = View::from_file(dstd::Path(s.gz), s.idx);
        const View refused = base.filter(
            (dataframe::field::F("dur") + dataframe::field::F("ts")) > 3);
        dftu_utils_test::expect_error(
            refused.status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("a query text reads the fields the scan makes") {
        const auto& s = shared_trace();
        const View base = View::from_file(dstd::Path(s.gz), s.idx);
        for (const char* text :
             {"io_cat == 1", "io_cat == 6", "io_cat in [1, 7]",
              "acc_pat == '0'", "acc_pat == '1'"}) {
            CAPTURE(text);
            CHECK(run(base.filter(Query::from_string(text).value())
                          .lazy()
                          .collect())
                      .num_rows() ==
                  run(base.duql(dstd::fmt<"where {}">(text)).lazy().collect())
                      .num_rows());
        }
        CHECK(run(base.filter(Query::from_string("acc_pat == '0'").value())
                      .lazy()
                      .collect())
                  .num_rows() == run(base.lazy().collect()).num_rows());
    }
}
