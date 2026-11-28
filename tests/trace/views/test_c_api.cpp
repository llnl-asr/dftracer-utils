// SPDX-License-Identifier: MIT
// The trace View C ABI (dftu_view_*): every builder/terminal run through the
// C handle must agree with the equivalent dftracer::utils::trace::views::View
// call, and a builder must never consume its input.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/c_api.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <fstream>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;
using namespace dftracer::utils::trace::views;
using namespace dftu_utils_test;
using namespace test_view_common;

namespace {

// Widens a FLAT numeric column's row `row` to double regardless of its
// stored width, matching test_view_common.h's bnum() so a value can be
// compared across the C ABI and C++ result the same test derives.
double abi_num(dftu_dataframe* df, std::int64_t row, dstd::CStringView name) {
    dftu_series* c = dftu_dataframe_column(df, name.c_str());
    REQUIRE(c != nullptr);
    double v = 0.0;
    switch (dftu_series_type(c)) {
        case DFTU_TYPE_INT64:
            v = static_cast<double>(
                static_cast<const std::int64_t*>(dftu_series_data(c))[row]);
            break;
        case DFTU_TYPE_UINT64:
            v = static_cast<double>(
                static_cast<const std::uint64_t*>(dftu_series_data(c))[row]);
            break;
        case DFTU_TYPE_INT32:
            v = static_cast<double>(
                static_cast<const std::int32_t*>(dftu_series_data(c))[row]);
            break;
        case DFTU_TYPE_UINT32:
            v = static_cast<double>(
                static_cast<const std::uint32_t*>(dftu_series_data(c))[row]);
            break;
        case DFTU_TYPE_FLOAT64:
            v = static_cast<const double*>(dftu_series_data(c))[row];
            break;
        default:
            // A key column is text; reading it as a number would read past
            // its bytes. Compare it with abi_str.
            dftu_series_free(c);
            FAIL("abi_num: column '" << name << "' is not numeric");
            return 0.0;
    }
    dftu_series_free(c);
    return v;
}

dstd::String abi_str(dftu_dataframe* df, std::int64_t row,
                     dstd::CStringView name) {
    dftu_series* c = dftu_dataframe_column(df, name.c_str());
    REQUIRE(c != nullptr);
    std::int64_t len = 0;
    const char* data = dftu_series_string_at(c, row, &len);
    dstd::String s(data ? data : "", static_cast<std::size_t>(len));
    dftu_series_free(c);
    return s;
}

View view_over(dstd::CStringView gz, dstd::CStringView idx) {
    return View::from_file(dstd::String(gz), dstd::String(idx));
}

// Exports `gz` once so its index exists; returns the index path.
dstd::String export_and_index(dstd::CStringView gz) {
    dstd::String idx = dstd::String(determine_index_path(gz, ""));
    StringSink sink;
    dftu_utils_test::ok(view_over(gz, idx).sink_json(sink).get());
    return idx;
}

dftu_view* open_view(dstd::CStringView gz, dstd::CStringView idx) {
    const char* paths[1] = {gz.c_str()};
    const char* idxs[1] = {idx.c_str()};
    dftu_view* v = dftu_view_from_files(paths, idxs, 1);
    REQUIRE(v != nullptr);
    return v;
}

void expect_two_rows_like(dftu_dataframe* df,
                          const dataframe::DataFrame& cpp_df) {
    REQUIRE(dftu_dataframe_num_rows(df) == cpp_df.num_rows());
    REQUIRE(dftu_dataframe_num_rows(df) == 2);
}

dftu_view* filter_posix(dftu_view* base) {
    dftu_duql* q = dftu_duql_cmp_str("cat", DFTU_DUQL_CMP_EQ, "POSIX");
    REQUIRE(q != nullptr);
    dftu_view* filtered = dftu_view_filter(base, q);
    dftu_duql_free(q);
    REQUIRE(filtered != nullptr);
    return filtered;
}

template <std::size_t N>
void check_abi_strs(dftu_dataframe* df, const dataframe::DataFrame& want,
                    const dstd::CStringView (&cols)[N]) {
    for (std::int64_t i = 0; i < want.num_rows(); ++i)
        for (const auto col : cols) {
            CAPTURE(col);
            CHECK(abi_str(df, i, col) == bstr(want, i, col));
        }
}

template <std::size_t N>
void check_abi_nums(dftu_dataframe* df, const dataframe::DataFrame& want,
                    const dstd::CStringView (&cols)[N]) {
    for (std::int64_t i = 0; i < want.num_rows(); ++i)
        for (const auto col : cols) {
            CAPTURE(col);
            CHECK(abi_num(df, i, col) == bnum(want, i, col));
        }
}

// A view grouped by `key`, aggregated with `agg` and collected, freed in
// reverse order of creation.
struct GroupedAgg {
    dftu_view* v = nullptr;
    dftu_view* grouped = nullptr;
    dftu_view* agged = nullptr;
    dftu_dataframe* df = nullptr;
    dataframe::DataFrame cpp_df;

    GroupedAgg() = default;
    GroupedAgg(const GroupedAgg&) = delete;
    GroupedAgg& operator=(const GroupedAgg&) = delete;
    ~GroupedAgg() {
        dftu_dataframe_free(df);
        dftu_view_free(agged);
        dftu_view_free(grouped);
        dftu_view_free(v);
    }
};

void c_group_agg(GroupedAgg& out, dstd::CStringView gz, dstd::CStringView idx,
                 dftu_group_key key, dftu_view_agg_spec agg) {
    out.v = open_view(gz, idx);
    out.grouped = dftu_view_group_by(out.v, &key, 1);
    REQUIRE(out.grouped != nullptr);
    out.agged = dftu_view_agg(out.grouped, &agg, 1);
    REQUIRE(out.agged != nullptr);
    out.df = dftu_view_collect(out.agged, nullptr);
    REQUIRE(out.df != nullptr);
}

dftu_group_key c_pid_key() {
    return {DFTU_GROUP_KEY_PID, nullptr, DFTU_GROUP_TRANSFORM_NONE, nullptr, 0};
}

// The same grouped aggregate through the C ABI (`out.df`) and through C++
// (`out.cpp_df`), with the two row counts checked against each other.
void c_and_cpp_group_agg(GroupedAgg& out, dstd::CStringView gz,
                         dstd::CStringView idx, dftu_group_key key,
                         dftu_view_agg_spec agg, GroupKey cpp_key,
                         AggSpec cpp_agg) {
    c_group_agg(out, gz, idx, key, agg);
    out.cpp_df = run(view_over(gz, idx)
                         .group_by({std::move(cpp_key)})
                         .agg({std::move(cpp_agg)})
                         .collect());
    expect_two_rows_like(out.df, out.cpp_df);
}

// A trace with two distinct (pid, name, dur) groups, for group_by/agg
// coverage: pid 1 has two "read" events at dur=10, pid 2 has two "write"
// events at dur=20.
dstd::String write_group_trace(TestEnvironment& env) {
    dstd::String pfw = env.dir() + "/grp.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":10,"args":{}})"
        << "\n";
    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1100,"dur":10,"args":{}})"
        << "\n";
    ofs << R"({"ph":1,"name":"write","cat":"POSIX","pid":2,"tid":1,"ts":1000,"dur":20,"args":{}})"
        << "\n";
    ofs << R"({"ph":1,"name":"write","cat":"POSIX","pid":2,"tid":1,"ts":1100,"dur":20,"args":{}})"
        << "\n";
    ofs.close();
    dstd::String gz = test_view_common::gzip_pfw(pfw);
    return gz;
}

// A trace with two disjoint-interval pid groups of varying dur, for the
// AggOp values write_group_trace's flat dur=10/dur=20 groups cannot exercise:
// ArgMax (needs a group with more than one distinct value to pick a winner),
// Pct, and the occupancy ops (Busy is an exact interval union - since every
// event here is disjoint from its groupmates, it equals sum(dur)).
// pid 1: "read" dur=10, "readv" dur=50, "pread" dur=20 (total 80).
// pid 2: "write" dur=5, "writev" dur=30, "pwrite" dur=15 (total 50).
dstd::String write_argmax_trace(TestEnvironment& env) {
    dstd::String pfw = env.dir() + "/argmax.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":10,"args":{}})"
        << "\n";
    ofs << R"({"ph":1,"name":"readv","cat":"POSIX","pid":1,"tid":1,"ts":1050,"dur":50,"args":{}})"
        << "\n";
    ofs << R"({"ph":1,"name":"pread","cat":"POSIX","pid":1,"tid":1,"ts":1200,"dur":20,"args":{}})"
        << "\n";
    ofs << R"({"ph":1,"name":"write","cat":"POSIX","pid":2,"tid":1,"ts":1000,"dur":5,"args":{}})"
        << "\n";
    ofs << R"({"ph":1,"name":"writev","cat":"POSIX","pid":2,"tid":1,"ts":1010,"dur":30,"args":{}})"
        << "\n";
    ofs << R"({"ph":1,"name":"pwrite","cat":"POSIX","pid":2,"tid":1,"ts":1100,"dur":15,"args":{}})"
        << "\n";
    ofs.close();
    dstd::String gz = test_view_common::gzip_pfw(pfw);
    return gz;
}

// Writes a small trace of `n` "ev" events at `dir`/name.pfw.gz and builds its
// index, for the directory-scan test.
dstd::String write_and_index(dstd::CStringView dir, dstd::StringView name,
                             int n, int pid) {
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    dstd::String pfw = dstd::String(dir) + "/" + dstd::String(name) + ".pfw";
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < n; ++i)
        ofs << R"({"ph":1,"name":")" << name << R"(","cat":"POSIX","pid":)"
            << pid << R"(,"tid":1,"ts":)" << (1000 + i * 100) << R"(,"dur":)"
            << (10 + i) << R"(,"args":{}})" << "\n";
    ofs.close();
    dstd::String gz = test_view_common::gzip_pfw(pfw);
    export_and_index(gz);
    return gz;
}

}  // namespace

TEST_SUITE("View C ABI") {
    TEST_CASE("from_files + filter + collect matches the C++ plan") {
        const auto& s = shared_trace();
        dftu_view* v = open_view(s.gz, s.idx);
        dftu_view* filtered = filter_posix(v);

        dftu_dataframe* df = dftu_view_collect(filtered, nullptr);
        REQUIRE(df != nullptr);

        View cpp_view = view_over(s.gz, s.idx).duql(R"(cat == "POSIX")");
        dataframe::DataFrame cpp_df = run(cpp_view.collect());

        CHECK(dftu_dataframe_num_rows(df) == cpp_df.num_rows());
        CHECK(dftu_dataframe_num_rows(df) == 30);
        check_abi_strs(df, cpp_df, {"name"});
        check_abi_nums(df, cpp_df, {"ts"});

        dftu_dataframe_free(df);
        dftu_view_free(filtered);
        dftu_view_free(v);
    }

    TEST_CASE("dftu_view_duql runs a pipeline with parameters") {
        const auto& s = shared_trace();
        dftu_view* v = open_view(s.gz, s.idx);
        const char* text = "where dur > $min | sort ts | take $n | select ts";
        const char* names[2] = {"min", "n"};
        const char* values[2] = {"30", "3"};

        char* error = nullptr;
        dftu_lazyframe* lf = dftu_view_duql(v, text, names, values, 2, &error);
        REQUIRE(lf != nullptr);
        CHECK(error == nullptr);
        dftu_dataframe* df = dftu_lazyframe_collect(lf, 0);
        REQUIRE(df != nullptr);

        duql::Params p;
        p.emplace("min", duql::LiteralValue{std::uint64_t{30}});
        p.emplace("n", duql::LiteralValue{std::uint64_t{3}});
        const dataframe::DataFrame want =
            run(view_over(s.gz, s.idx).duql(text, p).collect());
        REQUIRE(dftu_dataframe_num_rows(df) == 3);
        for (std::int64_t i = 0; i < 3; ++i)
            CHECK(abi_num(df, i, "ts") == bnum(want, i, "ts"));

        char* plan = dftu_view_explain_duql(v, text, names, values, 2, nullptr);
        REQUIRE(plan != nullptr);
        CHECK(dstd::String(plan).find("head 3") != dstd::String::npos);
        dftu_view_string_free(plan);

        const char* bad[1] = {"n"};
        const char* bad_value[1] = {"three"};
        CHECK(dftu_view_duql(v, text, bad, bad_value, 1, &error) == nullptr);
        REQUIRE(error != nullptr);
        CHECK(dstd::String(error).find("$n") != dstd::String::npos);
        dftu_view_string_free(error);

        const char* list_name[1] = {"names"};
        const char* list_value[1] = {R"(["read", "write"])"};
        dftu_lazyframe* listed =
            dftu_view_duql(v, "where name in $names | select name", list_name,
                           list_value, 1, &error);
        REQUIRE(listed != nullptr);
        dftu_dataframe* names_df = dftu_lazyframe_collect(listed, 0);
        REQUIRE(names_df != nullptr);
        duql::Params lp;
        lp.emplace("names", dstd::Vector<duql::LiteralValue>{
                                dstd::String("read"), dstd::String("write")});
        CHECK(dftu_dataframe_num_rows(names_df) ==
              run(view_over(s.gz, s.idx)
                      .duql("where name in $names | select name", lp)
                      .collect())
                  .num_rows());
        dftu_dataframe_free(names_df);
        dftu_lazyframe_free(listed);

        dftu_dataframe_free(df);
        dftu_lazyframe_free(lf);
        dftu_view_free(v);
    }

    TEST_CASE("dftu_view_duql runs a semi-join, an arrow and a lookup") {
        const auto& s = shared_trace();
        dftu_view* v = open_view(s.gz, s.idx);
        struct Case {
            const char* text;
            std::int64_t rows;
        };
        const Case cases[] = {
            {"where name in (from data | where cat == \"STDIO\" | select "
             "name)",
             20},
            {"let cats = where dur == 10 | select name, c = cat; where name "
             "-> cats.c == \"POSIX\"",
             30},
            {"let cats = where dur == 10 | select name, c = cat; lookup cats "
             "on name | where c == \"POSIX\" | select name, c",
             30},
        };
        for (const auto& c : cases) {
            CAPTURE(c.text);
            char* error = nullptr;
            dftu_lazyframe* lf =
                dftu_view_duql(v, c.text, nullptr, nullptr, 0, &error);
            REQUIRE(lf != nullptr);
            CHECK(error == nullptr);
            dftu_dataframe* df = dftu_lazyframe_collect(lf, 0);
            REQUIRE(df != nullptr);
            const dataframe::DataFrame want =
                run(view_over(s.gz, s.idx).duql(c.text).collect());
            CHECK(dftu_dataframe_num_rows(df) == c.rows);
            CHECK(want.num_rows() == c.rows);
            dftu_dataframe_free(df);
            dftu_lazyframe_free(lf);
        }
        char* plan = dftu_view_explain_duql(v, cases[1].text, nullptr, nullptr,
                                            0, nullptr);
        REQUIRE(plan != nullptr);
        CHECK(dstd::String(plan).find("name in (keys of cats) (pushed)") !=
              dstd::String::npos);
        dftu_view_string_free(plan);
        dftu_view_free(v);
    }

    TEST_CASE("dftu_view_duql runs a group with a parameter") {
        const auto& s = shared_trace();
        dftu_view* v = open_view(s.gz, s.idx);
        const char* text =
            "where dur > $min | group name { n = count(), t = sum(dur) }";
        const char* names[1] = {"min"};
        const char* values[1] = {"30"};
        char* error = nullptr;
        dftu_lazyframe* lf = dftu_view_duql(v, text, names, values, 1, &error);
        REQUIRE(lf != nullptr);
        dftu_dataframe* df = dftu_lazyframe_collect(lf, 0);
        REQUIRE(df != nullptr);

        duql::Params p;
        p.emplace("min", duql::LiteralValue{std::uint64_t{30}});
        const dataframe::DataFrame want =
            run(view_over(s.gz, s.idx).duql(text, p).collect());
        REQUIRE(dftu_dataframe_num_rows(df) == want.num_rows());
        REQUIRE(want.num_rows() == 2);
        check_abi_nums(df, want, {"n", "t"});
        CHECK(abi_num(df, 0, "n") == 9);

        dftu_dataframe_free(df);
        dftu_lazyframe_free(lf);
        dftu_view_free(v);
    }

    TEST_CASE("dftu_view_duql runs window and expand") {
        const auto& s = shared_trace();
        dftu_view* v = open_view(s.gz, s.idx);
        const char* text =
            "window name sort -dur { r = row_number(), g = dur - lag(dur) }"
            " | select dur, r, g";
        char* error = nullptr;
        dftu_lazyframe* lf =
            dftu_view_duql(v, text, nullptr, nullptr, 0, &error);
        REQUIRE(lf != nullptr);
        dftu_dataframe* df = dftu_lazyframe_collect(lf, 0);
        REQUIRE(df != nullptr);
        const dataframe::DataFrame want =
            run(view_over(s.gz, s.idx).duql(text).collect());
        REQUIRE(dftu_dataframe_num_rows(df) == want.num_rows());
        REQUIRE(want.num_rows() == 50);
        check_abi_nums(df, want, {"dur", "r"});
        dftu_dataframe_free(df);
        dftu_lazyframe_free(lf);
        dftu_view_free(v);

        TestEnvironment env;
        const dstd::String pfw = env.dir() + "/hosts.pfw";
        {
            dftu_utils_test::FileOut o(pfw);
            o << R"({"ph":1,"name":"op","cat":"io","pid":1,"tid":1,"ts":1,)"
                 R"("dur":1,"args":{"hosts":[4,5]}})"
              << "\n"
              << R"({"ph":1,"name":"op","cat":"io","pid":1,"tid":1,"ts":2,)"
                 R"("dur":1,"args":{"hosts":[6]}})"
              << "\n";
        }
        const dstd::String gz = pfw + ".gz";
        dftu_utils_test::compress_file_to_gzip(pfw, gz);
        const dstd::String idx = dstd::String(determine_index_path(gz, ""));
        dftu_view* w = open_view(gz, idx);
        dftu_lazyframe* e =
            dftu_view_duql(w, "expand hosts with_index k | select ts, hosts, k",
                           nullptr, nullptr, 0, &error);
        REQUIRE(e != nullptr);
        dftu_dataframe* ef = dftu_lazyframe_collect(e, 0);
        REQUIRE(ef != nullptr);
        REQUIRE(dftu_dataframe_num_rows(ef) == 3);
        CHECK(abi_num(ef, 0, "hosts") == 4);
        CHECK(abi_num(ef, 1, "hosts") == 5);
        CHECK(abi_num(ef, 1, "k") == 1);
        CHECK(abi_num(ef, 2, "ts") == 2);
        dftu_dataframe_free(ef);
        dftu_lazyframe_free(e);
        dftu_view_free(w);
    }

    TEST_CASE("group_by + agg via the C ABI matches the C++ equivalent") {
        TestEnvironment env(50);
        dstd::String gz = write_group_trace(env);
        dstd::String idx = export_and_index(gz);

        SUBCASE("Kind::Name") {
            GroupedAgg c;
            c_and_cpp_group_agg(
                c, gz, idx,
                {DFTU_GROUP_KEY_NAME, nullptr, DFTU_GROUP_TRANSFORM_NONE,
                 nullptr, 0},
                {DFTU_VIEW_AGG_COUNT, nullptr, "n", nullptr, 0.0},
                GroupKey::name(), {AggOp::Count, "", "n"});
            dftu_dataframe* df = c.df;
            const auto& cpp_df = c.cpp_df;
            check_abi_strs(df, cpp_df, {"name"});
            check_abi_nums(df, cpp_df, {"n"});
            for (std::int64_t i = 0; i < cpp_df.num_rows(); ++i)
                CHECK(abi_num(df, i, "n") == 2);
        }

        SUBCASE("Kind::Pid") {
            GroupedAgg c;
            c_and_cpp_group_agg(
                c, gz, idx, c_pid_key(),
                {DFTU_VIEW_AGG_SUM, "dur", "total_dur", nullptr, 0.0},
                GroupKey::pid(), {AggOp::Sum, "dur", "total_dur"});
            dftu_dataframe* df = c.df;
            const auto& cpp_df = c.cpp_df;
            check_abi_strs(df, cpp_df, {"pid"});
            check_abi_nums(df, cpp_df, {"total_dur"});
            // pid 1 -> 2 events of dur=10; pid 2 -> 2 events of dur=20.
            CHECK((abi_num(df, 0, "total_dur") == 20 ||
                   abi_num(df, 0, "total_dur") == 40));
        }

        SUBCASE("Kind::Field with arg") {
            GroupedAgg c;
            c_and_cpp_group_agg(
                c, gz, idx,
                {DFTU_GROUP_KEY_FIELD, "dur", DFTU_GROUP_TRANSFORM_NONE,
                 nullptr, 0},
                {DFTU_VIEW_AGG_COUNT, nullptr, "n", nullptr, 0.0},
                GroupKey::field("dur"), {AggOp::Count, "", "n"});
            dftu_dataframe* df = c.df;
            const auto& cpp_df = c.cpp_df;
            check_abi_strs(df, cpp_df, {"dur"});
            for (std::int64_t i = 0; i < cpp_df.num_rows(); ++i)
                CHECK(abi_num(df, i, "n") == 2);
        }

        SUBCASE("Kind::ArgMax with by") {
            dstd::String am_gz = write_argmax_trace(env);
            dstd::String am_idx = export_and_index(am_gz);
            GroupedAgg c;
            c_and_cpp_group_agg(
                c, am_gz, am_idx, c_pid_key(),
                {DFTU_VIEW_AGG_ARG_MAX, "name", "argmax_name", "dur", 0.0},
                GroupKey::pid(), {AggOp::ArgMax, "name", "argmax_name", "dur"});
            dftu_dataframe* df = c.df;
            const auto& cpp_df = c.cpp_df;
            check_abi_strs(df, cpp_df, {"pid", "argmax_name"});
            for (std::int64_t i = 0; i < cpp_df.num_rows(); ++i) {
                // pid 1's max-dur event is "readv" (50); pid 2's is "writev"
                // (30).
                CHECK((abi_str(df, i, "argmax_name") == "readv" ||
                       abi_str(df, i, "argmax_name") == "writev"));
            }
        }

        SUBCASE("Kind::Pct with q") {
            dstd::String am_gz = write_argmax_trace(env);
            dstd::String am_idx = export_and_index(am_gz);
            GroupedAgg c;
            c_and_cpp_group_agg(
                c, am_gz, am_idx, c_pid_key(),
                {DFTU_VIEW_AGG_PCT, "dur", "p50_dur", nullptr, 0.5},
                GroupKey::pid(), {AggOp::Pct, "dur", "p50_dur", "", 0.5});
            dftu_dataframe* df = c.df;
            const auto& cpp_df = c.cpp_df;
            check_abi_strs(df, cpp_df, {"pid"});
            check_abi_nums(df, cpp_df, {"p50_dur"});
        }

        SUBCASE("Kind::Busy occupancy") {
            dstd::String am_gz = write_argmax_trace(env);
            dstd::String am_idx = export_and_index(am_gz);
            GroupedAgg c;
            c_and_cpp_group_agg(
                c, am_gz, am_idx, c_pid_key(),
                {DFTU_VIEW_AGG_BUSY, "", "busy_us", nullptr, 0.0},
                GroupKey::pid(), {AggOp::Busy, "", "busy_us"});
            dftu_dataframe* df = c.df;
            const auto& cpp_df = c.cpp_df;
            check_abi_strs(df, cpp_df, {"pid"});
            check_abi_nums(df, cpp_df, {"busy_us"});
            // Every event is disjoint from its groupmates, so busy == sum(dur):
            // pid 1 -> 80, pid 2 -> 50.
            CHECK((abi_num(df, 0, "busy_us") == 80 ||
                   abi_num(df, 0, "busy_us") == 50));
        }
    }

    TEST_CASE("phase any reads metadata records, the default does not") {
        TestEnvironment env(50);
        dstd::String pfw = env.dir() + "/meta.pfw";
        {
            dftu_utils_test::FileOut ofs(pfw);
            ofs << R"({"name":"EH","cat":"dftracer","type":1,"pid":1,"tid":1,"ph":4,"args":{"hhash":"ab"}})"
                << "\n";
            ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":1000,"dur":10,"args":{}})"
                << "\n";
        }
        dstd::String gz = test_view_common::gzip_pfw(pfw);
        dstd::String idx = export_and_index(gz);

        dftu_view* base = open_view(gz, idx);
        dftu_view* any = dftu_view_phase(base, DFTU_VIEW_PHASE_ANY);
        dftu_view* all = dftu_view_all(base);
        dftu_view* meta = dftu_view_phase(base, DFTU_VIEW_PHASE_METADATA);
        REQUIRE(any != nullptr);
        REQUIRE(all != nullptr);
        REQUIRE(meta != nullptr);
        CHECK(dftu_view_phase(base, 99) == nullptr);

        auto rows = [](dftu_view* v) {
            dftu_dataframe* df = dftu_view_collect(v, nullptr);
            REQUIRE(df != nullptr);
            const auto n = dftu_dataframe_num_rows(df);
            dftu_dataframe_free(df);
            return n;
        };
        CHECK(rows(base) == 1);
        CHECK(rows(any) == 2);
        CHECK(rows(all) == 2);
        CHECK(rows(meta) == 1);

        dftu_view_free(meta);
        dftu_view_free(all);
        dftu_view_free(any);
        dftu_view_free(base);
    }

    TEST_CASE("a builder does not consume its input") {
        const auto& s = shared_trace();
        dftu_view* base = open_view(s.gz, s.idx);

        dftu_view* posix_only = filter_posix(base);

        dftu_view* limited = dftu_view_limit(base, 5);
        REQUIRE(limited != nullptr);

        dftu_dataframe* base_df = dftu_view_collect(base, nullptr);
        dftu_dataframe* posix_df = dftu_view_collect(posix_only, nullptr);
        dftu_dataframe* limited_df = dftu_view_collect(limited, nullptr);
        REQUIRE(base_df != nullptr);
        REQUIRE(posix_df != nullptr);
        REQUIRE(limited_df != nullptr);

        CHECK(dftu_dataframe_num_rows(base_df) == 50);
        CHECK(dftu_dataframe_num_rows(posix_df) == 30);
        CHECK(dftu_dataframe_num_rows(limited_df) == 5);

        dftu_dataframe_free(base_df);
        dftu_dataframe_free(posix_df);
        dftu_dataframe_free(limited_df);
        dftu_view_free(limited);
        dftu_view_free(posix_only);
        dftu_view_free(base);
    }

    TEST_CASE("dftu_view_lazy scans through the dftu.lazy.* op vocabulary") {
        const auto& s = shared_trace();
        dftu_view* v = open_view(s.gz, s.idx);
        dftu_view* posix_only = filter_posix(v);

        dftu_lazyframe* lf = dftu_view_lazy(posix_only);
        REQUIRE(lf != nullptr);

        const dftu_op_desc* sort_op = dftu_op_find("dftu.lazy.sort_by");
        REQUIRE(sort_op != nullptr);
        dataframe::OpArgs sort_args;
        sort_args.str(1, "ts").i32(2, 0);
        const dftu_lazyframe* sort_in[1] = {lf};
        dftu_lazyframe* sorted =
            dftu_op_run_lazy(sort_op, sort_in, 1, sort_args);
        REQUIRE(sorted != nullptr);

        const dftu_op_desc* head_op = dftu_op_find("dftu.lazy.head");
        REQUIRE(head_op != nullptr);
        dataframe::OpArgs head_args;
        head_args.i64(1, 5);
        const dftu_lazyframe* head_in[1] = {sorted};
        dftu_lazyframe* headed =
            dftu_op_run_lazy(head_op, head_in, 1, head_args);
        REQUIRE(headed != nullptr);

        dftu_dataframe* via_lazy = dftu_lazyframe_collect(headed, 0);
        REQUIRE(via_lazy != nullptr);

        View cpp_view = view_over(s.gz, s.idx)
                            .duql(R"(cat == "POSIX")")
                            .sort_by("ts", false)
                            .head(5);
        dataframe::DataFrame via_eager = run(cpp_view.collect());

        REQUIRE(dftu_dataframe_num_rows(via_lazy) == via_eager.num_rows());
        REQUIRE(dftu_dataframe_num_rows(via_lazy) == 5);
        check_abi_nums(via_lazy, via_eager, {"ts"});
        check_abi_strs(via_lazy, via_eager, {"name"});

        dftu_dataframe_free(via_lazy);
        dftu_lazyframe_free(headed);
        dftu_lazyframe_free(sorted);
        dftu_lazyframe_free(lf);
        dftu_view_free(posix_only);
        dftu_view_free(v);
    }

    TEST_CASE("rt = NULL uses the default runtime; a non-NULL runtime works") {
        const auto& s = shared_trace();
        dftu_view* v = open_view(s.gz, s.idx);

        dftu_dataframe* via_default = dftu_view_collect(v, nullptr);
        REQUIRE(via_default != nullptr);

        dftu_runtime* rt = dftu_runtime_new(2, 1);
        REQUIRE(rt != nullptr);
        dftu_dataframe* via_custom = dftu_view_collect(v, rt);
        REQUIRE(via_custom != nullptr);

        CHECK(dftu_dataframe_num_rows(via_default) ==
              dftu_dataframe_num_rows(via_custom));
        CHECK(dftu_dataframe_num_rows(via_default) == 50);

        dftu_dataframe_free(via_default);
        dftu_dataframe_free(via_custom);
        dftu_runtime_free(rt);
        dftu_view_free(v);
    }

    TEST_CASE(
        "from_directory scans recursively, matching an explicit "
        "from_files listing") {
        TestEnvironment env(10);
        dstd::String root = env.dir() + "/root";
        dstd::String gz_a = write_and_index(root + "/a", "eva", 3, 1);
        dstd::String gz_b = write_and_index(root + "/b", "evb", 4, 2);

        dftu_view* dirv =
            dftu_view_from_directory(root.c_str(), nullptr, nullptr);
        REQUIRE(dirv != nullptr);
        dftu_dataframe* dir_df = dftu_view_collect(dirv, nullptr);
        REQUIRE(dir_df != nullptr);

        const char* paths[2] = {gz_a.c_str(), gz_b.c_str()};
        dftu_view* explicit_v = dftu_view_from_files(paths, nullptr, 2);
        REQUIRE(explicit_v != nullptr);
        dftu_dataframe* explicit_df = dftu_view_collect(explicit_v, nullptr);
        REQUIRE(explicit_df != nullptr);

        REQUIRE(dftu_dataframe_num_rows(dir_df) ==
                dftu_dataframe_num_rows(explicit_df));
        REQUIRE(dftu_dataframe_num_rows(dir_df) == 7);
        // Files are scanned in parallel, so rows from different files
        // interleave in an order neither listing controls. Only the multiset
        // of rows is defined.
        auto rows = [](dftu_dataframe* df) {
            dstd::Vector<dstd::Pair<dstd::String, double>> out;
            for (std::int64_t i = 0; i < dftu_dataframe_num_rows(df); ++i)
                out.emplace_back(abi_str(df, i, "name"), abi_num(df, i, "pid"));
            std::sort(out.begin(), out.end());
            return out;
        };
        CHECK(rows(dir_df) == rows(explicit_df));

        dftu_dataframe_free(dir_df);
        dftu_dataframe_free(explicit_df);
        dftu_view_free(dirv);
        dftu_view_free(explicit_v);
    }
}
