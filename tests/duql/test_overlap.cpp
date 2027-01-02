// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/refuse_steps.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/query/overlap.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <mmix_lcg.h>
#include <span_list.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe::query;

namespace {

struct Rng {
    std::uint64_t x;
    std::uint64_t next(std::uint64_t m) {
        x = mmix_lcg_step(x);
        return (x >> 33) % m;
    }
};

struct Table {
    dstd::Vector<std::int64_t> key;
    dstd::Vector<std::int64_t> start;
    dstd::Vector<std::int64_t> duration;
    dstd::Vector<std::uint8_t> key_ok, start_ok, duration_ok;
};

Table random_table(Rng& rng, int n, int keys, int span, int max_dur) {
    Table t;
    for (int i = 0; i < n; ++i) {
        t.key.push_back(static_cast<std::int64_t>(rng.next(keys)));
        t.start.push_back(static_cast<std::int64_t>(rng.next(span)));
        // Zero and negative durations are in the mix.
        t.duration.push_back(static_cast<std::int64_t>(rng.next(max_dur + 3)) -
                             2);
        t.key_ok.push_back(rng.next(20) != 0);
        t.start_ok.push_back(rng.next(20) != 0);
        t.duration_ok.push_back(rng.next(20) != 0);
    }
    return t;
}

dataframe::Series column(dstd::Span<const std::int64_t> v,
                         dstd::Span<const std::uint8_t> ok) {
    dstd::Vector<std::uint8_t> bits((v.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < v.size(); ++i)
        if (ok[i]) bits[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
    return dataframe::Series::flat_i64(
        v.data(), static_cast<std::int64_t>(v.size()), bits.data());
}

dftracer::utils::dataframe::query::OverlapColumns columns_of(const Table& t) {
    dftracer::utils::dataframe::query::OverlapColumns c;
    c.keys.push_back(column(t.key, t.key_ok));
    c.start = column(t.start, t.start_ok);
    c.duration = column(t.duration, t.duration_ok);
    return c;
}

bool usable(const Table& t, std::size_t i) {
    return t.key_ok[i] && t.start_ok[i] && t.duration_ok[i] &&
           t.duration[i] >= 0;
}

using Rows = dstd::Vector<std::int64_t>;

struct Lists {
    Rows offsets;
    Rows rows;
};

Lists nested_loop(const Table& rows, const Table& side) {
    Lists out;
    out.offsets.push_back(0);
    for (std::size_t i = 0; i < rows.key.size(); ++i) {
        if (usable(rows, i))
            for (std::size_t r = 0; r < side.key.size(); ++r) {
                if (!usable(side, r) || side.key[r] != rows.key[i]) continue;
                const std::int64_t a = rows.start[i], d = rows.duration[i];
                const std::int64_t b = side.start[r], e = side.duration[r];
                if (b < a + d && a < b + e)
                    out.rows.push_back(static_cast<std::int64_t>(r));
            }
        out.offsets.push_back(static_cast<std::int64_t>(out.rows.size()));
    }
    return out;
}

}  // namespace

TEST_CASE("overlap equals a nested loop") {
    Rng rng{7};
    for (const auto& c :
         dstd::Vector<dstd::Vector<int>>{{200, 150, 3, 100, 20},
                                         {300, 300, 1, 50, 5},
                                         {100, 400, 5, 1000, 400},
                                         {0, 10, 2, 10, 3},
                                         {10, 0, 2, 10, 3}}) {
        const int n = c[0], m = c[1], keys = c[2], span = c[3], dur = c[4];
        CAPTURE(n);
        CAPTURE(m);
        const Table rows = random_table(rng, n, keys, span, dur);
        const Table side = random_table(rng, m, keys, span, dur);
        const dftracer::utils::dataframe::query::OverlapMatches got =
            dftu_utils_test::ok(
                overlap_matches(columns_of(rows), columns_of(side)));
        const Lists want = nested_loop(rows, side);
        CHECK(dftu_utils_test::listed(got.offsets) == want.offsets);
        CHECK(dftu_utils_test::listed(got.rows) == want.rows);
    }
}

TEST_CASE("overlap is half open and zero-length intervals sit inside") {
    Table side;
    side.key = {1, 1, 1};
    side.start = {0, 10, 5};
    side.duration = {10, 10, 0};
    side.key_ok = side.start_ok = side.duration_ok = {1, 1, 1};
    Table rows;
    rows.key = {1, 1, 1, 1};
    rows.start = {10, 9, 5, 4};
    rows.duration = {5, 2, 0, 4};
    rows.key_ok = rows.start_ok = rows.duration_ok = {1, 1, 1, 1};
    const auto m = dftu_utils_test::ok(
        overlap_matches(columns_of(rows), columns_of(side)));
    // [10,15) meets [0,10) not and takes [10,20); [9,11) takes both; [5,5)
    // is inside [0,10) only; [4,8) takes [0,10) and the zero-length row at 5.
    const dstd::Vector<std::int64_t> rows_want = {1, 0, 1, 0, 0, 2};
    const dstd::Vector<std::int64_t> offsets_want = {0, 1, 3, 4, 6};
    CHECK(dftu_utils_test::listed(m.offsets) == offsets_want);
    CHECK(dftu_utils_test::listed(m.rows) == rows_want);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("overlap does not scan pairs") {
    // A pair scan visits about n * n / KEYS side rows. The tree visits about
    // log2(n) nodes per row plus one per match.
    constexpr int KEYS = 4;
    constexpr int N = 20000;
    Rng rng{11};
    const Table rows = random_table(rng, N, KEYS, 5'000'000, 50);
    const Table side = random_table(rng, N, KEYS, 5'000'000, 50);
    dftracer::utils::dataframe::query::g_overlap_steps.store(
        0, std::memory_order_relaxed);
    const auto m = dftu_utils_test::ok(
        overlap_matches(columns_of(rows), columns_of(side)));
    const std::uint64_t steps =
        dftracer::utils::dataframe::query::g_overlap_steps.load(
            std::memory_order_relaxed);
    MESSAGE("steps: " << steps << ", matches: " << m.rows.size());
    CHECK(m.offsets.size() == static_cast<std::size_t>(N) + 1);
    constexpr std::uint64_t PER_ROW = 4 * 16;
    CHECK(steps <= N * PER_ROW + 4 * m.rows.size());
}

TEST_CASE("overlap asks for no block that it cannot be refused") {
    const auto lists = [](int n) -> dstd::Result<dataframe::DataFrame> {
        Rng rng{13};
        // Each row has a key of its own.
        const Table rows = random_table(rng, n, n, 100, 50);
        const Table side = random_table(rng, n, n, 100, 50);
        DFTRACER_UTILS_TRY(const OverlapMatches m,
                           overlap_matches(columns_of(rows), columns_of(side)));
        dataframe::DataFrame out;
        for (const dataframe::RowVector* v : {&m.offsets, &m.rows})
            out.columns.push_back(dataframe::Series::flat_i64(
                v->data(), static_cast<std::int64_t>(v->size())));
        return out;
    };
    const auto plain_bytes = [&](int n) {
        Rng rng{13};
        const Table rows = random_table(rng, n, n, 100, 50);
        const OverlapColumns mine = columns_of(rows);
        const OverlapColumns theirs = columns_of(rows);
        memory::detail::PlainBlocks blocks;
        const auto m = overlap_matches(mine, theirs);
        blocks.stop();
        CHECK(m.has_value());
        return blocks.total();
    };
    plain_bytes(100);
    CHECK(plain_bytes(40'000) < plain_bytes(2000) + 10'000);
    CHECK(dataframe::op_inputs::refuse_steps([&] { return lists(300); }) > 10);
}
#endif

TEST_CASE("overlap compares doubles and scaled durations") {
    const double start[] = {0.5, 3.0};
    const double dur[] = {1.0, 1.0};
    dftracer::utils::dataframe::query::OverlapColumns side;
    side.keys.push_back(dataframe::Series::flat_i64(
        dstd::Vector<std::int64_t>{1, 1}.data(), 2));
    side.start = dataframe::Series::flat_f64(start, 2);
    side.duration = dataframe::Series::flat_f64(dur, 2);
    const std::int64_t one = 1, at = 1, len = 3000;
    dftracer::utils::dataframe::query::OverlapColumns rows;
    rows.keys.push_back(dataframe::Series::flat_i64(&one, 1));
    rows.start = dataframe::Series::flat_i64(&at, 1);
    rows.duration = dataframe::Series::flat_i64(&len, 1);
    rows.scale = 0.001;  // 3000 ns is 3 in the unit of the start
    const auto m = dftu_utils_test::ok(overlap_matches(rows, side));
    CHECK(dftu_utils_test::listed(m.rows) == dstd::Vector<std::int64_t>{0, 1});
}

TEST_CASE("overlap refuses a start that is not a number") {
    const std::int64_t one = 1;
    dftracer::utils::dataframe::query::OverlapColumns side;
    side.keys.push_back(dataframe::Series::flat_i64(&one, 1));
    side.start = dataframe::Series::strings(
        dftu_utils_test::span_of<dstd::StringView>({"a"}));
    side.duration = dataframe::Series::flat_i64(&one, 1);
    dftracer::utils::dataframe::query::OverlapColumns rows;
    rows.keys.push_back(dataframe::Series::flat_i64(&one, 1));
    rows.start = dataframe::Series::flat_i64(&one, 1);
    rows.duration = dataframe::Series::flat_i64(&one, 1);
    const auto m = overlap_matches(rows, side);
    REQUIRE(!m.has_value());
    CHECK(dftracer::utils::common::errorcode_of(m.error()) ==
          dftracer::utils::common::ErrorCode::InvalidArgument);
    CHECK(dstd::String(m.error().message()).find("not a number") !=
          dstd::String::npos);
}

TEST_CASE("overlap with unequal key counts ends the process" *
          doctest::skip()) {
    fresh_process::announce_abort();
    const std::int64_t one = 1;
    dftracer::utils::dataframe::query::OverlapColumns rows;
    rows.keys.push_back(dataframe::Series::flat_i64(&one, 1));
    rows.start = dataframe::Series::flat_i64(&one, 1);
    rows.duration = dataframe::Series::flat_i64(&one, 1);
    dftracer::utils::dataframe::query::OverlapColumns side;
    side.start = dataframe::Series::flat_i64(&one, 1);
    side.duration = dataframe::Series::flat_i64(&one, 1);
    (void)overlap_matches(rows, side);
}

TEST_CASE("overlap with unequal key counts is fatal") {
    auto result =
        fresh_process::run("overlap with unequal key counts ends the process");
    CHECK(result.aborted_with("key columns differ in count"));
}

TEST_CASE(
    "overlap with a start and duration of unequal length ends the "
    "process" *
    doctest::skip()) {
    fresh_process::announce_abort();
    const std::int64_t two[] = {1, 2};
    dftracer::utils::dataframe::query::OverlapColumns rows;
    rows.keys.push_back(dataframe::Series::flat_i64(two, 2));
    rows.start = dataframe::Series::flat_i64(two, 2);
    rows.duration = dataframe::Series::flat_i64(two, 1);
    (void)overlap_matches(rows, rows);
}

TEST_CASE("overlap with a start and duration of unequal length is fatal") {
    auto result = fresh_process::run(
        "overlap with a start and duration of unequal length ends the "
        "process");
    CHECK(result.aborted_with("start and duration differ in length"));
}
