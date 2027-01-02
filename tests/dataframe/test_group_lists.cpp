// SPDX-License-Identifier: MIT
// The lists and sets of a group too large for the budget that no split makes
// smaller: their items go to a sort on disk and from there to the files of the
// result, and the rows are those of a run in memory.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/frame_values.h>
#include <dataframe/group_by_runs.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/internal/value_writer.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <spill_folders.h>
#include <task_result.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::group_runs;
using dftu_utils_test::ok;

namespace {

constexpr std::uint64_t SMALL = 64 << 10;
constexpr std::int64_t HOT_ROWS = 6'000;
constexpr std::int64_t SMALL_GROUPS = 50;
// An integer that no double equals.
constexpr std::int64_t NO_DOUBLE = (std::int64_t{1} << 60) + 1;
constexpr std::uint64_t PAST_INT64 = std::uint64_t{1} << 63;

// Texts that differ only past their first 8 bytes, or by a zero byte.
dstd::String text_of_row(std::int64_t r) {
    static const dstd::Vector<dstd::String> SPECIAL{"",
                                                    "a",
                                                    dstd::String("a\0", 2),
                                                    "abcdefghX",
                                                    "abcdefghY",
                                                    "abcdefgh",
                                                    "\xc3\xa9",
                                                    "abcdefgh01234567z",
                                                    "abcdefgh01234567y"};
    const auto at = static_cast<std::size_t>(r % 40);
    if (at < SPECIAL.size()) return SPECIAL[at];
    return dstd::fmt<"{}-of-a-text">(r * 7919 % 100'003);
}

double double_of_row(std::int64_t r) {
    constexpr double INF = std::numeric_limits<double>::infinity();
    constexpr double NOT_A_NUMBER = std::numeric_limits<double>::quiet_NaN();
    constexpr double SPECIAL[] = {-0.0, 0.0, NOT_A_NUMBER, -NOT_A_NUMBER, INF,
                                  -INF, 0.1, 1e300,        -2.5};
    const auto at = static_cast<std::size_t>(r % 40);
    if (at < std::size(SPECIAL)) return SPECIAL[at];
    return static_cast<double>(r * 104'729 % 1'000'003 - 500'000) / 7;
}

// Key 0 has `hot` rows in no order, and then come `groups` small groups, one of
// them with the null key. Each third small group has no value at all.
DataFrame mixed_rows(std::int64_t hot, std::int64_t groups,
                     bool has_null_key = true) {
    const std::int64_t rows = hot + groups * 7;
    dstd::Vector<std::int64_t> k, i64, ts, dec;
    dstd::Vector<std::uint64_t> u64;
    dstd::Vector<float> f32;
    dstd::Vector<double> f64;
    dstd::Vector<dstd::String> txt, num;
    dstd::Vector<bool> has_key, has_value, flag;
    for (std::int64_t i = 0; i < rows; ++i) {
        const std::int64_t r = i * 7919 % rows;
        const std::int64_t g = r < hot ? 0 : 1 + (r - hot) % groups;
        k.push_back(g);
        has_key.push_back(g != 1 || !has_null_key);
        has_value.push_back(g == 0 || g % 3 != 0);
        txt.push_back(text_of_row(r));
        i64.push_back((r * 31 - 5000) * (r % 2 == 0 ? 1 : 1'000'000'007));
        // Neighbours here are one double.
        u64.push_back(PAST_INT64 + static_cast<std::uint64_t>(r * 3) / 2);
        f32.push_back(static_cast<float>(double_of_row(r)));
        f64.push_back(double_of_row(r));
        flag.push_back(r % 3 == 0);
        ts.push_back(r * 1'000'003 - 77);
        dec.push_back(r * 12'345 - 100'000);
    }
    const dstd::Vector<std::uint8_t> bits = test_types::bits_of(has_value);
    const auto with_nulls = [&](Series s) {
        test_types::set_validity(s.handle(), bits.data(), rows);
        return s;
    };
    return test_types::frame(
        {"k", "txt", "i64", "u64", "f32", "f64", "flag", "ts", "dec"},
        test_types::i64s(k, test_types::bits_of(has_key)),
        with_nulls(Series::strings(txt)), with_nulls(test_types::i64s(i64)),
        with_nulls(test_types::make_fixed<std::uint64_t>(TypeId::Uint64, u64)),
        with_nulls(test_types::make_fixed<float>(TypeId::Float32, f32)),
        with_nulls(test_types::f64s(f64)),
        with_nulls(test_types::bool_column(flag)),
        with_nulls(
            test_types::make_timestamp(ts, TimeUnit::Nano, "America/Chicago")),
        with_nulls(test_types::make_decimal128(dec, 20, 3)));
}

constexpr dstd::StringView VALUES[] = {"txt", "i64",  "u64", "f32",
                                       "f64", "flag", "ts",  "dec"};

dstd::Vector<GroupAgg> lists() {
    return {agg(Agg::ListSorted, "txt", "txt by f64", 0.0, "f64"),
            agg(Agg::ListSorted, "i64", "i64 by u64", 0.0, "u64"),
            agg(Agg::ListSorted, "f64", "f64 by i64", 0.0, "i64"),
            // Most of these tie, so the texts are the order.
            agg(Agg::ListSorted, "u64", "u64 by flag", 0.0, "flag"),
            agg(Agg::ListSorted, "txt", "txt by f32", 0.0, "f32")};
}

dstd::Vector<GroupAgg> sets() {
    dstd::Vector<GroupAgg> out{agg(Agg::SetUnion, "txt", "joined txt"),
                               agg(Agg::SetUnion, "f64", "joined f64")};
    for (const dstd::StringView v : VALUES)
        out.push_back(agg(Agg::SetUnion, v, dstd::fmt<"set of {}">(v), 1.0));
    return out;
}

dstd::Vector<GroupAgg> all_kinds() {
    dstd::Vector<GroupAgg> out{agg(Agg::Sum, "i64", "sum"),
                               agg(Agg::Count, "", "n"),
                               // One sort gives both.
                               agg(Agg::ListSorted, "txt", "again", 0.0, "f64"),
                               agg(Agg::TopK, "txt", "top", 3.0, "f64"),
                               agg(Agg::Busy, "ts", "busy", 0.0, "dec"),
                               agg(Agg::Quantile, "f64", "median", 0.5)};
    out[4].column = "i64";
    out[4].by = "i64";
    for (GroupAgg& a : lists()) out.push_back(std::move(a));
    for (GroupAgg& a : sets()) out.push_back(std::move(a));
    out.push_back(agg(Agg::Min, "ts", "first"));
    return out;
}

// Sets the limits of a ValueWriter for this guard's life.
struct ItemsOfBatch {
    explicit ItemsOfBatch(std::int64_t most) { g_value_items = most; }
    ~ItemsOfBatch() { g_value_items = 0; }
    ItemsOfBatch(const ItemsOfBatch&) = delete;
    ItemsOfBatch& operator=(const ItemsOfBatch&) = delete;
};

// An operator whose rows are all on disk.
dstd::UniquePtr<ops::GroupByOp> spilled_op(const DataFrame& in,
                                           dstd::Vector<GroupAgg> aggs,
                                           std::uint64_t budget,
                                           ops::KeyRange range = {}) {
    auto op = group_op(in, std::move(aggs), budget, range);
    const Morsel m = flat_morsel(in.share());
    const std::int64_t at = 0;
    ok(fold_rows(*op, {&m, 1}, {&at, 1}));
    static_cast<void>(ok(op->spill()));
    return op;
}

dstd::Result<dstd::Vector<DataFrame>> pieces_of(ops::GroupByOp& op) {
    dstd::Vector<DataFrame> out;
    while (true) {
        auto piece = op.finish_next();
        if (!piece) return piece.error();
        if (!*piece) return out;
        out.push_back(std::move(**piece));
    }
}

DataFrame joined(dstd::Span<const DataFrame> pieces) {
    dstd::Vector<const DataFrame*> all;
    for (const DataFrame& piece : pieces) all.push_back(&piece);
    return ok(concat(all));
}

}  // namespace

TEST_CASE("each list and set of one large group is read from disk") {
    const DataFrame in = mixed_rows(HOT_ROWS, SMALL_GROUPS);
    const SpillDir dir;
    const OneLevel forced;
    dstd::Vector<GroupAgg> alone = lists();
    for (GroupAgg& a : sets()) alone.push_back(std::move(a));
    for (const GroupAgg& a : alone)
        for (const dstd::Vector<dstd::String>& keys : {by_k(), NO_KEYS}) {
            CAPTURE(a.out);
            CAPTURE(keys.size());
            const Counts before;
            check_same(ok(lazy_groups(in, keys, {a}, SMALL)),
                       table_groups(in, keys, {&a, 1}));
            // Two values fit.
            if (a.out != "set of flag") CHECK(before.since().sorted > 0);
            CHECK(dir.empty());
        }
}

TEST_CASE("lists, sets, points and quantiles of a group are sorted together") {
    const DataFrame in = mixed_rows(HOT_ROWS, SMALL_GROUPS);
    const SpillDir dir;
    const OneLevel forced;
    for (const dstd::Vector<dstd::String>& keys : {by_k(), NO_KEYS}) {
        CAPTURE(keys.size());
        const Counts before;
        check_same(ok(lazy_groups(in, keys, all_kinds(), SMALL)),
                   table_groups(in, keys, all_kinds()));
        CHECK(before.since().sorted > 0);
        CHECK(before.since().sort_runs > 10);
        CHECK(dir.empty());
    }
}

TEST_CASE("the lists of a table in memory go to disk past the budget") {
    const DataFrame in = mixed_rows(40'000, SMALL_GROUPS);
    for (const auto& aggs :
         {dstd::Vector<GroupAgg>{agg(Agg::Sum, "i64", "sum"),
                                 agg(Agg::SetUnion, "txt", "set", 1.0)},
          dstd::Vector<GroupAgg>{
              agg(Agg::ListSorted, "i64", "list", 0.0, "f64")},
          dstd::Vector<GroupAgg>{agg(Agg::SetUnion, "u64", "joined")}})
        for (const dstd::Vector<dstd::String>& keys : {by_k(), NO_KEYS}) {
            CAPTURE(aggs.back().out);
            CAPTURE(keys.size());
            const DataFrame want = table_groups(in, keys, aggs);
            const SpillDir dir;
            const ConfigGuard guard(CapGuard::with(0, MIB));
            const Counts before;
            check_same(table_groups(in, keys, aggs), want);
            CHECK(before.since().sorted == 1);
        }
}

TEST_CASE("groups of lists that fit open no sort") {
    const DataFrame in = mixed_rows(0, 300);
    const SpillDir dir;
    const Forced forced;
    ops::group_by_probe().spill_at = ops::GroupByProbe::EVERY;
    const Counts before;
    check_same(ok(lazy_groups(in, by_k(), all_kinds(), 8 * MIB)),
               table_groups(in, by_k(), all_kinds()));
    CHECK(before.since().written > 0);
    CHECK(before.since().sorted == 0);
}

TEST_CASE("one list of 20 times the budget keeps to it until it leaves") {
    constexpr std::size_t BUDGET = 1 * MIB;
    constexpr std::int64_t ROWS = 200'000;
    constexpr std::int64_t MORSEL = 4096;
    dstd::Vector<std::int64_t> v, by;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        v.push_back(i * 7919 % ROWS * 1'000'003);
        by.push_back(i * 104'729 % ROWS);
    }
    const DataFrame in = test_types::frame({"v", "by"}, test_types::i64s(v),
                                           test_types::i64s(by));
    for (const auto& aggs :
         {dstd::Vector<GroupAgg>{agg(Agg::ListSorted, "v", "list", 0.0, "by")},
          dstd::Vector<GroupAgg>{agg(Agg::SetUnion, "v", "set", 1.0)}}) {
        CAPTURE(aggs.front().out);
        // An item takes 56 bytes or more in a state.
        check_one_group_peak(in, aggs, MORSEL, BUDGET);
    }
}

TEST_CASE("a list on disk outlives its operator and a slice shares its file") {
    const DataFrame in = mixed_rows(20'000, 3);
    const dstd::Vector<GroupAgg> aggs{
        agg(Agg::ListSorted, "txt", "list", 0.0, "f64"),
        agg(Agg::SetUnion, "i64", "set", 1.0),
        agg(Agg::SetUnion, "txt", "joined")};
    const DataFrame want = table_groups(in, by_k(), aggs);
    const SpillDir dir;
    const OneLevel forced;
    dstd::Vector<DataFrame> pieces;
    {
        const auto op = spilled_op(in, aggs, SMALL);
        pieces = ok(pieces_of(*op));
    }
    const DataFrame got = joined(pieces);
    std::size_t mapped = 0;
    for (const DataFrame& piece : pieces) {
        const Series list = piece.column("list");
        const Series set = piece.column("set");
        const Series text = piece.column("joined");
        if (!spill::is_in_part_file(list.handle()->child()->data)) continue;
        ++mapped;
        CHECK(spill::is_in_part_file(list.handle()->child()->offsets));
        CHECK(spill::is_in_part_file(set.handle()->child()->data));
        CHECK(spill::is_in_part_file(text.handle()->data));
        const Series part = set.slice(0, 1);
        CHECK(part.handle()->child()->data.data() ==
              set.handle()->child()->data.data());
    }
    CHECK(mapped == 1);
    check_same(by_key(got), want);
    pieces.clear();
}

TEST_CASE("a part with lists past one column leaves in ranges of its rows") {
    const dstd::Vector<GroupAgg> aggs = all_kinds();
    const SpillDir dir;
    const OneLevel forced;
    for (const bool in_order : {false, true}) {
        CAPTURE(in_order);
        // A range takes no null key.
        const DataFrame in = mixed_rows(1'000, 30, !in_order);
        const DataFrame all = table_groups(in, by_k(), aggs);
        const auto pieces = [&] {
            const ItemsOfBatch limit(1'100);
            const auto op =
                spilled_op(in, aggs, SMALL,
                           in_order ? ops::KeyRange{1, 0} : ops::KeyRange{});
            return ok(pieces_of(*op));
        }();
        CHECK(pieces.size() > 1);
        std::int64_t last = std::numeric_limits<std::int64_t>::min();
        std::int64_t count = 0;
        for (const DataFrame& piece : pieces) {
            count += piece.num_rows();
            if (!in_order) continue;
            const Series keys = piece.columns[0].materialize();
            const std::int64_t* at = keys.data<std::int64_t>();
            const auto [least, most] =
                std::minmax_element(at, at + keys.length());
            CHECK(*least > last);
            last = *most;
        }
        CHECK(count == all.num_rows());
        check_same(by_key(joined(pieces)), all);
    }
}

TEST_CASE("one list past the most of a column names the column and the key") {
    const DataFrame in = mixed_rows(3'000, 4);
    const SpillDir dir;
    const OneLevel forced;
    const ItemsOfBatch limit(1'000);
    for (const GroupAgg& a :
         {agg(Agg::ListSorted, "txt", "my list", 0.0, "f64"),
          agg(Agg::SetUnion, "i64", "my list", 1.0)}) {
        const auto op = spilled_op(in, {a}, SMALL);
        const auto got = pieces_of(*op);
        REQUIRE_FALSE(got.has_value());
        CHECK(got.error().is(dstd::Condition::InvalidArgument));
        const dstd::StringView why = got.error().c_str();
        CAPTURE(why.data());
        CHECK(why.find("my list") != dstd::StringView::npos);
        CHECK(why.find("k = 0") != dstd::StringView::npos);
    }
    const auto whole = lazy_groups(
        in, NO_KEYS, {agg(Agg::SetUnion, "i64", "my list", 1.0)}, SMALL);
    REQUIRE_FALSE(whole.has_value());
    CHECK(dstd::StringView(whole.error().c_str()).find("my list") !=
          dstd::StringView::npos);
    CHECK(dir.empty());
}

TEST_CASE("lists of blobs that come after a sort has begun change no answer") {
    constexpr std::int64_t N = 4'000;
    enum class Late {
        NewGroup,
        WideKey,
        WideValue,
        BigFirst,
        Negative,
        FloatFirst,
        FloatLast,
        TextLast
    };
    const SpillDir dir;
    const auto rows_from = [](std::int64_t first, std::int64_t least,
                              Series keys) {
        dstd::Vector<std::int64_t> v;
        for (std::int64_t i = first; i < first + N; ++i)
            v.push_back(i * 7919 % (2 * N) + least);
        const Series values = test_types::i64s(v);
        return test_types::frame({"k", "v", "by"}, std::move(keys),
                                 values.share(), values.share());
    };
    for (const Late late :
         {Late::NewGroup, Late::WideKey, Late::WideValue, Late::BigFirst,
          Late::Negative, Late::FloatFirst, Late::FloatLast, Late::TextLast}) {
        CAPTURE(static_cast<int>(late));
        const dstd::Vector<std::int32_t> ones(N, 1);
        DataFrame early = rows_from(
            0, late < Late::BigFirst ? -N : 0,
            test_types::make_fixed<std::int32_t>(TypeId::Int32, ones));
        if (late == Late::WideValue)
            for (const std::size_t c : {1U, 2U})
                early.columns[c] = early.columns[c].cast(TypeId::Int32);
        if (late == Late::Negative)
            early.columns[1] = early.columns[1].cast(TypeId::Uint64);
        if (late == Late::BigFirst) {
            dstd::Vector<std::uint64_t> big;
            for (std::uint64_t i = 0; i < N; ++i)
                big.push_back(PAST_INT64 + i * 7919 % N);
            early.columns[1] =
                test_types::make_fixed<std::uint64_t>(TypeId::Uint64, big);
        }
        if (late == Late::FloatFirst)
            early.columns[1] = early.columns[1].cast(TypeId::Float64);
        DataFrame then = rows_from(
            N, late == Late::BigFirst ? 0 : -N,
            test_types::i64s(dstd::Vector<std::int64_t>(
                static_cast<std::size_t>(N), late == Late::NewGroup ? 2 : 1)));
        if (late == Late::FloatLast) {
            early.columns[1] =
                test_types::i64s(dstd::Vector<std::int64_t>(N, NO_DOUBLE));
            then.columns[1] = then.columns[1].cast(TypeId::Float64);
        }
        if (late == Late::TextLast)
            then.columns[1] = Series::strings(
                dstd::Vector<dstd::String>(static_cast<std::size_t>(N), "x"));
        const auto rows_of = [&](bool spills) {
            const auto op =
                group_op(early,
                         {agg(Agg::ListSorted, "v", "list", 0.0, "by"),
                          agg(Agg::SetUnion, "v", "set", 1.0),
                          agg(Agg::SetUnion, "v", "joined")},
                         spills ? SMALL : 64 * MIB);
            std::int64_t at = 0;
            for (const DataFrame* part : {&early, &then}) {
                const Morsel m = flat_morsel(part->share());
                ok(fold_rows(*op, {&m, 1}, {&at, 1}));
                at += N;
                if (spills) static_cast<void>(ok(op->spill()));
            }
            return by_key(joined(ok(pieces_of(*op))));
        };
        const DataFrame want = rows_of(false);
        const OneLevel forced;
        const Counts before;
        check_same(rows_of(true), want);
        CHECK(before.since().sorted > 0);
    }
}

TEST_CASE(
    "each request for room of a sort of lists that is refused ends well") {
    const DataFrame in = mixed_rows(800, 3);
    const SpillDir dir;
    const OneLevel forced;
    const dstd::Vector<GroupAgg> aggs{
        agg(Agg::ListSorted, "txt", "list", 0.0, "f64"),
        agg(Agg::SetUnion, "i64", "set", 1.0),
        agg(Agg::SetUnion, "txt", "joined"),
        agg(Agg::Quantile, "f64", "median", 0.5)};
    for (const dstd::Vector<dstd::String>& keys : {by_k(), NO_KEYS}) {
        const DataFrame want = table_groups(in, keys, aggs);
        int refused = 0;
        int sorted = 0;
        for (int nth = 1;; ++nth) {
            CAPTURE(nth);
            const Counts before;
            g_refused_ask = nth;
            const auto got = lazy_groups(in, keys, aggs, SMALL);
            const bool is_past = g_refused_ask.exchange(0) != 0;
            sorted += before.since().sorted > 0;
            CHECK(dir.empty());
            if (got) {
                check_same(*got, want);
            } else {
                ++refused;
                CHECK(got.error().is(dstd::Condition::OutOfMemory));
            }
            if (is_past) break;
        }
        CAPTURE(refused);
        CHECK(sorted > 0);
    }
}

TEST_CASE("a sort of lists with no disk is an error and leaves no file") {
    const DataFrame in = mixed_rows(HOT_ROWS, 3);
    const DataFrame want = table_groups(in, NO_KEYS, all_kinds());
    const OneLevel forced;
    dftu_utils_test::SpillFolders folders;
    fill_folders(folders, in, all_kinds(), SMALL, want);
    // The disk fails at the n-th file after the sort has begun, which is one of
    // the runs and later one of the result.
    for (const int nth : {0, 1, 2, 4, 8}) {
        CAPTURE(nth);
        const Counts before;
        int files = 0;
        folders.second.room = nth == 0 ? 0 : -1;
        folders.on_create = [&] {
            if (before.since().sorted > 0 && ++files == nth)
                folders.second.room = 0;
        };
        const auto got = lazy_groups(in, NO_KEYS, all_kinds(), SMALL);
        REQUIRE_FALSE(got.has_value());
        dftu_utils_test::expect_error(got, common::ErrorCode::Io);
        CHECK(before.since().sorted == (nth == 0 ? 0 : 1));
        for (const auto* folder : {&folders.first, &folders.second})
            CHECK(dftu_utils_test::list_dir(folder->path).empty());
    }
}
