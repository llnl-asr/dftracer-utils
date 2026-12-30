// SPDX-License-Identifier: MIT
// A join does not match a null key with a null key unless `nulls_equal`: every
// kind against hand-computed rows, several null rows, a null in one of two
// keys, the refusals, the lazy and the spilled join, and the C ABI.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

// A string column with nulls where `validity` bit i is 0.
Series strs(dstd::Vector<dstd::String> v, dstd::Vector<std::uint8_t> validity) {
    dstd::Vector<dstd::StringView> views(v.begin(), v.end());
    return Series::strings(dstd::Span<const dstd::StringView>(views),
                           validity.data());
}

dstd::String cell(const Series& c, std::int64_t i) {
    if (c.is_null(i)) return "null";
    if (c.type() == dftracer::utils::dataframe::TypeId::String)
        return dstd::String(c.string_at(i));
    return dstd::to_string(c.data<std::int64_t>()[i]);
}

// The rows as sorted text, one string per row: order is not part of a join's
// contract for the spilled path.
dstd::Vector<dstd::String> rows(const DataFrame& df) {
    dstd::Vector<Series> cols;
    for (const Series& c : df.columns) cols.push_back(c.materialize());
    dstd::Vector<dstd::String> out;
    for (std::int64_t r = 0; r < df.num_rows(); ++r) {
        dstd::String line;
        for (std::size_t c = 0; c < cols.size(); ++c)
            line += (c ? "," : "") + cell(cols[c], r);
        out.push_back(line);
    }
    std::sort(out.begin(), out.end());
    return out;
}

using Rows = dstd::Vector<dstd::String>;

// left: k = [a, null, c], x = [1, 2, 3]; right: k = [a, null], y = [10, 20].
DataFrame left() {
    return frame({"k", "x"}, strs({"a", "", "c"}, {0b101}), i64s({1, 2, 3}));
}
DataFrame right() {
    return frame({"k", "y"}, strs({"a", ""}, {0b01}), i64s({10, 20}));
}

DataFrame join(const DataFrame& l, const DataFrame& r, JoinHow how,
               bool nulls_equal) {
    return dftu_utils_test::ok(
        l.join(r, dftu_utils_test::span_of<dstd::String>({"k"}), how, "_right",
               nulls_equal));
}

LazyFrame lazy_of(const DataFrame& d, std::uint64_t budget = 0) {
    DataFrame copy{d.names, [&] {
                       dstd::Vector<Series> c;
                       for (const Series& s : d.columns) c.push_back(s.share());
                       return c;
                   }()};
    LazyFrame lf =
        LazyFrame::scan(dstd::make_shared<InMemorySource>(std::move(copy)));
    return budget ? lf.memory_budget(budget) : lf;
}

}  // namespace

TEST_SUITE("join null keys") {
    TEST_CASE("by default a null key never matches") {
        CHECK(rows(join(left(), right(), JoinHow::Inner, false)) ==
              Rows{"a,1,10"});
    }

    TEST_CASE("with nulls_equal a null key matches a null key") {
        const DataFrame out = join(left(), right(), JoinHow::Inner, true);
        CHECK(rows(out) == Rows{"a,1,10", "null,2,20"});
    }

    TEST_CASE("every kind with nulls_equal") {
        CHECK(rows(join(left(), right(), JoinHow::Left, true)) ==
              Rows{"a,1,10", "c,3,null", "null,2,20"});
        CHECK(rows(join(left(), right(), JoinHow::Right, true)) ==
              Rows{"a,1,10", "null,2,20"});
        CHECK(rows(join(left(), right(), JoinHow::Outer, true)) ==
              Rows{"a,1,10", "c,3,null", "null,2,20"});
        CHECK(rows(join(left(), right(), JoinHow::Semi, true)) ==
              Rows{"a,1", "null,2"});
        CHECK(rows(join(left(), right(), JoinHow::Anti, true)) == Rows{"c,3"});
    }

    TEST_CASE("the default is unchanged for every kind") {
        CHECK(rows(join(left(), right(), JoinHow::Left, false)) ==
              Rows{"a,1,10", "c,3,null", "null,2,null"});
        CHECK(rows(join(left(), right(), JoinHow::Semi, false)) == Rows{"a,1"});
        CHECK(rows(join(left(), right(), JoinHow::Anti, false)) ==
              Rows{"c,3", "null,2"});
    }

    TEST_CASE("right and outer append the unmatched right rows") {
        const DataFrame l =
            frame({"k", "x"}, strs({"a", ""}, {0b01}), i64s({1, 2}));
        const DataFrame r =
            frame({"k", "y"}, strs({"a", "", "z", ""}, {0b0101}),
                  i64s({10, 20, 30, 40}));
        // The left null row matches both right nulls; z has no match.
        CHECK(rows(join(l, r, JoinHow::Outer, true)) ==
              Rows{"a,1,10", "null,2,20", "null,2,40", "z,null,30"});
        // Without the option the three right rows left over are appended.
        CHECK(rows(join(l, r, JoinHow::Outer, false)) ==
              Rows{"a,1,10", "null,2,null", "null,null,20", "null,null,40",
                   "z,null,30"});
    }

    TEST_CASE("several null rows on each side") {
        const DataFrame l = frame({"k", "x"}, i64s({0, 0}, {0}), i64s({1, 2}));
        const DataFrame r =
            frame({"k", "y"}, i64s({0, 0}, {0}), i64s({10, 20}));
        CHECK(join(l, r, JoinHow::Inner, true).num_rows() == 4);
        CHECK(join(l, r, JoinHow::Inner, false).num_rows() == 0);
    }

    TEST_CASE("one of two key columns is null") {
        const DataFrame l = frame({"a", "b", "x"}, i64s({7, 7}),
                                  i64s({0, 1}, {0b10}), i64s({1, 2}));
        const DataFrame r =
            frame({"a", "b", "y"}, i64s({7}), i64s({0}, {0}), i64s({10}));
        const DataFrame out = dftu_utils_test::ok(
            l.join(r, dftu_utils_test::span_of<dstd::String>({"a", "b"}),
                   JoinHow::Inner, "_right", true));
        CHECK(rows(out) == Rows{"7,null,1,10"});
        CHECK(dftu_utils_test::ok(
                  l.join(r, dftu_utils_test::span_of<dstd::String>({"a", "b"}),
                         JoinHow::Inner, "_right", false))
                  .num_rows() == 0);
    }

    TEST_CASE("an integer key column with nulls") {
        const DataFrame l =
            frame({"k", "x"}, i64s({1, 0, 3}, {0b101}), i64s({1, 2, 3}));
        const DataFrame r =
            frame({"k", "y"}, i64s({1, 0}, {0b01}), i64s({10, 20}));
        CHECK(rows(join(l, r, JoinHow::Inner, true)) ==
              Rows{"1,1,10", "null,2,20"});
        CHECK(rows(join(l, r, JoinHow::Inner, false)) == Rows{"1,1,10"});
    }

    TEST_CASE("cross, lookup and nest refuse the option") {
        for (JoinHow how : {JoinHow::Cross, JoinHow::Lookup, JoinHow::Nest}) {
            dftu_utils_test::expect_error(
                left().join(right(),
                            dftu_utils_test::span_of<dstd::String>({"k"}), how,
                            "_right", true),
                dftracer::utils::common::ErrorCode::InvalidArgument);
        }
        const auto crossed =
            left().join(right(), dftu_utils_test::span_of<dstd::String>({"k"}),
                        JoinHow::Cross, "_right", true);
        REQUIRE_FALSE(crossed.has_value());
        CHECK(dstd::String(crossed.error().c_str()).find("cross") !=
              dstd::String::npos);
    }

    TEST_CASE("a lazy join gives the eager rows") {
        for (JoinHow how : {JoinHow::Inner, JoinHow::Left, JoinHow::Right,
                            JoinHow::Outer, JoinHow::Semi, JoinHow::Anti}) {
            const DataFrame lazy_out =
                run(lazy_of(left())
                        .join(lazy_of(right()), {"k"}, how, "_right", true)
                        .collect(2));
            CHECK(rows(lazy_out) == rows(join(left(), right(), how, true)));
        }
    }

    TEST_CASE("a lazy join refuses the option for cross, lookup and nest") {
        dftu_utils_test::expect_error(
            lazy_of(left())
                .join(lazy_of(right()), {"k"}, JoinHow::Lookup, "_right", true)
                .status(),
            dftracer::utils::common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("a spilled join gives the in-memory rows") {
        // A right side much larger than the budget forces the partitioned path.
        dstd::Vector<std::int64_t> keys, ys;
        dstd::Vector<std::uint8_t> validity((2000 + 7) / 8, 0xFF);
        for (std::int64_t i = 0; i < 2000; ++i) {
            keys.push_back(i % 50);
            ys.push_back(i);
            if (i % 7 == 0)
                validity[static_cast<std::size_t>(i >> 3)] &=
                    static_cast<std::uint8_t>(~(1u << (i & 7)));
        }
        dstd::Vector<std::int64_t> lkeys{0, 1, 2, 0, 5}, lx{1, 2, 3, 4, 5};
        const DataFrame r = frame({"k", "y"}, i64s(keys, validity), i64s(ys));
        const DataFrame l = frame({"k", "x"}, i64s(lkeys, {0b10111}), i64s(lx));
        for (JoinHow how :
             {JoinHow::Inner, JoinHow::Left, JoinHow::Outer, JoinHow::Semi}) {
            const DataFrame memory = join(l, r, how, true);
            const DataFrame spilled =
                run(lazy_of(l, 256)
                        .join(lazy_of(r), {"k"}, how, "_right", true)
                        .collect(100));
            CHECK(rows(spilled) == rows(memory));
        }
    }

    TEST_CASE("a side whose key has no type joins as nulls of the other type") {
        const auto lefts = [](Series k) {
            return frame({"k", "x"}, std::move(k), i64s({1, 2}));
        };
        const auto rights = [](Series k) {
            return frame({"k", "y"}, std::move(k), i64s({10, 20}));
        };
        const Series text = strs({"a", ""}, {0b01});
        const Series nulls = strs({"", ""}, {0b00});
        for (JoinHow how : {JoinHow::Inner, JoinHow::Left, JoinHow::Right,
                            JoinHow::Outer, JoinHow::Semi, JoinHow::Anti})
            for (const bool nulls_equal : {false, true})
                for (const std::uint64_t budget : {0, 64}) {
                    CAPTURE(static_cast<int>(how));
                    CAPTURE(nulls_equal);
                    CAPTURE(budget);
                    const auto same = [&](const DataFrame& l,
                                          const DataFrame& r,
                                          const DataFrame& want) {
                        CHECK(rows(join(l, r, how, nulls_equal)) == rows(want));
                        CHECK(rows(run(lazy_of(l, budget)
                                           .join(lazy_of(r), {"k"}, how,
                                                 "_right", nulls_equal)
                                           .collect(1))) == rows(want));
                    };
                    same(lefts(untyped_nulls(2)), rights(text.share()),
                         join(lefts(nulls.share()), rights(text.share()), how,
                              nulls_equal));
                    same(lefts(text.share()), rights(untyped_nulls(2)),
                         join(lefts(text.share()), rights(nulls.share()), how,
                              nulls_equal));
                }
    }

    TEST_CASE("left blocks with and without values of the key join one right") {
        const DataFrame parts[] = {
            frame({"k", "x"}, untyped_nulls(1), i64s({1})),
            frame({"k", "x"}, strs({"a"}, {0b1}), i64s({2})),
            frame({"k", "x"}, untyped_nulls(1), i64s({3}))};
        for (const std::uint64_t budget : {0, 64}) {
            LazyFrame lf =
                LazyFrame::scan(dstd::make_shared<UntypedSource>(parts, 2));
            if (budget) lf = lf.memory_budget(budget);
            const DataFrame got =
                run(lf.join(lazy_of(right()), {"k"}, JoinHow::Left).collect(1));
            CHECK(rows(got) == Rows{"a,2,10", "null,1,null", "null,3,null"});
        }
    }

    TEST_CASE("C ABI: the flag selects the rule") {
        const DataFrame l = left();
        const DataFrame r = right();
        dftu_dataframe* lh = dftu_dataframe_new(
            dstd::Vector<const char*>{"k", "x"}.data(),
            dstd::Vector<dftu_series*>{l.columns[0].share().release(),
                                       l.columns[1].share().release()}
                .data(),
            2);
        dftu_dataframe* rh = dftu_dataframe_new(
            dstd::Vector<const char*>{"k", "y"}.data(),
            dstd::Vector<dftu_series*>{r.columns[0].share().release(),
                                       r.columns[1].share().release()}
                .data(),
            2);
        REQUIRE(lh);
        REQUIRE(rh);
        const char* on[] = {"k"};
        dftu_dataframe* strict =
            dftu_dataframe_join(lh, rh, on, on, 1, DFTU_JOIN_INNER, nullptr, 0);
        dftu_dataframe* nulls =
            dftu_dataframe_join(lh, rh, on, on, 1, DFTU_JOIN_INNER, nullptr, 1);
        REQUIRE(strict);
        REQUIRE(nulls);
        CHECK(dftu_dataframe_num_rows(strict) == 1);
        CHECK(dftu_dataframe_num_rows(nulls) == 2);
        CHECK(dftu_dataframe_join(lh, rh, on, on, 1, DFTU_JOIN_CROSS, nullptr,
                                  1) == nullptr);
        dftu_dataframe* ll = nullptr;
        dftu_lazyframe* lz = dftu_dataframe_lazy(lh);
        dftu_lazyframe* rz = dftu_dataframe_lazy(rh);
        dftu_lazyframe* jl =
            dftu_lazyframe_join(lz, rz, on, on, 1, DFTU_JOIN_INNER, nullptr, 1);
        REQUIRE(jl);
        ll = dftu_lazyframe_collect(jl, 0);
        REQUIRE(ll);
        CHECK(dftu_dataframe_num_rows(ll) == 2);
        CHECK(dftu_lazyframe_join(lz, rz, on, on, 1, DFTU_JOIN_NEST, "n", 1) ==
              nullptr);
        dftu_dataframe_free(ll);
        dftu_lazyframe_free(jl);
        dftu_lazyframe_free(rz);
        dftu_lazyframe_free(lz);
        dftu_dataframe_free(nulls);
        dftu_dataframe_free(strict);
        dftu_dataframe_free(rh);
        dftu_dataframe_free(lh);
    }
}
