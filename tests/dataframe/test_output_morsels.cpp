// SPDX-License-Identifier: MIT
// Ops that make more rows than they read, or one result for the whole input,
// must hand it on in morsels that fit the memory budget, and the rows must be
// the ones an unlimited run gives.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/columns_match.h>
#include <dataframe/frame_values.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/nested_cells.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/native_transform.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/lazy/frame_op.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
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
#include <cstring>
#include <iterator>
#include <numeric>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;
using test_types::morsels;

namespace {

dstd::String key_of(dstd::Span<const Series> cols, std::int64_t r) {
    KeyRefusal refusal;
    dstd::String key = row_key(cols, r, refusal);
    REQUIRE_FALSE(refusal.refused());
    return key;
}

coro::CoroTask<dstd::Result<void>> stream_status(LazyFrame lf,
                                                 std::int64_t max_rows) {
    auto g = lf.stream(max_rows);
    while (true) {
        auto df = co_await g.next();
        if (!df) break;
        if (!*df) co_return df->error();
    }
    co_return dstd::Result<void>();
}

Series list_i64(dstd::Span<const dstd::Vector<std::int64_t>> rows) {
    dstd::Vector<std::int32_t> offsets{0};
    dstd::Vector<std::int64_t> values;
    for (const dstd::Vector<std::int64_t>& row : rows) {
        values.insert(values.end(), row.begin(), row.end());
        offsets.push_back(static_cast<std::int32_t>(values.size()));
    }
    return Series::list(
        offsets, Series::flat_i64(values.data(),
                                  static_cast<std::int64_t>(values.size())));
}

std::size_t share_bytes(std::uint64_t budget) {
    return static_cast<std::size_t>(budget / share::OUTPUT);
}

std::int64_t most_rows(dstd::Span<const DataFrame> parts) {
    std::int64_t most = 0;
    for (const DataFrame& p : parts) most = std::max(most, p.num_rows());
    return most;
}

void add_keys(const DataFrame& p, dstd::Vector<dstd::String>& keys) {
    dstd::Vector<Series> cols;
    for (const Series& c : p.columns) cols.push_back(c.materialize());
    for (std::int64_t r = 0; r < p.num_rows(); ++r)
        keys.push_back(key_of(cols, r));
}

// Every row of every morsel as a key, sorted: the rows, whatever their order.
dstd::Vector<dstd::String> row_set(dstd::Span<const DataFrame> parts) {
    dstd::Vector<dstd::String> keys;
    for (const DataFrame& p : parts) add_keys(p, keys);
    std::sort(keys.begin(), keys.end());
    return keys;
}

dstd::Vector<dstd::String> row_set(const DataFrame& one) {
    dstd::Vector<dstd::String> keys;
    add_keys(one, keys);
    std::sort(keys.begin(), keys.end());
    return keys;
}

// The morsels joined in the order they came.
DataFrame joined(dstd::Span<const DataFrame> parts) {
    dstd::Vector<const DataFrame*> ptrs;
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    return dftu_utils_test::ok(concat(ptrs, ConcatHow::Vertical));
}

// The same rows in the same order: for the ops that keep the order of their
// input, a mix-up of rows between morsels must not pass.
void expect_same_rows(const DataFrame& got, const DataFrame& want) {
    test_types::for_each_column_pair(
        got, want,
        [&](std::size_t, dstd::Vector<Series>& x, dstd::Vector<Series>& y) {
            for (std::int64_t r = 0; r < got.num_rows(); ++r)
                REQUIRE(key_of(x, r) == key_of(y, r));
        });
}

DataFrame ints(dstd::Span<const dstd::String> names, std::int64_t rows,
               std::int64_t mod) {
    DataFrame df;
    df.names = dstd::make_shared_strings(names);
    for (std::size_t c = 0; c < names.size(); ++c) {
        dstd::Vector<std::int64_t> v(static_cast<std::size_t>(rows));
        for (std::int64_t i = 0; i < rows; ++i)
            v[static_cast<std::size_t>(i)] =
                (i * static_cast<std::int64_t>(c + 3)) % mod;
        df.columns.push_back(Series::flat_i64(v.data(), rows));
    }
    return df;
}

// `morsels` morsels of `rows` rows each with an ascending time t and v = 1,
// counting how many the plan has pulled.
class CountedTimes : public Source {
   public:
    CountedTimes(std::int64_t morsels, std::int64_t rows,
                 dstd::SharedPtr<std::int64_t> pulled)
        : morsels_(morsels), rows_(rows), pulled_(std::move(pulled)) {}

    Schema schema() const override {
        const std::int64_t zero = 0;
        const DataType i = Series::flat_i64(&zero, 1).data_type();
        Schema out;
        out.fields = {Field{"t", i, true}, Field{"v", i, true}};
        return out;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Rows>(morsels_, rows_, pulled_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    class Rows : public Cursor {
       public:
        Rows(std::int64_t morsels, std::int64_t rows,
             dstd::SharedPtr<std::int64_t> pulled)
            : morsels_(morsels), rows_(rows), pulled_(std::move(pulled)) {}
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (*pulled_ >= morsels_) co_return MorselResult(dstd::nullopt);
            dstd::Vector<std::int64_t> t(static_cast<std::size_t>(rows_)),
                v(static_cast<std::size_t>(rows_), 1);
            for (std::int64_t i = 0; i < rows_; ++i)
                t[static_cast<std::size_t>(i)] = *pulled_ * rows_ + i;
            ++*pulled_;
            Morsel m;
            m.rows = rows_;
            m.columns.push_back(Series::flat_i64(t.data(), rows_));
            m.columns.push_back(Series::flat_i64(v.data(), rows_));
            co_return MorselResult(std::move(m));
        }

       private:
        std::int64_t morsels_, rows_;
        dstd::SharedPtr<std::int64_t> pulled_;
    };

    std::int64_t morsels_, rows_;
    dstd::SharedPtr<std::int64_t> pulled_;
};

// The morsels pulled from the source when the plan's first morsel came out.
coro::CoroTask<std::int64_t> pulled_at_first(
    LazyFrame lf, dstd::SharedPtr<std::int64_t> pulled) {
    auto g = lf.stream(1000);
    auto first = co_await g.next();
    REQUIRE(first.has_value());
    co_return *pulled;
}

}  // namespace

TEST_SUITE("output morsels") {
    TEST_CASE("group_by_dynamic hands on a window once the time passes it") {
        // Ascending time: a window behind the newest time is final, so the
        // first windows leave long before the input is read.
        constexpr std::int64_t MORSELS = 50;
        auto pulled = dstd::make_shared<std::int64_t>(0);
        const LazyFrame plan =
            LazyFrame::scan(
                dstd::make_shared<CountedTimes>(MORSELS, 1000, pulled))
                .memory_budget(1 << 20)
                .group_by_dynamic("t", 10, 30, {GroupAgg{Agg::Sum, "v", "s"}});
        const std::int64_t at =
            dftu_utils_test::ok(dftracer::utils::default_runtime()
                                    .submit(pulled_at_first(plan, pulled))
                                    .get());
        CHECK(at < MORSELS / 2);
    }

    TEST_CASE("explode of long lists leaves in morsels of the output share") {
        const std::int64_t rows = 2000, len = 50;
        dstd::Vector<std::int32_t> offs(static_cast<std::size_t>(rows) + 1);
        dstd::Vector<std::int64_t> items(static_cast<std::size_t>(rows * len));
        dstd::Vector<std::int64_t> id(static_cast<std::size_t>(rows));
        for (std::int64_t i = 0; i <= rows; ++i)
            offs[static_cast<std::size_t>(i)] =
                static_cast<std::int32_t>(i * len);
        for (std::size_t i = 0; i < items.size(); ++i)
            items[i] = static_cast<std::int64_t>(i);
        for (std::int64_t i = 0; i < rows; ++i)
            id[static_cast<std::size_t>(i)] = i;
        DataFrame df = test_types::frame(
            {"id", "xs"}, Series::flat_i64(id.data(), rows),
            Series::list(offs, Series::flat_i64(
                                   items.data(),
                                   static_cast<std::int64_t>(items.size()))));
        const auto whole = morsels(df.lazy().explode("xs"));
        const auto cut =
            morsels(df.lazy().memory_budget(256 << 10).explode("xs"));
        REQUIRE(most_rows(whole) == rows * len);
        CHECK(most_rows(cut) < 2000);
        CHECK(cut.size() > 40);
        expect_same_rows(joined(cut), joined(whole));
    }

    TEST_CASE("explode counts the wide cells that it repeats") {
        // Row 5 alone makes 2000 rows that each repeat a list of 400 values,
        // and rows 8 to 39 repeat a list too, one of them much wider.
        constexpr std::size_t ROWS = 40;
        using List = dstd::Vector<std::int64_t>;
        dstd::Vector<std::int64_t> id;
        dstd::Vector<List> xs(ROWS), ys(ROWS);
        for (std::size_t i = 0; i < ROWS; ++i) {
            id.push_back(static_cast<std::int64_t>(i));
            const std::size_t values = i == 5 ? 2000 : i < 8 ? i % 3 : 30;
            const std::size_t repeated = i == 5 ? 400 : i == 20 ? 5000 : 10;
            for (std::size_t j = 0; j < values; ++j)
                xs[i].push_back(static_cast<std::int64_t>(i * 10000 + j));
            for (std::size_t j = 0; j < repeated; ++j)
                ys[i].push_back(static_cast<std::int64_t>(i + j));
        }
        dstd::Vector<bool> valid(ROWS, true);
        valid[4] = false;
        const auto bits = test_types::bits_of(valid);
        const auto frame_of_list = [&](Series list) {
            test_types::set_validity(list.handle(), bits.data(), list.length());
            return test_types::frame({"id", "xs", "ys"}, test_types::i64s(id),
                                     std::move(list), list_i64(ys));
        };
        constexpr std::uint64_t BUDGET = 1 << 20;
        const auto check = [&](const DataFrame& df, auto&& op) {
            const DataFrame whole = joined(morsels(op(df.lazy())));
            const auto cut = morsels(op(df.lazy().memory_budget(BUDGET)));
            REQUIRE(whole.num_rows() > 2900);
            for (const DataFrame& p : cut)
                CHECK(spill::columns_bytes(p.columns) <= share_bytes(BUDGET));
            const DataFrame got = joined(cut);
            REQUIRE(got.num_rows() == whole.num_rows());
            REQUIRE(got.names == whole.names);
            for (std::size_t c = 0; c < whole.columns.size(); ++c)
                CHECK(test_types::nested_texts(got.columns[c]) ==
                      test_types::nested_texts(whole.columns[c]));
        };
        const auto explode = [](const LazyFrame& f) { return f.explode("xs"); };
        const auto unnest = [](const LazyFrame& f) { return f.unnest("xs"); };
        const auto keep = [](const LazyFrame& f) {
            return f.unnest("xs", true);
        };
        for (const bool is_large : {false, true}) {
            CAPTURE(is_large);
            const DataFrame df = frame_of_list(
                is_large ? test_types::make_large_list_i64(xs) : list_i64(xs));
            check(df, explode);
            check(df, unnest);
            check(df, keep);
        }
    }

    TEST_CASE("explode sizes each value of a list, not the mean") {
        // Wide texts come first, and a dictionary holds one text for them all.
        constexpr std::size_t VALUES = 4000;
        constexpr std::uint64_t BUDGET = 1 << 20;
        const dstd::String wide(4096, 'w');
        dstd::Vector<dstd::String> texts(VALUES, "s");
        for (std::size_t i = 0; i < 100; ++i) texts[i] = wide;
        const std::int32_t offs[] = {0, 3, static_cast<std::int32_t>(VALUES)};
        const auto check = [&](Series values) {
            const DataFrame df = test_types::frame(
                {"xs"}, Series::list(offs, std::move(values)));
            const auto cut =
                morsels(df.lazy().memory_budget(BUDGET).explode("xs"));
            for (const DataFrame& p : cut)
                CHECK(spill::columns_bytes(p.columns) <= share_bytes(BUDGET));
            expect_same_rows(joined(cut),
                             joined(morsels(df.lazy().explode("xs"))));
        };
        SUBCASE("wide values first") { check(Series::strings(texts)); }
        SUBCASE("a dictionary of one wide text") {
            const dstd::Vector<std::int32_t> codes(VALUES, 0);
            const dstd::Vector<dstd::String> entry{wide};
            check(
                dictionary_from_codes(codes, Series::strings(entry), nullptr));
        }
    }

    TEST_CASE("explode splits a row in every layout of its list") {
        // Each morsel: a list from offset 2 on, an empty one, a null one that
        // spans 3000 values, and a list of 3000 that leaves in parts last.
        constexpr std::int64_t WIDE = 3000;
        constexpr std::uint64_t BUDGET = 64 << 10;
        dstd::Vector<std::int64_t> items(
            static_cast<std::size_t>(5 + 2 * WIDE));
        std::iota(items.begin(), items.end(), 0);
        const std::int32_t offs[] = {2, 5, 5,
                                     static_cast<std::int32_t>(5 + WIDE),
                                     static_cast<std::int32_t>(5 + 2 * WIDE)};
        const std::uint8_t valid = 0b1011;
        const auto lists = [&] {
            return test_types::with_nulls(
                Series::list(offs, test_types::i64s(items)), valid);
        };
        const DataFrame one =
            test_types::frame({"id", "xs", "hidden"},
                              test_types::i64s({0, 1, 2, 3}), lists(), lists());
        const auto plain = [](DataFrame f) { return f; };
        const auto check = [&](auto&& layout) {
            const DataFrame* twice[] = {&one, &one};
            const DataFrame df = layout(dftu_utils_test::ok(concat(twice)));
            const LazyFrame plan = df.lazy().select({"id", "xs"});
            const DataFrame want =
                joined(morsels(df.lazy().select({"id", "xs"}).explode("xs")));
            REQUIRE(want.num_rows() >= 2 * WIDE);
            for (const std::int64_t rows : {1, 3, 1000000}) {
                CAPTURE(rows);
                const auto cut =
                    morsels(plan.memory_budget(BUDGET).explode("xs"), rows);
                CHECK(most_rows(cut) <= 512);
                expect_same_rows(joined(cut), want);
            }
            const DataFrame top = test_types::run(
                plan.memory_budget(BUDGET).explode("xs").head(10).collect());
            expect_same_rows(top, want.head(10));
        };
        SUBCASE("flat") { check(plain); }
        SUBCASE("chunked") {
            check([&](const DataFrame&) {
                DataFrame out = one.share();
                for (Series& c : out.columns) {
                    dstd::Vector<dstd::SharedPtr<dftu_series>> parts(
                        2, dstd::make_shared<dftu_series>(*c.handle()));
                    c = Series{make_chunked(std::move(parts))};
                }
                return out;
            });
        }
        SUBCASE("one constant list") {
            check([&](const DataFrame&) {
                const std::int32_t all[] = {0, static_cast<std::int32_t>(WIDE)};
                dftu_series repeated(
                    *Series::list(all, test_types::i64s(items)).handle());
                repeated.encoding = Encoding::Constant;
                repeated.length = 3;
                const Series column{new dftu_series(repeated)};
                return test_types::frame({"id", "xs", "hidden"},
                                         test_types::i64s({0, 1, 2}),
                                         column.share(), column.share());
            });
        }
        SUBCASE("a selection") {
            check([](const DataFrame& f) {
                DataFrame out = f.share();
                const dstd::Vector<bool> all(
                    static_cast<std::size_t>(f.num_rows()), true);
                for (Series& c : out.columns)
                    c = c.filter(test_types::bool_column(all));
                CHECK(out.columns[1].encoding() == Encoding::Selection);
                return out;
            });
        }
    }

    TEST_CASE("unnest counts the null fields of the empty lists it keeps") {
        constexpr std::size_t ROWS = 4096, FIELDS = 64;
        dstd::Vector<dstd::String> names;
        dstd::Vector<Series> fields;
        for (std::size_t f = 0; f < FIELDS; ++f) {
            names.push_back(dstd::fmt<"f{}">(f));
            fields.push_back(test_types::i64s({1}));
        }
        const dstd::Vector<std::int32_t> offs(ROWS + 1, 0);
        const DataFrame df = test_types::frame(
            {"xs"},
            Series::list(offs, Series::structs(names, std::move(fields))));
        constexpr std::uint64_t BUDGET = 256 << 10;
        const auto cut =
            morsels(df.lazy().memory_budget(BUDGET).unnest("xs", true));
        std::int64_t rows = 0;
        for (const DataFrame& p : cut) {
            CHECK(spill::columns_bytes(p.columns) <= share_bytes(BUDGET));
            rows += p.num_rows();
        }
        CHECK(rows == ROWS);
    }

    TEST_CASE("explode counts the values that a null list spans") {
        constexpr std::uint64_t BUDGET = 1 << 20;
        const std::int32_t xs[] = {0, 1000}, ys[] = {0, 1000};
        const auto values = [] {
            return test_types::i64s(dstd::Vector<std::int64_t>(1000));
        };
        const std::uint8_t null = 0;
        const Series hidden =
            test_types::with_nulls(Series::list(ys, values()), null);
        dstd::Vector<bool> all(1, true);
        for (const bool is_picked : {false, true}) {
            CAPTURE(is_picked);
            const DataFrame df = test_types::frame(
                {"xs", "ys"}, Series::list(xs, values()),
                is_picked ? hidden.filter(test_types::bool_column(all))
                          : hidden.share());
            const auto cut =
                morsels(df.lazy().memory_budget(BUDGET).explode("xs"));
            for (const DataFrame& p : cut)
                CHECK(spill::columns_bytes(p.columns) <= share_bytes(BUDGET));
            CHECK(joined(cut).columns[1].null_count() == 1000);
        }
    }

    TEST_CASE("explode copies few null lists that span many values at once") {
        constexpr std::uint64_t BUDGET = 1 << 20;
        constexpr std::int64_t ROWS = 200, SPANNED = 5000;
        dstd::Vector<std::int32_t> offs;
        for (std::int64_t r = 0; r <= ROWS; ++r)
            offs.push_back(static_cast<std::int32_t>(r * SPANNED));
        const dstd::Vector<std::uint8_t> null((ROWS + 7) / 8, 0);
        const Series hidden = Series::list(
            offs, test_types::i64s(dstd::Vector<std::int64_t>(ROWS * SPANNED)));
        test_types::set_validity(hidden.handle(), null.data(), ROWS);
        const DataFrame df = test_types::frame({"xs"}, hidden.share());
        const auto cut = morsels(df.lazy().memory_budget(BUDGET).explode("xs"));
        CHECK(most_rows(cut) * SPANNED * 8 <=
              static_cast<std::int64_t>(share_bytes(BUDGET)));
        const DataFrame got = joined(cut);
        CHECK(got.num_rows() == ROWS);
        CHECK(got.columns[0].null_count() == ROWS);
    }

    TEST_CASE("a null row of a repeated text takes no text bytes") {
        constexpr std::size_t LONG = 1 << 20;
        const dstd::String text[] = {dstd::String(LONG, 'x')};
        dftu_series repeated(*Series::strings(text).handle());
        repeated.encoding = Encoding::Constant;
        repeated.length = 2;
        repeated.validity =
            test_types::with_nulls(test_types::i64s({0, 0}), std::uint8_t{0b10})
                .handle()
                ->validity;
        repeated.null_count = 1;
        dstd::Vector<dstd::SharedPtr<dftu_series>> parts(
            2, dstd::make_shared<dftu_series>(repeated));
        const Series column{make_chunked(std::move(parts))};
        RowBytes bytes(dstd::Span<const Series>(&column, 1), 4);
        for (const std::size_t r : {0, 2}) CHECK(bytes[r] < 100);
        for (const std::size_t r : {1, 3}) CHECK(bytes[r] >= LONG);
    }

    TEST_CASE("a null text counts the bytes that a gather of it copies") {
        constexpr std::size_t LONG = 1 << 20;
        const dstd::String text[] = {dstd::String(LONG, 'x')};
        const dstd::Vector<bool> all(1, true);
        const Series column = test_types::with_nulls(Series::strings(text), 0)
                                  .filter(test_types::bool_column(all));
        REQUIRE(column.encoding() == Encoding::Selection);
        RowBytes bytes(dstd::Span<const Series>(&column, 1), 1);
        CHECK(bytes[0] >= LONG);
    }

    TEST_CASE("explode reads a repeated null list with no offsets") {
        const std::int32_t offs[] = {0, 1};
        dftu_series repeated(
            *Series::list(offs, test_types::i64s({7})).handle());
        repeated.encoding = Encoding::Constant;
        repeated.offsets = BufferView();
        const std::uint8_t null = 0;
        test_types::set_validity(&repeated, &null, 1);
        const DataFrame df = test_types::frame(
            {"xs"}, Series{new dftu_series(std::move(repeated))});
        const DataFrame got =
            joined(morsels(df.lazy().memory_budget(1 << 20).explode("xs")));
        CHECK(got.num_rows() == 1);
        CHECK(got.columns[0].null_count() == 1);
    }

    TEST_CASE("an empty list leaves with no copy of the values near it") {
        constexpr std::int32_t MANY = 4 << 20;
        const std::int32_t few[] = {0, 0, 1}, many[] = {0, MANY, MANY + 1};
        const auto wide = [&] {
            return Series::list(
                many,
                test_types::i64s(dstd::Vector<std::int64_t>(MANY + 1, 7)));
        };
        const auto check = [](const DataFrame& df) {
            const auto rows_of = [&](const LazyFrame& plan) {
                dstd::Vector<DataFrame> cut;
                const std::size_t peak =
                    dftu_utils_test::peak_of([&] { cut = morsels(plan); });
                CHECK(peak < std::size_t{MANY} * sizeof(std::int64_t) / 4);
                return joined(cut);
            };
            const LazyFrame plan = df.lazy().memory_budget(1 << 20);
            const DataFrame got = rows_of(plan.unnest("xs"));
            REQUIRE(got.num_rows() == 1);
            CHECK(read_i64(got.columns[0], 0) == 7);
            if (df.columns.size() > 1) return;
            const DataFrame exploded = rows_of(plan.explode("xs"));
            REQUIRE(exploded.num_rows() == 2);
            CHECK(exploded.columns[0].is_null(0));
            CHECK(read_i64(exploded.columns[0], 1) == 7);
            CHECK(rows_of(plan.unnest("xs", true)).num_rows() == 2);
        };
        SUBCASE("a null list over many values") {
            check(test_types::frame({"xs"},
                                    test_types::with_nulls(wide(), 0b10)));
        }
        SUBCASE("beside a list of many values") {
            check(test_types::frame({"xs", "ys"},
                                    Series::list(few, test_types::i64s({7})),
                                    wide()));
        }
        SUBCASE("a null of a selection") {
            const dstd::Vector<bool> all(2, true);
            const Series chosen = Series::list(few, test_types::i64s({7}))
                                      .filter(test_types::bool_column(all));
            const DataFrame df = test_types::frame(
                {"xs", "ys"}, test_types::with_nulls(chosen.share(), 0b10),
                wide());
            REQUIRE(df.columns[0].encoding() == Encoding::Selection);
            check(df);
        }
    }

    TEST_CASE("a null struct counts the width of its fields") {
        constexpr std::size_t WIDTH = 64 << 10;
        const auto null_constant = [](const Series& c) {
            dftu_series out(*c.handle());
            out.encoding = Encoding::Constant;
            const std::uint8_t null = 0;
            test_types::set_validity(&out, &null, 1);
            return Series{new dftu_series(std::move(out))};
        };
        const dstd::Vector<dstd::String> one(1, dstd::String(WIDTH, 'x'));
        const Series wide = test_types::make_fixed_size_binary(one, WIDTH);
        const auto check = [&](const Series& column) {
            RowBytes bytes(dstd::Span<const Series>(&column, 1), 1);
            CHECK(bytes[0] >= WIDTH);
        };
        SUBCASE("a null field") {
            check(test_types::one_field("w", null_constant(wide)));
        }
        SUBCASE("a null struct") {
            check(null_constant(test_types::one_field("w", wide.share())));
        }
        SUBCASE("a null code of repeated structs") {
            dftu_series codes(
                *test_types::with_nulls(test_types::i64s({0}), 0).handle());
            codes.type = TypeId::Struct;
            codes.encoding = Encoding::Selection;
            Series base =
                null_constant(test_types::one_field("w", wide.share()));
            codes.nested.push_back(
                {adopt_series(base.release()), dstd::String()});
            check(Series{new dftu_series(std::move(codes))});
        }
        SUBCASE("a null struct in a struct") {
            check(test_types::one_field(
                "s", null_constant(test_types::one_field("w", wide.share()))));
        }
    }

    TEST_CASE("sizing a repeated wide list copies no column of it") {
        constexpr std::int64_t ROWS = 1024, WIDTH = 4096;
        const dstd::Vector<dstd::Vector<std::int64_t>> one(
            1, dstd::Vector<std::int64_t>(WIDTH, 7));
        dftu_series repeated(
            *test_types::make_fixed_size_list_i64(one).handle());
        repeated.encoding = Encoding::Constant;
        repeated.length = ROWS;
        const Series column{new dftu_series(std::move(repeated))};
        RowBytes bytes;
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            bytes = RowBytes(dstd::Span<const Series>(&column, 1), ROWS);
            CHECK(bytes[ROWS - 1] == bytes[0]);
        });
        CHECK(peak < 4 << 20);
        CHECK(bytes[0] >= WIDTH * sizeof(std::int64_t));
        CHECK(dftu_utils_test::peak_of([&] {
                  CHECK(column.data_type().fields.size() == 1);
              }) < 4 << 20);
    }

    TEST_CASE("a repeated struct names its fields") {
        dftu_series repeated(
            *test_types::one_field("w", test_types::i64s({7})).handle());
        repeated.encoding = Encoding::Constant;
        repeated.length = 3;
        const Series column{new dftu_series(std::move(repeated))};
        const DataType type = column.data_type();
        REQUIRE(type.fields.size() == 1);
        CHECK(type.fields[0].name == "w");
        REQUIRE(column.num_children() == 1);
        CHECK(column.field_name(0) == "w");
        CHECK(read_i64(column.child(0), 2) == 7);
        CHECK(type == column.materialize().data_type());
    }

    TEST_CASE("a row has the same size in each window of rows") {
        constexpr std::int64_t ROWS = 2 * RowBytes::WINDOW + 100;
        const auto width = [](std::int64_t r) {
            return static_cast<std::size_t>(r % 7 + r / RowBytes::WINDOW * 10);
        };
        dstd::Vector<dstd::String> text;
        for (std::int64_t r = 0; r < ROWS; ++r)
            text.emplace_back(width(r), 'x');
        const Series column = Series::strings(text);
        RowBytes bytes(dstd::Span<const Series>(&column, 1), ROWS);
        const std::size_t none = bytes[0];
        std::int64_t wrong = 0;
        for (std::int64_t r = 0; r < ROWS; ++r)
            wrong += bytes[r] != none + width(r);
        CHECK(wrong == 0);
        for (const std::int64_t r : {ROWS - 1, std::int64_t{5}})
            CHECK(bytes[r] == none + width(r));
    }

    TEST_CASE("a null text view takes no text bytes") {
        dftu_series views;
        views.type = TypeId::String;
        views.encoding = Encoding::View;
        views.length = 1;
        views.data = new_buffer(16);
        std::memset(writable(views.data), 0x80, 16);
        const std::uint8_t null = 0;
        test_types::set_validity(&views, &null, 1);
        const Series column{new dftu_series(std::move(views))};
        RowBytes bytes(dstd::Span<const Series>(&column, 1), 1);
        CHECK(bytes[0] < 100);
    }

    TEST_CASE("sizing many rows lists few of them at once") {
        constexpr std::int64_t ROWS = 1 << 24;
        const dstd::String text[] = {dstd::String(100, 'x')};
        dftu_series repeated(*Series::strings(text).handle());
        repeated.encoding = Encoding::Constant;
        repeated.length = ROWS;
        const Series columns[] = {test_types::i64s({1}),
                                  Series{new dftu_series(std::move(repeated))}};
        for (const Series& column : columns)
            CHECK(dftu_utils_test::peak_of([&] {
                      RowBytes bytes(dstd::Span<const Series>(&column, 1),
                                     ROWS);
                      CHECK(bytes[ROWS / 2] == bytes[0]);
                      CHECK(bytes[0] >=
                            (column.type() == TypeId::String ? 100 : 8));
                  }) < 1 << 20);
    }

    TEST_CASE("a row hint of zero still explodes") {
        const std::int32_t offs[] = {0, 0, 2};
        const DataFrame df = test_types::frame(
            {"xs"}, Series::list(offs, test_types::i64s({1, 2})));
        auto cursor = dftu_utils_test::ok(
            df.lazy().memory_budget(1 << 20).explode("xs").open_cursor());
        std::int64_t rows = 0;
        while (true) {
            auto next = cursor->next(0);
            const auto m = dftu_utils_test::ok(
                default_runtime().submit(std::move(next)).get());
            if (!m) break;
            rows += m->rows;
        }
        CHECK(rows == 3);
    }

    TEST_CASE("a list whose values alone pass the share leaves in parts") {
        constexpr std::int64_t VALUES = 100000;
        dstd::Vector<std::int64_t> items(static_cast<std::size_t>(VALUES));
        for (std::size_t i = 0; i < items.size(); ++i)
            items[i] = static_cast<std::int64_t>(i);
        const std::int32_t offs[] = {0, static_cast<std::int32_t>(VALUES)};
        const DataFrame df = test_types::frame(
            {"xs"}, Series::list(offs, Series::flat_i64(items.data(), VALUES)));
        const auto cut =
            morsels(df.lazy().memory_budget(256 << 10).explode("xs"));
        CHECK(most_rows(cut) < 5000);
        const Series got = joined(cut).columns[0].materialize();
        REQUIRE(got.length() == VALUES);
        for (std::int64_t i = 0; i < VALUES; ++i)
            REQUIRE(got.data<std::int64_t>()[i] == i);
    }

    TEST_CASE("unpivot of many value columns leaves in morsels of the share") {
        dstd::Vector<dstd::String> names = {"id"};
        for (int c = 0; c < 10; ++c) names.push_back(dstd::fmt<"v{}">(c));
        const dstd::Vector<dstd::String> vals(names.begin() + 1, names.end());
        const DataFrame df = ints(names, 4000, 97);
        const auto whole = morsels(df.lazy().unpivot({"id"}, vals));
        const auto cut =
            morsels(df.lazy().memory_budget(256 << 10).unpivot({"id"}, vals));
        REQUIRE(most_rows(whole) == 40000);
        CHECK(most_rows(cut) < 1500);
        // An unpivot lists a morsel by value column, so the order between
        // morsels follows their size; within a value column the rows keep the
        // order of the input.
        expect_same_rows(
            dftu_utils_test::ok(joined(cut).sort_by("variable", false)),
            dftu_utils_test::ok(joined(whole).sort_by("variable", false)));
    }

    TEST_CASE("a join with many matches leaves in morsels of the share") {
        // 300 right rows match each left row: 180000 output rows.
        DataFrame left =
            ints(dftu_utils_test::span_of<dstd::String>({"k", "a"}), 600, 6);
        DataFrame right =
            ints(dftu_utils_test::span_of<dstd::String>({"k", "b"}), 600, 6);
        const auto whole = morsels(left.lazy().join(right.lazy(), {"k"}));
        const auto cut = morsels(
            left.lazy().memory_budget(128 << 10).join(right.lazy(), {"k"}));
        REQUIRE(row_set(whole).size() == 180000);
        CHECK(most_rows(cut) < 6000);
        CHECK(row_set(cut) == row_set(whole));
    }

    TEST_CASE("an outer join flushes its unmatched right rows in morsels") {
        DataFrame left =
            ints(dftu_utils_test::span_of<dstd::String>({"k", "a"}), 10, 1000);
        DataFrame right = ints(
            dftu_utils_test::span_of<dstd::String>({"k", "b"}), 5000, 100000);
        const auto cut = morsels(left.lazy().memory_budget(64 << 10).join(
            right.lazy(), {"k"}, JoinHow::Right));
        const auto whole =
            morsels(left.lazy().join(right.lazy(), {"k"}, JoinHow::Right));
        CHECK(most_rows(whole) >= 4000);
        CHECK(most_rows(cut) < 1500);
        CHECK(row_set(cut) == row_set(whole));
    }

    TEST_CASE("a cross join whose right side is over the budget spools it") {
        const DataFrame left =
            ints(dftu_utils_test::span_of<dstd::String>({"a", "b"}), 100, 50);
        const DataFrame right = ints(
            dftu_utils_test::span_of<dstd::String>({"c", "d", "e"}), 1500, 70);
        // The right side is 36000 bytes; a 64 KiB budget keeps a quarter of
        // that in memory.
        const std::uint64_t before = cross_join_spooled_rows();
        const auto cut = morsels(left.lazy().memory_budget(64 << 10).join(
            right.lazy(), {}, JoinHow::Cross));
        const DataFrame want =
            dftu_utils_test::ok(left.join(right, {}, JoinHow::Cross));
        REQUIRE(want.num_rows() == 150000);
        CHECK(cross_join_spooled_rows() - before == 1500);
        CHECK(most_rows(cut) < 3000);
        CHECK(row_set(cut) == row_set(want));
        // A right side that fits is not spooled.
        const std::uint64_t mid = cross_join_spooled_rows();
        const DataFrame small =
            ints(dftu_utils_test::span_of<dstd::String>({"c"}), 50, 7);
        const auto kept = morsels(left.lazy().memory_budget(64 << 10).join(
            small.lazy(), {}, JoinHow::Cross));
        CHECK(cross_join_spooled_rows() == mid);
        CHECK(row_set(kept) == row_set(dftu_utils_test::ok(
                                   left.join(small, {}, JoinHow::Cross))));
    }

    TEST_CASE(
        "take and group_by_dynamic leave in morsels of at most max rows") {
        const DataFrame df = ints(
            dftu_utils_test::span_of<dstd::String>({"t", "v"}), 6000, 5000);
        dstd::Vector<std::int64_t> idx;
        for (std::int64_t i = 0; i < 5000; ++i) idx.push_back(5999 - i);
        const auto taken = morsels(df.lazy().take(idx), 1000);
        CHECK(most_rows(taken) <= 1000);
        CHECK(taken.size() >= 5);
        expect_same_rows(joined(taken), df.take(idx));
        // group_by_dynamic needs an ascending time: t = 3 * row.
        const DataFrame tf =
            ints(dftu_utils_test::span_of<dstd::String>({"t", "v"}), 6000,
                 std::int64_t{1} << 40);
        const dstd::Vector<GroupAgg> aggs = {GroupAgg{Agg::Sum, "v", "s"}};
        const auto windows =
            morsels(tf.lazy().group_by_dynamic("t", 7, 7, aggs), 500);
        CHECK(most_rows(windows) <= 500);
        CHECK(windows.size() >= 2);
        expect_same_rows(
            joined(windows),
            dftu_utils_test::ok(tf.group_by_dynamic("t", 7, 7, aggs)));
    }

    TEST_CASE("group_by_dynamic refuses a time that goes back") {
        dstd::Vector<std::int64_t> t{1, 5, 9, 4, 12};
        dstd::Vector<std::int64_t> v{1, 1, 1, 1, 1};
        DataFrame df =
            test_types::frame({"t", "v"}, Series::flat_i64(t.data(), 5),
                              Series::flat_i64(v.data(), 5));
        const dstd::Vector<GroupAgg> aggs = {GroupAgg{Agg::Count, "", "n"}};
        dftu_utils_test::expect_error(
            df.group_by_dynamic("t", 2, 4, aggs),
            dftracer::utils::common::ErrorCode::InvalidArgument,
            "group_by_dynamic: t must ascend, 4 follows 9");
        dftu_utils_test::expect_error(
            dftracer::utils::default_runtime()
                .submit(stream_status(
                    df.lazy().memory_budget(1 << 20).group_by_dynamic("t", 2, 4,
                                                                      aggs),
                    2))
                .get(),
            dftracer::utils::common::ErrorCode::InvalidArgument,
            "group_by_dynamic: t must ascend, 4 follows 9");
    }

    TEST_CASE("an elementwise column op runs one morsel at a time") {
        const DataFrame df = ints(
            dftu_utils_test::span_of<dstd::String>({"t", "v"}), 6000, 5000);
        dftu_scalar five{};
        five.kind = DFTU_SCALAR_TAG_I64;
        five.value.i = 5;
        dftu_scalar zero = five;
        zero.value.i = 0;
        auto column_op = [&](dstd::StringView op, dftu_scalar a) {
            OpArgs args;
            args.str(1, "v")
                .str(2, op)
                .str(3, "")
                .scalar(4, a)
                .scalar(5, zero)
                .str(6, "");
            return df.lazy().frame_op("dftu.frame.column_op", args, {},
                                      dstd::to_strings(df.names));
        };
        const auto add =
            morsels(column_op("dftu.series.add_scalar", five), 1000);
        CHECK(add.size() >= 6);
        CHECK(most_rows(add) <= 1000);
        const DataFrame whole_add =
            joined(morsels(column_op("dftu.series.add_scalar", five)));
        expect_same_rows(joined(add), whole_add);
        // The Python-semantics arithmetic is elementwise too: it streams and
        // gives the rows of the whole-input run.
        for (const char* op :
             {"dftu.series.pow_scalar", "dftu.series.floordiv_scalar",
              "dftu.series.mod_scalar"}) {
            const auto parts = morsels(column_op(op, five), 1000);
            CHECK_MESSAGE(parts.size() >= 6, op);
            CHECK_MESSAGE(most_rows(parts) <= 1000, op);
            expect_same_rows(joined(parts),
                             joined(morsels(column_op(op, five))));
        }
        // A running sum needs the whole column: one result, whole.
        const auto sum = morsels(column_op("dftu.series.cumsum", zero), 1000);
        const DataFrame whole_sum =
            joined(morsels(column_op("dftu.series.cumsum", zero)));
        expect_same_rows(joined(sum), whole_sum);
        CHECK(whole_sum.num_rows() == 6000);
    }

    TEST_CASE("the NaN column ops hand on a morsel before the input is read") {
        constexpr std::int64_t MORSELS = 50;
        dftu_scalar fill{};
        fill.kind = DFTU_SCALAR_TAG_F64;
        fill.value.d = -1.0;
        dftu_scalar zero{};
        zero.kind = DFTU_SCALAR_TAG_I64;
        for (const char* op :
             {"dftu.series.fill_nan", "dftu.series.fillna",
              "dftu.series.na_mask", "dftu.series.notna_mask"}) {
            OpArgs args;
            args.str(1, "v")
                .str(2, op)
                .str(3, "")
                .scalar(4, fill)
                .scalar(5, zero)
                .str(6, "");
            auto pulled = dstd::make_shared<std::int64_t>(0);
            const LazyFrame plan =
                LazyFrame::scan(
                    dstd::make_shared<CountedTimes>(MORSELS, 1000, pulled))
                    .frame_op("dftu.frame.column_op", args, {},
                              dstd::Vector<dstd::String>{"t", "v"});
            const std::int64_t at =
                dftu_utils_test::ok(dftracer::utils::default_runtime()
                                        .submit(pulled_at_first(plan, pulled))
                                        .get());
            CHECK_MESSAGE(at < MORSELS / 2, op);
        }
    }

    TEST_CASE("every elementwise column op is a registered column op") {
        for (const dstd::StringView name :
             lazy_internal::ELEMENTWISE_COLUMN_OPS) {
            const dftu_op_desc* op = dftu_op_find(dstd::String(name).c_str());
            REQUIRE_MESSAGE(op, name);
            CHECK_MESSAGE(dftu_op_kind_of(op->sig) == DFTU_OP_KIND_SERIES,
                          name);
        }
    }

    TEST_CASE("each column op is elementwise or reads the whole column") {
        // The ops whose result row depends on more than its own row, or that
        // change the rows. str_translate reads its table from two columns.
        const dstd::StringView whole[] = {"argsort",
                                          "bfill",
                                          "bottom_k",
                                          "cum_count",
                                          "cum_prod",
                                          "cummax",
                                          "cummin",
                                          "cumsum",
                                          "cut",
                                          "dictionary_encode",
                                          "diff",
                                          "drop_nans",
                                          "drop_nulls",
                                          "duplicated",
                                          "ewm_mean",
                                          "ewm_std",
                                          "ffill",
                                          "filter",
                                          "filter_gt",
                                          "head",
                                          "interpolate",
                                          "is_duplicated",
                                          "is_in",
                                          "is_unique",
                                          "line_filter",
                                          "pct_change",
                                          "qcut",
                                          "rank",
                                          "reverse",
                                          "rolling",
                                          "rolling_median",
                                          "rolling_quantile",
                                          "rolling_std",
                                          "rolling_var",
                                          "sample",
                                          "search_sorted",
                                          "shift",
                                          "slice",
                                          "sort",
                                          "str_translate",
                                          "tail",
                                          "take",
                                          "top_k",
                                          "tz_localize",
                                          "unique"};
        for (std::uint32_t i = 0; i < dftu_op_count(); ++i) {
            const dftu_op_desc* op = dftu_op_at(i);
            const dstd::StringView name = op->name;
            if (dftu_op_kind_of(op->sig) != DFTU_OP_KIND_SERIES ||
                DFTU_OP_SIG_ARG(op->sig, 0) != DFTU_TOK_SERIES)
                continue;
            const dstd::StringView leaf = name.substr(name.rfind('.') + 1);
            const bool listed = std::find(std::begin(whole), std::end(whole),
                                          leaf) != std::end(whole);
            CHECK_MESSAGE(lazy_internal::column_op_elementwise(name) != listed,
                          name);
        }
    }

    TEST_CASE("an elementwise op of one column gives a row from its row") {
        const double f[6] = {0.5, -2.0, 0.0, 7.25, 1.0, -0.25};
        const std::int64_t v[6] = {3, -1, 0, 1 << 20, 5, 7};
        const std::uint8_t valid[1] = {0x37};
        dstd::Vector<Series> inputs;
        inputs.push_back(Series::flat_f64(f, 6, valid));
        inputs.push_back(Series::flat_i64(v, 6, valid));
        inputs.push_back(
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"a B", "", " ff", "10", "Zz", "c"})));
        int ran = 0;
        for (const dstd::StringView name :
             lazy_internal::ELEMENTWISE_COLUMN_OPS) {
            const dftu_op_desc* op = dftu_op_find(dstd::String(name).c_str());
            REQUIRE_MESSAGE(op, name);
            if (DFTU_OP_SIG_ARG(op->sig, 1) != DFTU_TOK_NONE) continue;
            const auto run = [&](const Series& in) {
                const dftu_series* one[1] = {in.handle()};
                return Series{dftu_op_run(op, one, 1, nullptr)};
            };
            for (const Series& in : inputs) {
                const Series all = run(in);
                if (!all.valid()) continue;
                ++ran;
                REQUIRE_MESSAGE(all.length() == 6, name);
                const Series low = run(in.slice(0, 2));
                const Series high = run(in.slice(2, 4));
                INFO(name);
                expect_same_rows(joined(dftu_utils_test::span_of<DataFrame>(
                                     {test_types::frame({"r"}, low.share()),
                                      test_types::frame({"r"}, high.share())})),
                                 test_types::frame({"r"}, all.share()));
            }
        }
        CHECK(ran >= 90);
    }

    TEST_CASE("a frame op over an input with no rows gets typed columns") {
        const DataFrame none =
            ints(dftu_utils_test::span_of<dstd::String>({"t", "v"}), 0, 7);
        dftu_scalar zero{};
        zero.kind = DFTU_SCALAR_TAG_I64;
        OpArgs args;
        args.str(1, "v")
            .str(2, "dftu.series.cumsum")
            .str(3, "")
            .scalar(4, zero)
            .scalar(5, zero)
            .str(6, "");
        // A running sum needs the whole column, so the input is drained first.
        const auto parts =
            morsels(none.lazy().frame_op("dftu.frame.column_op", args, {},
                                         dstd::to_strings(none.names)),
                    64);
        REQUIRE(parts.size() == 1);
        CHECK(parts[0].num_rows() == 0);
        CHECK(parts[0].names == none.names);
        REQUIRE(parts[0].columns.size() == 2);
        CHECK(parts[0].columns[1].type() == TypeId::Int64);
    }

    TEST_CASE("a grouped result with no rows still leaves with its columns") {
        const DataFrame none =
            ints(dftu_utils_test::span_of<dstd::String>({"t", "v"}), 0, 7);
        const dstd::Vector<GroupAgg> aggs = {GroupAgg{Agg::Sum, "v", "s"}};
        const dstd::Vector<dstd::String> want = {"t", "s"};
        for (const std::uint64_t budget :
             {std::uint64_t{0}, std::uint64_t{1} << 20}) {
            INFO("budget=" << budget);
            const LazyFrame in =
                budget ? none.lazy().memory_budget(budget) : none.lazy();
            for (const LazyFrame& lf :
                 {in.group_by(dstd::Vector<dstd::String>{"t"}, aggs),
                  in.group_by_dynamic("t", 7, 7, aggs)}) {
                const auto parts = morsels(lf, 64);
                REQUIRE(parts.size() == 1);
                CHECK(parts[0].num_rows() == 0);
                CHECK(dstd::to_strings(parts[0].names) == want);
                CHECK(parts[0].columns.size() == want.size());
            }
        }
    }

    TEST_CASE("group_by_dynamic with more windows than the budget is eager") {
        // t = 3 * row ascends; v differs per row, so first and last show the
        // row order inside each window.
        const DataFrame df =
            ints(dftu_utils_test::span_of<dstd::String>({"t", "v"}), 20000,
                 std::int64_t{1} << 40);
        const dstd::Vector<GroupAgg> aggs = {
            GroupAgg{Agg::Sum, "v", "s"}, GroupAgg{Agg::Count, "v", "n"},
            GroupAgg{Agg::Min, "t", "lo"}, GroupAgg{Agg::First, "v", "f"},
            GroupAgg{Agg::Last, "v", "l"}};
        for (const auto& [every, period] :
             {dstd::Pair<std::int64_t, std::int64_t>{1, 1}, {3, 3}, {2, 7}}) {
            INFO("every=" << every << " period=" << period);
            const auto got =
                morsels(df.lazy().memory_budget(64 << 10).group_by_dynamic(
                            "t", every, period, aggs),
                        500);
            expect_same_rows(joined(got),
                             dftu_utils_test::ok(df.group_by_dynamic(
                                 "t", every, period, aggs)));
        }
    }

    TEST_CASE("a topk whose rows outgrow the budget is cut from a sort") {
        const DataFrame df =
            ints(dftu_utils_test::span_of<dstd::String>({"a", "b"}), 4000, 100);
        for (const bool largest : {true, false}) {
            const auto cut = morsels(
                df.lazy().memory_budget(64 << 10).topk("a", 3000, largest),
                500);
            // The running best leaves as one morsel; the sort in several.
            CHECK(cut.size() > 1);
            expect_same_rows(joined(cut),
                             dftu_utils_test::ok(df.topk("a", 3000, largest)));
            const auto kept = morsels(
                df.lazy().memory_budget(64 << 20).topk("a", 3000, largest),
                500);
            CHECK(kept.size() == 1);
            expect_same_rows(joined(kept),
                             dftu_utils_test::ok(df.topk("a", 3000, largest)));
        }
    }

    TEST_CASE("a whole-column op under a budget sees the whole input") {
        DataFrame df =
            ints(dftu_utils_test::span_of<dstd::String>({"t"}), 6000, 5000);
        dstd::Vector<double> f(6000);
        for (std::size_t i = 0; i < f.size(); ++i)
            f[i] = static_cast<double>(i % 97) * 0.1;
        df.names.push_back(dstd::SharedString{"v"});
        df.columns.push_back(Series::flat_f64(f.data(), 6000));
        dftu_scalar zero{};
        zero.kind = DFTU_SCALAR_TAG_I64;
        OpArgs args;
        args.str(1, "v")
            .str(2, "dftu.series.cumsum")
            .str(3, "")
            .scalar(4, zero)
            .scalar(5, zero)
            .str(6, "");
        const std::uint64_t before = column_scan_morsels();
        const auto cut = morsels(df.lazy().memory_budget(64 << 10).frame_op(
            "dftu.frame.column_op", args, {}, dstd::to_strings(df.names)));
        CHECK(column_scan_morsels() == before);
        const auto whole = morsels(df.lazy().frame_op(
            "dftu.frame.column_op", args, {}, dstd::to_strings(df.names)));
        expect_same_rows(joined(cut), joined(whole));
    }

    TEST_CASE("a running or positional column op runs one morsel at a time") {
        constexpr std::int64_t ROWS = 6000;
        // Int64 with nulls in runs (a leading run, a run across a morsel
        // edge), Int32 and Float64.
        dstd::Vector<std::int64_t> a(ROWS);
        dstd::Vector<std::int32_t> b(ROWS);
        dstd::Vector<double> c(ROWS);
        dstd::Vector<std::uint8_t> valid((ROWS + 7) / 8, 0xFF);
        for (std::int64_t i = 0; i < ROWS; ++i) {
            const auto k = static_cast<std::size_t>(i);
            a[k] = (i * 7919) % 1000 - 500;
            b[k] = 300'000 - static_cast<std::int32_t>(i % 13) * 1000;
            c[k] = static_cast<double>(i % 41) * 0.5;
            if (i < 3 || (i >= 990 && i < 1010) || i % 250 == 7)
                valid[k >> 3] &= static_cast<std::uint8_t>(~(1u << (k & 7)));
        }
        DataFrame df = test_types::frame(
            {"t", "a", "b", "c"},
            ints(dftu_utils_test::span_of<dstd::String>({"t"}), ROWS, 5000)
                .columns[0]
                .share(),
            Series::flat_i64(a.data(), ROWS, valid.data()),
            Series::flat(TypeId::Int32, b.data(), ROWS, valid.data()),
            Series::flat_f64(c.data(), ROWS, valid.data()));
        dftu_scalar zero{};
        zero.kind = DFTU_SCALAR_TAG_I64;
        auto plan = [&](dstd::StringView col, dstd::StringView op,
                        std::int64_t n, bool budget) {
            dftu_scalar arg = zero;
            arg.value.i = n;
            OpArgs args;
            args.str(1, col)
                .str(2, op)
                .str(3, "")
                .scalar(4, arg)
                .scalar(5, zero)
                .str(6, "");
            LazyFrame lf = df.lazy();
            if (budget) lf = lf.memory_budget(64 << 10);
            return lf.frame_op("dftu.frame.column_op", args, {},
                               dstd::to_strings(df.names));
        };
        struct Case {
            const char* column;
            const char* op;
            std::int64_t n;
            bool streams;
        };
        const Case cases[] = {
            {"a", "dftu.series.cumsum", 0, true},
            {"b", "dftu.series.cumsum", 0, true},
            {"a", "dftu.series.cum_prod", 0, true},
            {"a", "dftu.series.cummax", 0, true},
            {"b", "dftu.series.cummin", 0, true},
            {"a", "dftu.series.ffill", 0, true},
            {"c", "dftu.series.ffill", 0, true},
            {"a", "dftu.series.diff", 0, true},
            {"b", "dftu.series.diff", 0, true},
            {"c", "dftu.series.diff", 0, true},
            {"a", "dftu.series.shift", 0, true},
            {"a", "dftu.series.shift", 3, true},
            {"c", "dftu.series.shift", 1000, true},
            {"c", "dftu.series.shift", 1500, false},
            {"c", "dftu.series.cumsum", 0, false},
            {"c", "dftu.series.cummax", 0, false},
            {"a", "dftu.series.shift", -2, false},
        };
        for (const Case& k : cases) {
            CAPTURE(dstd::String(k.column));
            CAPTURE(dstd::String(k.op));
            CAPTURE(k.n);
            const std::uint64_t before = column_scan_morsels();
            const auto cut = morsels(plan(k.column, k.op, k.n, true), 1000);
            const std::uint64_t ran = column_scan_morsels() - before;
            if (k.streams) {
                CHECK(ran >= 6);
                CHECK(cut.size() >= 6);
                CHECK(most_rows(cut) <= 1000);
            } else {
                CHECK(ran == 0);
            }
            const DataFrame whole =
                joined(morsels(plan(k.column, k.op, k.n, false)));
            REQUIRE(whole.num_rows() == ROWS);
            expect_same_rows(joined(cut), whole);
        }
    }

    TEST_CASE("a cumsum keeps its exact sum from morsel to morsel") {
        const std::int64_t v[] = {
            std::int64_t{1} << 62, std::int64_t{1} << 62, std::int64_t{1} << 62,
            -(std::int64_t{1} << 62), -(std::int64_t{1} << 62)};
        const DataFrame df = test_types::frame(
            {"v"},
            Series::flat_i64(v, static_cast<std::int64_t>(std::size(v))));
        dftu_scalar zero{};
        zero.kind = DFTU_SCALAR_TAG_I64;
        OpArgs args;
        args.str(1, "v")
            .str(2, "dftu.series.cumsum")
            .str(3, "")
            .scalar(4, zero)
            .scalar(5, zero)
            .str(6, "");
        for (const std::int64_t rows : {1, 2, 5}) {
            CAPTURE(rows);
            const DataFrame got =
                joined(morsels(df.lazy().memory_budget(64 << 10).frame_op(
                                   "dftu.frame.column_op", args, {},
                                   dstd::to_strings(df.names)),
                               rows));
            const Series& sum = got.columns.at(0);
            CHECK(sum.data<std::int64_t>()[0] == v[0]);
            CHECK(sum.null_count() == 3);
            CHECK(sum.data<std::int64_t>()[4] == v[0]);
        }
    }

    TEST_CASE("with_column of a column runs one morsel at a time") {
        const DataFrame df = ints(
            dftu_utils_test::span_of<dstd::String>({"t", "v"}), 6000, 5000);
        const DataFrame extra =
            ints(dftu_utils_test::span_of<dstd::String>({"w"}), 6000, 77);
        for (const char* name : {"w", "v"}) {
            OpArgs args;
            args.str(1, name).series(2, extra.columns[0].handle());
            auto plan = [&](bool budget) {
                LazyFrame lf = df.lazy();
                if (budget) lf = lf.memory_budget(64 << 10);
                return lf.frame_op("dftu.frame.with_column", args, {}, {});
            };
            const std::uint64_t before = column_scan_morsels();
            const auto cut = morsels(plan(true), 1000);
            CHECK(column_scan_morsels() - before >= 6);
            CHECK(cut.size() >= 6);
            CHECK(most_rows(cut) <= 1000);
            expect_same_rows(joined(cut),
                             df.with_column(name, extra.columns[0]).value());
        }
    }

    TEST_CASE("frame ops with a lazy twin or a lazy form do not collect") {
        const DataFrame df = ints(
            dftu_utils_test::span_of<dstd::String>({"t", "v", "w"}), 6000, 100);
        const auto streamed = [](const LazyFrame& lf) {
            return lf.explain().find("frame_op") == dstd::String::npos;
        };
        {
            dstd::Vector<std::uint8_t> bits(6000 / 8 + 1, 0);
            for (std::int64_t i = 0; i < 6000; i += 3)
                bits[static_cast<std::size_t>(i >> 3)] |=
                    static_cast<std::uint8_t>(1u << (i & 7));
            const Series mask = Series::flat(TypeId::Bool, bits.data(), 6000);
            OpArgs args;
            args.series(1, mask.handle());
            const LazyFrame lf = df.lazy().frame_op("dftu.frame.filter", args);
            CHECK(streamed(lf));
            expect_same_rows(joined(morsels(lf, 1000)), df.filter(mask));
        }
        {
            const char* by[] = {"v", "w"};
            const std::int32_t flags[] = {1, 0};
            const std::int32_t last[] = {1};
            OpArgs args;
            args.strlist(1, {by, 2}).i32list(2, flags).i32list(3, last);
            const LazyFrame lf =
                df.lazy().frame_op("dftu.frame.sort_by_multi_per_col", args);
            CHECK(streamed(lf));
            expect_same_rows(
                joined(morsels(lf, 1000)),
                dftu_utils_test::ok(df.sort_by_multi(
                    dftu_utils_test::span_of<dstd::String>({"v", "w"}),
                    dstd::Vector<std::uint8_t>{1, 0})));
        }
        {
            const dstd::Vector<GroupAgg> aggs = {GroupAgg{Agg::Sum, "v", "s"}};
            const dftu_group_agg raw[] = {{"sum", "v", "s"}};
            OpArgs args;
            args.str(1, "t").i64(2, 7).i64(3, 7).agglist(4, raw);
            const DataFrame sorted =
                dftu_utils_test::ok(df.sort_by("t", false));
            const LazyFrame lf =
                sorted.lazy().frame_op("dftu.frame.group_by_dynamic", args);
            CHECK(streamed(lf));
            expect_same_rows(
                joined(morsels(lf, 500)),
                dftu_utils_test::ok(sorted.group_by_dynamic("t", 7, 7, aggs)));
        }
    }
}
