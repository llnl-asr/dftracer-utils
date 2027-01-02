// SPDX-License-Identifier: MIT
// Expressions read flat, view, dictionary and chunked inputs in place and give
// the values of the same inputs joined into flat buffers.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/expr_ok.h>
#include <dataframe/frame_values.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

using Row = dstd::Optional<dstd::String>;
using Rows = dstd::Vector<Row>;
using Bounds = dstd::Vector<std::int64_t>;

const char* const POOL[] = {"read", "write", "a name of exactly 16", "",
                            "a considerably longer name than the others"};

bool null_at(std::int64_t i) { return i % 7 == 3; }

dstd::Vector<std::uint8_t> valid_bits(std::int64_t n) {
    dstd::Vector<std::uint8_t> v(static_cast<std::size_t>((n + 7) / 8), 0);
    for (std::int64_t i = 0; i < n; ++i)
        if (!null_at(i))
            v[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    return v;
}

Series ints(std::int64_t n, bool nulls) {
    dstd::Vector<std::int64_t> d;
    for (std::int64_t i = 0; i < n; ++i) d.push_back(i % 1000 - 300);
    auto v = valid_bits(n);
    return Series::flat_i64(d.data(), n, nulls ? v.data() : nullptr);
}

Series floats(std::int64_t n, bool nulls) {
    dstd::Vector<double> d;
    for (std::int64_t i = 0; i < n; ++i)
        d.push_back(static_cast<double>(i % 97) * 0.5);
    auto v = valid_bits(n);
    return Series::flat_f64(d.data(), n, nulls ? v.data() : nullptr);
}

Series bools(std::int64_t n) {
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>((n + 7) / 8), 0);
    for (std::int64_t i = 0; i < n; ++i)
        if (i % 3 != 1)
            bits[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    auto v = valid_bits(n);
    return Series::flat(TypeId::Bool, bits.data(), n, v.data());
}

Series strings(std::int64_t n, bool nulls) {
    dstd::Vector<std::int32_t> off{0};
    dstd::String data;
    for (std::int64_t i = 0; i < n; ++i) {
        if (!(nulls && null_at(i))) data += POOL[(i * 3 + 1) % 5];
        off.push_back(static_cast<std::int32_t>(data.size()));
    }
    auto v = valid_bits(n);
    return Series{dftu_series_new_string(
        static_cast<dftu_dtype>(TypeId::String), off.data(), data.data(), n,
        nulls ? v.data() : nullptr)};
}

Series as_view(const Series& flat) {
    ViewBuilder b;
    dftu_utils_test::ok(b.try_append_column(*flat.handle()));
    return b.finish(TypeId::String, false);
}

Series chunk(const Series& flat, const Bounds& bounds) {
    dstd::Vector<dstd::SharedPtr<dftu_series>> parts;
    for (std::size_t k = 0; k + 1 < bounds.size(); ++k) {
        Series p{dftu_series_slice(flat.handle(), bounds[k],
                                   bounds[k + 1] - bounds[k])};
        parts.push_back(dstd::make_shared<dftu_series>(*p.handle()));
    }
    return Series{make_chunked(std::move(parts))};
}

void same(const Series& got, const Series& want) {
    REQUIRE(got.length() == want.length());
    CHECK(got.type() == want.type());
    CHECK(got.null_count() == want.null_count());
    CHECK(reprs(got) == reprs(want));
}

Series joined(const Series& s) { return s.materialize(); }

dstd::Vector<const Series*> ptrs(dstd::Span<const Series> v) {
    dstd::Vector<const Series*> p;
    for (const Series& s : v) p.push_back(&s);
    return p;
}

dstd::Vector<Expr> roots() {
    return {col(0) + col(1), col(0) > std::int64_t{100},
            expr_str_pred(StrPredOp::Contains, col(2), "name"),
            expr_str_size(col(2), true)};
}

void compare(dstd::Span<const Series> in, dstd::Span<const Series> flat,
             bool expect_chunked) {
    const dstd::Vector<Expr> rs = roots();
    const dstd::Vector<Series> got =
        dftu_utils_test::eval_many_ok(rs, ptrs(in));
    const dstd::Vector<Series> want =
        dftu_utils_test::eval_many_ok(rs, ptrs(flat));
    REQUIRE(got.size() == want.size());
    for (std::size_t k = 0; k < got.size(); ++k) {
        CAPTURE(k);
        same(got[k], want[k]);
        if (expect_chunked) CHECK(got[k].encoding() == Encoding::Chunked);
    }
}

dftracer::utils::dataframe::DataFrame run(
    dftracer::utils::coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

}  // namespace

TEST_SUITE("eval inputs in place") {
    TEST_CASE("flat, view and dictionary inputs with nulls") {
        constexpr std::int64_t M = 1000;
        for (bool nulls : {false, true})
            for (int layout = 0; layout < 3; ++layout) {
                CAPTURE(nulls);
                CAPTURE(layout);
                Series s = strings(M, nulls);
                Series laid = layout == 1   ? as_view(s)
                              : layout == 2 ? s.dictionary_encode()
                                            : s.share();
                dstd::Vector<Series> in;
                in.push_back(ints(M, nulls));
                in.push_back(floats(M, nulls));
                in.push_back(std::move(laid));
                dstd::Vector<Series> flat;
                flat.push_back(ints(M, nulls));
                flat.push_back(floats(M, nulls));
                flat.push_back(std::move(s));
                compare(in, flat, false);
            }
    }

    TEST_CASE("chunked inputs with equal bounds give a chunked result") {
        constexpr std::int64_t M = 1000;
        const Bounds b{0, 130, 131, 700, M};
        dstd::Vector<Series> in, flat;
        in.push_back(chunk(ints(M, true), b));
        in.push_back(chunk(floats(M, true), b));
        in.push_back(chunk(strings(M, true), b));
        for (const Series& c : in) flat.push_back(joined(c));
        compare(in, flat, true);
        const dstd::Vector<Series> outs =
            dftu_utils_test::eval_many_ok(roots(), ptrs(in));
        const Series& out = outs[0];
        REQUIRE(out.handle()->is_chunked());
        CHECK(out.handle()->nested.size() == b.size() - 1);
        for (std::size_t k = 0; k + 1 < b.size(); ++k)
            CHECK(out.handle()->nested[k].series->length == b[k + 1] - b[k]);
    }

    TEST_CASE("chunked view and dictionary strings with equal bounds") {
        constexpr std::int64_t M = 500;
        const Bounds b{0, 200, M};
        for (int layout = 1; layout < 3; ++layout) {
            Series s = strings(M, true);
            Series laid = layout == 1 ? as_view(s) : s.dictionary_encode();
            dstd::Vector<Series> in, flat;
            in.push_back(chunk(ints(M, true), b));
            in.push_back(chunk(floats(M, true), b));
            in.push_back(chunk(laid, b));
            for (const Series& c : in) flat.push_back(joined(c));
            compare(in, flat, true);
        }
    }

    TEST_CASE("chunked inputs with different bounds equal the joined ones") {
        constexpr std::int64_t M = 150000;
        dstd::Vector<Series> in, flat;
        in.push_back(chunk(ints(M, true), {0, 70000, M}));
        in.push_back(chunk(floats(M, true), {0, 50000, 100000, M}));
        in.push_back(chunk(strings(M, true), {0, 65536, 65537, M}));
        for (const Series& c : in) flat.push_back(joined(c));
        compare(in, flat, false);
    }

    TEST_CASE("a chunked input mixed with a flat one") {
        constexpr std::int64_t M = 150000;
        dstd::Vector<Series> in, flat;
        in.push_back(chunk(ints(M, true), {0, 70000, M}));
        in.push_back(floats(M, true));
        in.push_back(strings(M, true));
        for (const Series& c : in) flat.push_back(joined(c));
        compare(in, flat, false);
    }

    TEST_CASE(
        "a plain column of only nulls takes the type its expression names") {
        const std::int64_t values[] = {1, 2};
        const Series none = Series::nulls(TypeId::Int64, 2);
        const Series some = Series::flat_i64(values, 2);
        const Series* in[] = {&none, &some};
        const Expr named[] = {expr_typed_col(0, TypeId::String),
                              expr_typed_col(1, TypeId::String), expr_col(0)};
        const dstd::Vector<Series> got =
            dftu_utils_test::eval_many_ok(named, in);
        CHECK(got[0].type() == TypeId::String);
        CHECK(got[0].null_count() == 2);
        CHECK(got[1].type() == TypeId::Int64);
        CHECK(got[2].type() == TypeId::Int64);
    }

    TEST_CASE("a gather of no rows from a chunked column is empty and typed") {
        constexpr std::int64_t M = 40;
        const Bounds b{0, 13, M};
        Series s = strings(M, true);
        const Series cols[] = {ints(M, true), floats(M, true),
                               bools(M),      s.share(),
                               as_view(s),    s.dictionary_encode()};
        for (const Series& c : cols) {
            Series ch = chunk(c, b);
            REQUIRE(ch.handle()->is_chunked());
            Series got = ch.take(dstd::Vector<std::int64_t>{});
            CHECK(got.length() == 0);
            CHECK(got.type() == c.type());
        }
    }

    TEST_CASE("lazy filter and with_column over a collected chunked frame") {
        constexpr std::int64_t M = 200;
        DataFrame df = test_types::frame({"a", "b", "s"}, ints(M, true),
                                         floats(M, true), strings(M, true));
        DataFrame ch = run(df.lazy().collect(30));
        REQUIRE(ch.columns[0].encoding() == Encoding::Chunked);

        const Expr preds[] = {col(0) > std::int64_t{100},
                              col(0) > std::int64_t{100000}};
        for (const Expr& p : preds) {
            DataFrame got = run(ch.lazy().filter(p).collect());
            const dstd::Vector<const Series*> in = {
                &df.columns[0], &df.columns[1], &df.columns[2]};
            DataFrame want = df.filter(dftu_utils_test::eval_ok(p, in));
            REQUIRE(got.names == want.names);
            for (std::size_t c = 0; c < want.columns.size(); ++c) {
                CAPTURE(c);
                same(got.columns[c], want.columns[c]);
            }
        }

        DataFrame got =
            run(ch.lazy().with_column("c", col(0) + col(1)).collect());
        const dstd::Vector<const Series*> in = {&df.columns[0], &df.columns[1]};
        DataFrame want =
            df.with_column("c", dftu_utils_test::eval_ok(col(0) + col(1), in))
                .value();
        REQUIRE(got.names == want.names);
        for (std::size_t c = 0; c < want.columns.size(); ++c) {
            CAPTURE(c);
            same(got.columns[c], want.columns[c]);
        }
    }
}
