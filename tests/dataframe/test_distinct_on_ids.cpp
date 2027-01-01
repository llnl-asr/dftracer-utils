// SPDX-License-Identifier: MIT
// unique, nunique, value_counts, is_in and frame unique give the results of
// the same column copied flat, for every column layout.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/selection_over.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

using Idx = dstd::Vector<std::int64_t>;
constexpr std::int64_t N = 60;
constexpr std::int64_t CUTS[] = {0, 7, 8, 31, N};

bool nullish(std::int64_t i) { return i % 11 == 4 || i % 17 == 9; }

dstd::Vector<std::uint8_t> validity_bits() {
    dstd::Vector<std::uint8_t> v(static_cast<std::size_t>((N + 7) / 8), 0);
    for (std::int64_t i = 0; i < N; ++i)
        if (!nullish(i))
            v[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    return v;
}

Series flat_strings() {
    static const dstd::Vector<dstd::String> POOL = {
        "read",
        "",
        "a name of exactly 16",
        "write",
        "0123456789abcdef",
        "a considerably longer name than the others"};
    dstd::Vector<dstd::String> keep;
    for (std::int64_t i = 0; i < N; ++i)
        keep.push_back(POOL[static_cast<std::size_t>((i * 5 + i / 7) % 6)]);
    dstd::Vector<dstd::StringView> v(keep.begin(), keep.end());
    const auto valid = validity_bits();
    return Series::strings(v, valid.data());
}

Series flat_i64() {
    dstd::Vector<std::int64_t> v;
    for (std::int64_t i = 0; i < N; ++i) v.push_back((i * 7) % 9 - 4);
    const auto valid = validity_bits();
    return Series::flat_i64(v.data(), N, valid.data());
}

Series flat_f64() {
    const double POOL[] = {0.0, -0.0,  std::numeric_limits<double>::quiet_NaN(),
                           1.5, -2.25, std::numeric_limits<double>::infinity()};
    dstd::Vector<double> v;
    for (std::int64_t i = 0; i < N; ++i)
        v.push_back(POOL[static_cast<std::size_t>((i * 5 + i / 7) % 6)]);
    const auto valid = validity_bits();
    return Series::flat_f64(v.data(), N, valid.data());
}

Series flat_bool() {
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>((N + 7) / 8), 0);
    for (std::int64_t i = 0; i < N; ++i)
        if ((i * 3 + i / 5) % 4 < 2)
            bits[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    const auto valid = validity_bits();
    return Series::flat(TypeId::Bool, bits.data(), N, valid.data());
}

Series view_of(const Series& flat) {
    ViewBuilder b;
    dftu_utils_test::ok(b.try_append_column(*flat.handle()));
    return b.finish(TypeId::String, false);
}

Series range_of(const Series& flat, std::int64_t b, std::int64_t e) {
    Idx idx;
    for (std::int64_t i = b; i < e; ++i) idx.push_back(i);
    return flat.take(idx);
}

Series chunked_of(const Series& flat, bool is_string) {
    dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
    for (int k = 0; k < 4; ++k) {
        Series piece = range_of(flat, CUTS[k], CUTS[k + 1]);
        switch (k % 4) {
            case 1:
                if (is_string) piece = view_of(piece);
                break;
            case 2:
                if (is_string) piece = piece.dictionary_encode();
                break;
            case 3: {
                Idx idx;
                for (std::int64_t i = CUTS[k]; i < CUTS[k + 1]; ++i)
                    idx.push_back(i);
                piece = selection_over(flat, idx);
                break;
            }
            default:
                break;
        }
        chunks.push_back(dstd::make_shared<dftu_series>(*piece.handle()));
    }
    return Series{make_chunked(std::move(chunks))};
}

dstd::Vector<dstd::Pair<dstd::String, Series>> layouts(const Series& flat) {
    const bool s = flat.type() == TypeId::String;
    dstd::Vector<dstd::Pair<dstd::String, Series>> out;
    out.emplace_back("flat", flat.share());
    if (s) {
        out.emplace_back("view", view_of(flat));
        out.emplace_back("dictionary", flat.dictionary_encode());
    }
    Idx rev;
    for (std::int64_t i = 0; i < N; ++i) rev.push_back(N - 1 - i);
    Series sel = selection_over(flat, rev);
    out.emplace_back("selection", std::move(sel));
    out.emplace_back("chunked", chunked_of(flat, s));
    return out;
}

dstd::Vector<dstd::String> cells(const Series& in) {
    Series s = in.materialize();
    dstd::Vector<dstd::String> out;
    for (std::int64_t i = 0; i < s.length(); ++i) {
        if (s.is_null(i)) {
            out.push_back("<null>");
            continue;
        }
        switch (s.type()) {
            case TypeId::String:
                out.push_back(dstd::String(s.string_at(i)));
                break;
            case TypeId::Int64:
                out.push_back(dstd::to_string(s.data<std::int64_t>()[i]));
                break;
            case TypeId::Float64: {
                std::uint64_t bits;
                std::memcpy(&bits, s.data<double>() + i, 8);
                out.push_back(dstd::to_string(bits));
                break;
            }
            default:
                out.push_back(dstd::to_string(
                    (s.data<std::uint8_t>()[i >> 3] >> (i & 7)) & 1));
        }
    }
    return out;
}

dstd::Vector<dstd::String> frame_cells(const DataFrame& df) {
    dstd::Vector<dstd::String> out;
    for (const Series& c : df.columns)
        for (const dstd::String& x : cells(c)) out.push_back(x);
    return out;
}

Series needles(const Series& flat) { return range_of(flat, 3, 12); }

Series flat_copy(const Series& c) { return c.materialize(); }

}  // namespace

TEST_SUITE("distinct on ids") {
    TEST_CASE("series distinct ops match the flat copy in every layout") {
        const dstd::Pair<const char*, Series> bases[] = {
            {"string", flat_strings()},
            {"int64", flat_i64()},
            {"float64", flat_f64()},
            {"bool", flat_bool()}};
        for (const auto& [name, base] : bases) {
            for (const auto& [layout, col] : layouts(base)) {
                CAPTURE(name);
                CAPTURE(layout);
                const Series ref = flat_copy(col);
                CHECK((col.encoding() == Encoding::Flat) == (layout == "flat"));
                CHECK(cells(col.unique()) == cells(ref.unique()));
                CHECK(col.unique().length() == ref.unique().length());
                CHECK(col.nunique() == ref.nunique());
                CHECK(col.nunique() ==
                      col.unique().length() - (col.null_count() > 0 ? 1 : 0));
                const DataFrame vc = dftu_utils_test::ok(col.value_counts());
                const DataFrame rc = dftu_utils_test::ok(ref.value_counts());
                CHECK(frame_cells(vc) == frame_cells(rc));
                CHECK(vc.num_rows() == rc.num_rows());
                const Series nd = needles(base);
                CHECK(cells(col.is_in(nd)) == cells(ref.is_in(nd)));
                CHECK(cells(col.is_in(selection_over(nd, {2, 1, 0}))) ==
                      cells(ref.is_in(selection_over(nd, {2, 1, 0}))));
            }
        }
    }

    TEST_CASE(
        "string value counts count the nulls out and keep first-seen ties") {
        const Series s = flat_strings();
        const DataFrame vc =
            dftu_utils_test::ok(s.dictionary_encode().value_counts());
        std::int64_t total = 0;
        const Series cnt = vc.columns[1].materialize();
        for (std::int64_t i = 0; i < cnt.length(); ++i) {
            total += cnt.data<std::int64_t>()[i];
            if (i > 0)
                CHECK(cnt.data<std::int64_t>()[i - 1] >=
                      cnt.data<std::int64_t>()[i]);
        }
        CHECK(total == N - s.null_count());
    }

    TEST_CASE(
        "frame unique matches flat columns for all columns and a subset") {
        const Series bases[] = {flat_strings(), flat_i64(), flat_f64(),
                                flat_bool()};
        const char* NAMES[] = {"s", "i", "f", "b"};
        for (std::size_t variant = 0; variant < 5; ++variant) {
            DataFrame df, ref;
            for (std::size_t c = 0; c < 4; ++c) {
                auto ls = layouts(bases[c]);
                Series pick = std::move(ls[(variant + c) % ls.size()].second);
                ref.names.push_back(dstd::SharedString{NAMES[c]});
                ref.columns.push_back(flat_copy(pick));
                df.names.push_back(dstd::SharedString{NAMES[c]});
                df.columns.push_back(std::move(pick));
            }
            for (const dstd::Vector<dstd::String>& subset :
                 {dstd::Vector<dstd::String>{}, dstd::Vector<dstd::String>{"s"},
                  dstd::Vector<dstd::String>{"i", "b"},
                  dstd::Vector<dstd::String>{"f", "s"}}) {
                CAPTURE(variant);
                CAPTURE(subset.size());
                const DataFrame got = dftu_utils_test::ok(df.unique(subset));
                const DataFrame want = dftu_utils_test::ok(ref.unique(subset));
                CHECK(got.num_rows() == want.num_rows());
                CHECK(frame_cells(got) == frame_cells(want));
            }
        }
    }

    TEST_CASE("an empty column gives empty results") {
        const Series e = flat_i64().take(Idx{});
        CHECK(e.unique().length() == 0);
        CHECK(e.nunique() == 0);
        CHECK(dftu_utils_test::ok(e.value_counts()).num_rows() == 0);
        DataFrame df;
        df.names = dstd::make_shared_strings({"a"});
        df.columns.push_back(e.share());
        CHECK(dftu_utils_test::ok(df.unique()).num_rows() == 0);
    }

    TEST_CASE("float unique keeps one NaN row and the sorted order") {
        dstd::Vector<double> v{std::nan(""), std::nan(""), 1.0, 0.0,
                               -0.0,         7.0,          5.0};
        dstd::Vector<std::uint8_t> valid{0b0111111};
        Series s = Series::flat(TypeId::Float64, v.data(), 7, valid.data());
        Series u = s.unique();
        REQUIRE(u.length() == 5);
        CHECK(s.nunique() == 4);
        CHECK(u.is_null(0));
        CHECK(u.null_count() == 1);
        const double* d = u.values<double>().data();
        // The sorted order puts the null first and NaN last.
        CHECK(d[1] == 0.0);
        CHECK(!std::signbit(d[1]));
        CHECK(d[2] == 1.0);
        CHECK(d[3] == 7.0);
        CHECK(std::isnan(d[4]));
    }
}

TEST_CASE("group distinct counts keep a narrow key's type") {
    // The other group folds give an Int32 or Uint32 key back as it came, so
    // a join of their results with these counts needs the same type.
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(N));
    dstd::Vector<std::int64_t> v(static_cast<std::size_t>(N));
    for (std::int64_t i = 0; i < N; ++i) {
        k[static_cast<std::size_t>(i)] = i % 5;
        v[static_cast<std::size_t>(i)] = i % 7;
    }
    const Series value = Series::flat_i64(v.data(), N);
    for (const TypeId t : {TypeId::Int32, TypeId::Uint32, TypeId::Int64}) {
        CAPTURE(static_cast<int>(t));
        const Series key = Series::flat_i64(k.data(), N).cast(t);
        REQUIRE(key.type() == t);
        dstd::Vector<Series> keys;
        keys.push_back(key.share());
        const auto got =
            dftu_utils_test::ok(group_distinct_counts(keys, value));
        REQUIRE(got.has_value());
        REQUIRE(got->keys.size() == 1);
        CHECK(got->keys[0].type() == t);
        CHECK(got->keys[0].length() == 5);
        CHECK(got->count.length() == 5);
    }
}
