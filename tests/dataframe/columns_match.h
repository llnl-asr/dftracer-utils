// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_COLUMNS_MATCH_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_COLUMNS_MATCH_H

// Row by row comparison of named columns of two frames that must agree.

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <initializer_list>

namespace dftracer::utils::dataframe::test_types {

enum class Cmp { Int, Real, Near, Text };

struct ColumnMatch {
    dstd::StringView name;
    Cmp cmp;
    double epsilon = 0.0;
};

inline void check_cell(const ColumnMatch& m, const Series& g,
                       std::int64_t got_row, const Series& w,
                       std::int64_t want_row) {
    switch (m.cmp) {
        case Cmp::Int:
            CHECK(g.data<std::int64_t>()[got_row] ==
                  w.data<std::int64_t>()[want_row]);
            break;
        case Cmp::Real:
            CHECK(g.data<double>()[got_row] == w.data<double>()[want_row]);
            break;
        case Cmp::Near: {
            doctest::Approx near(w.data<double>()[want_row]);
            if (m.epsilon > 0.0) near.epsilon(m.epsilon);
            CHECK(g.data<double>()[got_row] == near);
            break;
        }
        case Cmp::Text:
            CHECK(dstd::String(g.string_at(got_row)) ==
                  dstd::String(w.string_at(want_row)));
            break;
    }
}

/// The index of the column `name` of `df`; ends the process when there is none.
inline std::size_t required_column(const DataFrame& df,
                                   dstd::CStringView name) {
    for (std::size_t i = 0; i < df.names.size(); ++i)
        if (df.names[i] == name) return i;
    dstd::fatal("no column", name.c_str());
}

/// Checks that `g` has the nulls of `w` and the same value in every row: Int64,
/// Uint64 and Float64 cells as numbers, a cell of any other type as a string.
inline void check_same_cells(const Series& g, const Series& w) {
    for (std::int64_t i = 0; i < w.length(); ++i) {
        REQUIRE(g.is_null(i) == w.is_null(i));
        if (w.is_null(i)) continue;
        if (w.type() == TypeId::Int64)
            CHECK(g.values<std::int64_t>()[i] == w.values<std::int64_t>()[i]);
        else if (w.type() == TypeId::Uint64)
            CHECK(g.values<std::uint64_t>()[i] == w.values<std::uint64_t>()[i]);
        else if (w.type() == TypeId::Float64)
            CHECK(g.values<double>()[i] == w.values<double>()[i]);
        else
            CHECK(g.string_at(i) == w.string_at(i));
    }
}

/// Requires that `got` and `want` have the same row count, then checks that
/// each named column of `got` equals the one of `want` in every row: `Int` and
/// `Real` compare for equality, `Near` within `epsilon` (the doctest default
/// when zero) and `Text` as strings.
inline void check_columns_match(const DataFrame& got, const DataFrame& want,
                                std::initializer_list<ColumnMatch> columns) {
    REQUIRE(got.num_rows() == want.num_rows());
    for (const ColumnMatch& m : columns) {
        const Series g = got.column(m.name);
        const Series w = want.column(m.name);
        CAPTURE(m.name);
        for (std::int64_t r = 0; r < got.num_rows(); ++r) {
            CAPTURE(r);
            check_cell(m, g, r, w, r);
        }
    }
}

/// Requires the same row count, then for each row of `got` finds the rows of
/// `want` whose Int64 column `want_key` equals that row's `got_key` and checks
/// the named columns against them, as `check_columns_match` does. A row with
/// no such row in `want` fails.
inline void check_keyed_columns_match(
    const DataFrame& got, const DataFrame& want, dstd::StringView got_key,
    dstd::StringView want_key, std::initializer_list<ColumnMatch> columns) {
    REQUIRE(got.num_rows() == want.num_rows());
    const std::int64_t* gk = got.column(got_key).data<std::int64_t>();
    const std::int64_t* wk = want.column(want_key).data<std::int64_t>();
    for (std::int64_t i = 0; i < got.num_rows(); ++i) {
        CAPTURE(i);
        bool matched = false;
        for (std::int64_t j = 0; j < want.num_rows(); ++j) {
            if (wk[j] != gk[i]) continue;
            matched = true;
            for (const ColumnMatch& m : columns) {
                CAPTURE(m.name);
                check_cell(m, got.column(m.name), i, want.column(m.name), j);
            }
        }
        CHECK(matched);
    }
}

/// Every column of `got` equals the one of `want` as Int64 cells.
inline void check_int_columns_match(const DataFrame& got,
                                    const DataFrame& want) {
    for (const dstd::SharedString& name : got.names)
        check_columns_match(got, want, {{name, Cmp::Int}});
}

/// Requires the same names and row count in `a` and `b`, then calls
/// `fn(column, x, y)` for each column index, where `x` and `y` hold that
/// column of `a` and of `b`, materialized, as one Series each.
template <class Fn>
void for_each_column_pair(const DataFrame& a, const DataFrame& b, Fn fn) {
    REQUIRE(a.names == b.names);
    REQUIRE(a.num_rows() == b.num_rows());
    for (std::size_t c = 0; c < a.columns.size(); ++c) {
        dstd::Vector<Series> x, y;
        x.push_back(a.columns[c].materialize());
        y.push_back(b.columns[c].materialize());
        fn(c, x, y);
    }
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_COLUMNS_MATCH_H
