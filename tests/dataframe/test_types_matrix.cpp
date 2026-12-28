// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <stdexcept>

// One table of {TypeId, per-op expectation} covering every logical type without
// a native constructor the engine can build, so an op that neither computes nor
// refuses shows up as a failure instead of a plausible zero. TYPE_ROWS must
// have an entry for every TypeId is_audited() marks true, and is_audited() has
// no default case, so a newly added TypeId cannot slip through unclassified.
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/selection_over.h>
#include <dataframe/type_matrix_rows.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

enum Op {
    OpOrder,       // sort / argsort / is_sorted
    OpReduce,      // min / max / sum / mean / arg_min
    OpDistinct,    // nunique / unique / is_unique
    OpIsIn,        //
    OpGroupAbi,    // dftu_series_group_by
    OpGroupAgg,    // DataFrame::group_by (AggState)
    OpSelect,      // take / head / reverse
    OpCastI64,     // cast to Int64
    OpCastFrom,    // cast a Float64 column to this type
    OpHash,        // fnv1a / dictionary_encode
    OpValueCounts,
    OpArithmetic,  // add
    OpCompare,     // dftu_series_compare against a scalar
    OpCount,
};

// Every builder lays its rows out as {third, first, second, first} in the
// type's own order, so one set of expectations covers all of them: not sorted,
// three distinct values, ascending order {1, 3, 2, 0}, and row 1's value
// present twice.
struct TypeRow {
    TypeId id;
    Series (*build)();
    Series (*build_needle)();  // one row holding the value rows 1 and 3 share
    Support ops[OpCount];
    double expect_min;
    double expect_max;
    double expect_sum;
};

const TypeRow TYPE_ROWS[] = {
    // id, build, needle, {order, reduce, distinct, is_in, gby_abi, gby_agg,
    // select,
    //             cast_i64, cast_from, hash, value_counts, arithmetic,
    //             compare},
    // min, max, sum
    {TypeId::Float16,
     build_float16,
     needle_float16,
     {C, C, C, C, C, C, C, C, C, R, C, C, C},
     1.0,
     3.0,
     7.0},
    {TypeId::Decimal128,
     build_decimal128,
     needle_decimal128,
     {C, C, C, C, C, C, C, R, R, R, C, C, R},
     100.0,
     300.0,
     700.0},
    {TypeId::Decimal256,
     build_decimal256,
     needle_decimal256,
     {C, C, C, C, C, C, C, R, R, R, C, C, R},
     100.0,
     300.0,
     700.0},
    {TypeId::FixedSizeBinary,
     build_fixed_size_binary,
     needle_fixed_size_binary,
     {C, R, C, C, C, C, C, R, R, R, C, R, R},
     0.0,
     0.0,
     0.0},
    {TypeId::LargeString,
     build_large_string,
     needle_large_string,
     {C, R, C, C, C, C, C, C, R, C, C, R, R},
     0.0,
     0.0,
     0.0},
    {TypeId::LargeBinary,
     build_large_binary,
     needle_large_binary,
     {C, R, C, C, C, C, C, R, R, C, C, R, R},
     0.0,
     0.0,
     0.0},
    {TypeId::LargeList,
     build_large_list,
     needle_large_list,
     {R, R, R, R, R, R, C, R, R, R, R, R, R},
     0.0,
     0.0,
     0.0},
    {TypeId::FixedSizeList,
     build_fixed_size_list,
     needle_fixed_size_list,
     {R, R, R, R, R, R, C, R, R, R, R, R, R},
     0.0,
     0.0,
     0.0},
    {TypeId::Map,
     build_map,
     needle_map,
     {R, R, R, R, R, R, C, R, R, R, R, R, R},
     0.0,
     0.0,
     0.0},
};

/// True for the types this matrix owns: the ones with no public Series
/// constructor, so builders_types.h creates them,
/// which is exactly where a silently-wrong kernel result would go unnoticed.
/// The plain scalar and 32-bit-offset types are covered by test_series and
/// test_methods, and the temporal family by test_types_compute. No
/// default case, so adding a TypeId forces a decision here.

bool mask_bit(const Series& mask, std::int64_t i) {
    const std::uint8_t* bits = mask.data<std::uint8_t>();
    REQUIRE(bits != nullptr);
    return ((bits[i >> 3] >> (i & 7)) & 1) != 0;
}

Series count_ones(std::int64_t n) {
    static dstd::Vector<std::int64_t> ones;
    ones.assign(static_cast<std::size_t>(n), 1);
    return Series::flat_i64(ones.data(), n);
}

DataFrame keyed_frame(const Series& keys) {
    DataFrame df;
    df.names = dstd::make_shared_strings({"k", "v"});
    df.columns.push_back(keys.share());
    df.columns.push_back(count_ones(keys.length()).share());
    return df;
}

// Four rows of `type`. No default case, so a new TypeId needs a column here.
Series column_of(TypeId type) {
    const double values[] = {3, 1, 2, 1};
    const Series numbers = Series::flat_f64(values, 4);
    const std::int64_t ticks[] = {3, 1, 2, 1};
    const std::int32_t days[] = {3, 1, 2, 1};
    const std::int32_t offsets[] = {0, 1, 2, 3, 4};
    switch (type) {
        case TypeId::Bool:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
        case TypeId::Float32:
            return numbers.cast(type);
        case TypeId::Float64:
            return numbers.share();
        case TypeId::String:
            return make_string({"c", "a", "b", "a"});
        case TypeId::Binary:
            return make_binary({"c", "a", "b", "a"});
        case TypeId::List:
            return Series::list(offsets, numbers.share());
        case TypeId::Struct: {
            dstd::Vector<Series> fields;
            fields.push_back(numbers.share());
            return Series::structs({"a"}, std::move(fields));
        }
        case TypeId::Date32:
            return make_date32(days);
        case TypeId::Date64:
            return make_date64(ticks);
        case TypeId::Time32:
            return make_time32(days);
        case TypeId::Time64:
            return make_time64(ticks);
        case TypeId::Timestamp:
            return make_timestamp(ticks);
        case TypeId::Duration:
            return make_duration(ticks);
        case TypeId::Float16:
            return build_float16();
        case TypeId::Decimal128:
            return build_decimal128();
        case TypeId::Decimal256:
            return build_decimal256();
        case TypeId::FixedSizeBinary:
            return build_fixed_size_binary();
        case TypeId::LargeString:
            return build_large_string();
        case TypeId::LargeBinary:
            return build_large_binary();
        case TypeId::LargeList:
            return build_large_list();
        case TypeId::FixedSizeList:
            return build_fixed_size_list();
        case TypeId::Map:
            return build_map();
        case TypeId::Unknown:
            break;
    }
    return {};
}

}  // namespace

TEST_SUITE("dataframe_types_matrix") {
    TEST_CASE("every audited TypeId has a matrix row") {
        check_every_audited_type_has_row(TYPE_ROWS);
    }

    TEST_CASE("sort, argsort and is_sorted") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series order = s.argsort(false);
            Series sorted = s.sort(false);
            if (row.ops[OpOrder] == Support::Refuses) {
                CHECK_FALSE(order.valid());
                CHECK_FALSE(sorted.valid());
                CHECK_FALSE(s.is_sorted(false));
                continue;
            }
            REQUIRE(order.valid());
            REQUIRE(order.length() == 4);
            const std::int64_t* ix = order.data<std::int64_t>();
            REQUIRE(ix != nullptr);
            CHECK(ix[0] == 1);
            CHECK(ix[1] == 3);
            CHECK(ix[2] == 2);
            CHECK(ix[3] == 0);
            REQUIRE(sorted.valid());
            CHECK(sorted.type() == row.id);
            CHECK(sorted.is_sorted(false));
            CHECK_FALSE(s.is_sorted(false));
        }
    }

    TEST_CASE("min, max, sum and mean") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            if (row.ops[OpReduce] == Support::Refuses) {
                // A refused reduction throws; it never returns 0. A text
                // column is the one partial case: min and max give its
                // bytewise extremes, sum and mean are refused.
                if (row.id == TypeId::LargeString) {
                    CHECK(dftu_utils_test::ok(s.min()).str() <=
                          dftu_utils_test::ok(s.max()).str());
                } else {
                    dftu_utils_test::expect_error(
                        s.min(),
                        dftracer::utils::common::ErrorCode::InvalidArgument);
                    dftu_utils_test::expect_error(
                        s.max(),
                        dftracer::utils::common::ErrorCode::InvalidArgument);
                }
                dftu_utils_test::expect_error(
                    s.sum(),
                    dftracer::utils::common::ErrorCode::InvalidArgument);
                dftu_utils_test::expect_error(
                    s.mean(),
                    dftracer::utils::common::ErrorCode::InvalidArgument);
                CHECK(s.arg_min() == -1);
                CHECK(s.arg_max() == -1);
                continue;
            }
            CHECK(scalar_value<double>(dftu_utils_test::ok(s.min())) ==
                  doctest::Approx(row.expect_min));
            CHECK(scalar_value<double>(dftu_utils_test::ok(s.max())) ==
                  doctest::Approx(row.expect_max));
            CHECK(scalar_value<double>(dftu_utils_test::ok(s.sum())) ==
                  doctest::Approx(row.expect_sum));
            CHECK(dftu_utils_test::ok(s.mean()) ==
                  doctest::Approx(row.expect_sum / 4.0));
            CHECK(s.arg_min() == 1);
            CHECK(s.arg_max() == 0);
        }
    }

    TEST_CASE("count is the non-null row count for every type") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            CHECK(s.count() == s.length());
            Series kept = s.drop_nulls();
            REQUIRE(kept.valid());
            CHECK(kept.length() == s.length());
        }
    }

    TEST_CASE("nunique, unique and is_unique") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series uniq = s.unique();
            Series mask = s.is_unique();
            if (row.ops[OpDistinct] == Support::Refuses) {
                CHECK(s.nunique() == 0);
                CHECK_FALSE(uniq.valid());
                CHECK_FALSE(mask.valid());
                continue;
            }
            CHECK(s.nunique() == 3);
            REQUIRE(uniq.valid());
            CHECK(uniq.length() == 3);
            CHECK(uniq.type() == row.id);
            REQUIRE(mask.valid());
            REQUIRE(mask.length() == 4);
            CHECK(mask_bit(mask, 0) == true);   // third value, once
            CHECK(mask_bit(mask, 1) == false);  // first value, twice
            CHECK(mask_bit(mask, 2) == true);   // second value, once
            CHECK(mask_bit(mask, 3) == false);
        }
    }

    TEST_CASE("is_in matches the exact repeated value") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            if (row.ops[OpIsIn] == Support::Refuses) {
                CHECK_FALSE(s.is_in(s.share()).valid());
                continue;
            }
            Series needle = row.build_needle();
            REQUIRE(needle.valid());
            Series mask = s.is_in(needle);
            REQUIRE(mask.valid());
            REQUIRE(mask.length() == 4);
            CHECK(mask_bit(mask, 0) == false);
            CHECK(mask_bit(mask, 1) == true);
            CHECK(mask_bit(mask, 2) == false);
            CHECK(mask_bit(mask, 3) == true);
        }
    }

    TEST_CASE("group_by through the ABI primitive") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series values = count_ones(s.length());
            dftu_series* out_keys = nullptr;
            dftu_series* out_values[5] = {};
            const std::int32_t n = dftu_series_group_by(
                s.handle(), values.handle(), DFTU_REDUCE_COUNT, &out_keys,
                out_values, 5);
            if (row.ops[OpGroupAbi] == Support::Refuses) {
                CHECK(n == 0);
                CHECK(out_keys == nullptr);
                continue;
            }
            REQUIRE(n == 1);
            REQUIRE(out_keys != nullptr);
            CHECK(dftu_series_length(out_keys) == 3);
            Series counts{out_values[0]};
            REQUIRE(counts.valid());
            REQUIRE(counts.length() == 3);
            const std::int64_t* c = counts.data<std::int64_t>();
            REQUIRE(c != nullptr);
            CHECK(c[0] == 1);  // third value, first seen
            CHECK(c[1] == 2);  // first value, seen twice
            CHECK(c[2] == 1);  // second value
            dftu_series_free(out_keys);
        }
    }

    TEST_CASE("group_by through DataFrame (AggState) refuses these key types") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            DataFrame df = keyed_frame(s);
            if (row.ops[OpGroupAgg] == Support::Refuses) {
                dftu_utils_test::expect_error(
                    df.group_by("k", dftu_utils_test::span_of<
                                         dftracer::utils::dataframe::GroupAgg>(
                                         {GroupAgg{Agg::Count, "v", "n"}})),
                    dftracer::utils::common::ErrorCode::InvalidArgument);
                continue;
            }
            DataFrame g = dftu_utils_test::ok(df.group_by(
                "k",
                dftu_utils_test::span_of<dftracer::utils::dataframe::GroupAgg>(
                    {GroupAgg{Agg::Count, "v", "n"}})));
            CHECK(g.num_rows() == 3);
            CHECK(g.column("k").type() == row.id);
        }
    }

    TEST_CASE("take, head and reverse keep the logical type") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            dstd::Vector<std::int64_t> ix{2, 0};
            Series taken = s.take(ix);
            Series first = s.head(1);
            Series flipped = s.reverse();
            if (row.ops[OpSelect] == Support::Refuses) {
                CHECK_FALSE(taken.valid());
                CHECK_FALSE(first.valid());
                CHECK_FALSE(flipped.valid());
                continue;
            }
            REQUIRE(taken.valid());
            CHECK(taken.length() == 2);
            CHECK(taken.type() == row.id);
            REQUIRE(first.valid());
            CHECK(first.length() == 1);
            REQUIRE(flipped.valid());
            CHECK(flipped.length() == 4);
        }
    }

    TEST_CASE("cast to Int64") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series casted = s.cast(TypeId::Int64);
            if (row.ops[OpCastI64] == Support::Refuses) {
                CHECK_FALSE(casted.valid());
                continue;
            }
            REQUIRE(casted.valid());
            CHECK(casted.type() == TypeId::Int64);
            if (row.id == TypeId::LargeString) {
                // A String parses row by row; these letters are not numbers.
                CHECK(casted.null_count() == 4);
                continue;
            }
            const std::int64_t* d = casted.data<std::int64_t>();
            REQUIRE(d != nullptr);
            CHECK(d[0] == 3);
            CHECK(d[1] == 1);
        }
        Series digits =
            make_large_utf8({"3", "1", "2", "1"}).cast(TypeId::Int64);
        REQUIRE(digits.valid());
        CHECK(digits.data<std::int64_t>()[0] == 3);
        CHECK(digits.null_count() == 0);
    }

    TEST_CASE("casting INTO these types") {
        dstd::Vector<double> vals = {1.5, 2.5};
        Series a = Series::flat_f64(vals.data(), 2);
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series casted = a.cast(row.id);
            if (row.ops[OpCastFrom] == Support::Refuses) {
                CHECK_FALSE(casted.valid());
                continue;
            }
            REQUIRE(casted.valid());
            CHECK(casted.type() == row.id);
            CHECK(casted.length() == 2);
        }
    }

    TEST_CASE("fnv1a and dictionary_encode") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series hashed = s.fnv1a();
            Series dict = s.dictionary_encode();
            if (row.ops[OpHash] == Support::Refuses) {
                CHECK_FALSE(hashed.valid());
                CHECK_FALSE(dict.valid());
                continue;
            }
            REQUIRE(hashed.valid());
            CHECK(hashed.type() == TypeId::Uint64);
            const std::uint64_t* h = hashed.data<std::uint64_t>();
            REQUIRE(h != nullptr);
            CHECK(h[1] == h[3]);  // equal values hash equal
            CHECK(h[0] != h[1]);
            REQUIRE(dict.valid());
            CHECK(dict.length() == 4);
        }
    }

    TEST_CASE("value_counts") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            dftu_series* h = s.handle();
            if (row.ops[OpValueCounts] == Support::Refuses) {
                CHECK(dftu_series_value_counts(h) == nullptr);
                continue;
            }
            dftu_dataframe* vc = dftu_series_value_counts(h);
            REQUIRE(vc != nullptr);
            CHECK(dftu_dataframe_num_rows(vc) == 3);
            dftu_dataframe_free(vc);
        }
    }

    TEST_CASE("arithmetic promotes or refuses, never computes on raw bits") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            Series other = row.build();
            REQUIRE(s.valid());
            Series sum = s.add(other);
            if (row.ops[OpArithmetic] == Support::Refuses) {
                CHECK_FALSE(sum.valid());
                continue;
            }
            REQUIRE(sum.valid());
            if (row.id == TypeId::Decimal128 || row.id == TypeId::Decimal256 ||
                row.id == TypeId::Float16) {
                CHECK(sum.type() == row.id);
            } else {
                CHECK((sum.type() == TypeId::Float32 ||
                       sum.type() == TypeId::Float64));
            }
            CHECK(sum.length() == 4);
        }
    }

    TEST_CASE("comparison against a scalar") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            dftu_series* mask =
                dftu_series_compare(s.handle(), DFTU_CMP_GT, i64(0));
            if (row.ops[OpCompare] == Support::Refuses) {
                CHECK(mask == nullptr);
                continue;
            }
            REQUIRE(mask != nullptr);
            Series m{mask};
            CHECK(m.length() == 4);
        }
    }

    TEST_CASE("describe reports the fixed row set for every type") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            DataFrame df;
            df.names = dstd::make_shared_strings({"k"});
            df.columns.push_back(s.share());
            DataFrame d = df.describe();
            CHECK(d.num_rows() == 6);
        }
    }

    TEST_CASE("fill_null") {
        for (const TypeRow& row : TYPE_ROWS) {
            INFO(dstd::String(type_name(row.id)));
            Series s = row.build();
            REQUIRE(s.valid());
            Series filled = s.fillna(i64(0));
            if (row.id == TypeId::Float16) {
                REQUIRE(filled.valid());
                CHECK(filled.type() == TypeId::Float16);
                dftu_scalar none{};
                none.kind = DFTU_SCALAR_TAG_NULL;
                CHECK(s.fillna(Scalar{none}).valid());
                continue;
            }
            // No kernel has a lane type for any of these, so fill_null
            // refuses rather than returning the column untouched.
            CHECK_FALSE(filled.valid());
        }
    }

    TEST_CASE("partition_id reads every type in every layout as flat") {
        const auto ids_of = [](Series key) {
            const DataFrame b = frame({"k"}, std::move(key));
            const Series ids = dftu_utils_test::ok(partition_id(
                b, dftu_utils_test::span_of<dstd::String>({"k"}), 1 << 20));
            const std::int32_t* id = ids.data<std::int32_t>();
            return dstd::Vector<std::int32_t>(id, id + ids.length());
        };
        const std::int32_t null_id = ids_of(Series::nulls(TypeId::Int64, 1))[0];
        // Row 2 is null in every layout.
        const std::uint8_t valid = 0b1011;
        const auto set_null = [&](Series& s) {
            dftu_series& h = *s.handle();
            h.validity = new_buffer(1);
            *writable(h.validity) = valid;
            h.null_count = 1;
        };
        const dstd::Vector<std::int32_t> codes{0, 1, 2, 3};
        const std::int64_t first[] = {0};
        const std::int64_t low[] = {0, 1};
        const std::int64_t high[] = {2, 3};
        for (int code = 1; code <= static_cast<int>(TypeId::Map); ++code) {
            const TypeId type = static_cast<TypeId>(code);
            CAPTURE(type_name(type));
            const Series flat = column_of(type);
            REQUIRE(flat.valid());
            REQUIRE(flat.type() == type);
            auto want = ids_of(flat.share());
            want[2] = null_id;

            Series nulled{new dftu_series(*flat.handle())};
            set_null(nulled);
            CHECK(ids_of(nulled.share()) == want);

            Series coded = dictionary_from_codes(codes, flat.share(), &valid);
            adopt_type_from(*coded.handle(), *flat.handle());
            REQUIRE(coded.encoding() == Encoding::Dictionary);
            CHECK(ids_of(coded.share()) == want);
            CHECK(ids_of(selection_over(flat, {0, 1, -1, 3})) == want);
            CHECK(ids_of(selection_over(nulled, {0, 1, 2, 3})) == want);

            dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
            chunks.push_back(adopt_series(nulled.take(low).release()));
            chunks.push_back(adopt_series(nulled.take(high).release()));
            CHECK(ids_of(Series{make_chunked(std::move(chunks))}) == want);

            Series constant{new dftu_series(*flat.take(first).handle())};
            constant.handle()->encoding = Encoding::Constant;
            constant.handle()->length = 4;
            set_null(constant);
            CHECK(
                ids_of(std::move(constant)) ==
                dstd::Vector<std::int32_t>{want[0], want[0], null_id, want[0]});
        }
    }

    TEST_CASE("is_temporal_type holds for the six temporal types only") {
        const TypeId temporal[] = {TypeId::Date32,    TypeId::Date64,
                                   TypeId::Time32,    TypeId::Time64,
                                   TypeId::Timestamp, TypeId::Duration};
        for (int i = 0; i <= static_cast<int>(TypeId::Map); ++i) {
            const TypeId t = static_cast<TypeId>(i);
            bool want = false;
            for (TypeId x : temporal) want = want || x == t;
            CAPTURE(i);
            CHECK(is_temporal_type(t) == want);
        }
    }
}
