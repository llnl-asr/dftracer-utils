// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_TYPE_MATRIX_ROWS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_TYPE_MATRIX_ROWS_H

// The logical types with no public Series constructor, as the table-driven
// type tests list them: what an op does with a column of the type, a builder
// for each type, and the switch that names every audited TypeId.

#include <dataframe/builders_types.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <span_list.h>

#include <cstdint>

namespace dftracer::utils::dataframe::test_types {

/// What an op does with a column of this type. Computes: a real answer, which
/// the case below asserts by value. Refuses: a named refusal, surfaced as an
/// invalid Series or a sentinel scalar.
enum class Support {
    Computes,
    Refuses,
};

constexpr Support C = Support::Computes;
constexpr Support R = Support::Refuses;

// Every builder lays its rows out as {third, first, second, first} in the
// type's own order, so one set of expectations covers all of them: not sorted,
// three distinct values, ascending order {1, 3, 2, 0}, and row 1's value
// present twice.
inline Series build_float16() {
    return make_float16(
        dftu_utils_test::span_of<float>({3.0f, 1.0f, 2.0f, 1.0f}));
}
inline Series build_decimal128() {
    return make_decimal128(
        dftu_utils_test::span_of<std::int64_t>({300, 100, 200, 100}));
}
inline Series build_decimal256() {
    return make_decimal256(
        dftu_utils_test::span_of<std::int64_t>({300, 100, 200, 100}));
}
inline Series build_fixed_size_binary() {
    return make_fixed_size_binary(dftu_utils_test::span_of<dstd::String>(
                                      {"cccc", "aaaa", "bbbb", "aaaa"}),
                                  4);
}
inline Series build_large_string() {
    return make_large_utf8({"c", "a", "b", "a"});
}
inline Series build_large_binary() {
    return make_large_binary({"c", "a", "b", "a"});
}
inline Series build_large_list() {
    return make_large_list_i64(
        dftu_utils_test::span_of<dstd::Vector<std::int64_t>>(
            {{3}, {1}, {2}, {1}}));
}
inline Series build_fixed_size_list() {
    return make_fixed_size_list_i64(
        dftu_utils_test::span_of<dstd::Vector<std::int64_t>>(
            {{3, 3}, {1, 1}, {2, 2}, {1, 1}}));
}
inline Series build_map() {
    return make_map_string_i64(
        dftu_utils_test::span_of<
            dstd::Vector<dstd::Pair<dstd::String, std::int64_t>>>(
            {{{"c", 3}}, {{"a", 1}}, {{"b", 2}}, {{"a", 1}}}));
}

// One row holding the value rows 1 and 3 share.
inline Series needle_float16() {
    return make_float16(dftu_utils_test::span_of<float>({1.0f}));
}
inline Series needle_decimal128() {
    return make_decimal128(dftu_utils_test::span_of<std::int64_t>({100}));
}
inline Series needle_decimal256() {
    return make_decimal256(dftu_utils_test::span_of<std::int64_t>({100}));
}
inline Series needle_fixed_size_binary() {
    return make_fixed_size_binary(
        dftu_utils_test::span_of<dstd::String>({"aaaa"}), 4);
}
inline Series needle_large_string() { return make_large_utf8({"a"}); }
inline Series needle_large_binary() { return make_large_binary({"a"}); }
inline Series needle_large_list() {
    return make_large_list_i64(
        dftu_utils_test::span_of<dstd::Vector<std::int64_t>>({{1}}));
}
inline Series needle_fixed_size_list() {
    return make_fixed_size_list_i64(
        dftu_utils_test::span_of<dstd::Vector<std::int64_t>>({{1, 1}}));
}
inline Series needle_map() {
    return make_map_string_i64(
        dftu_utils_test::span_of<
            dstd::Vector<dstd::Pair<dstd::String, std::int64_t>>>(
            {{{"a", 1}}}));
}

/// The types with no public Series constructor. No default case, so a new
/// TypeId forces a decision here.
constexpr bool is_audited(TypeId t) {
    switch (t) {
        case TypeId::Float16:
        case TypeId::Decimal128:
        case TypeId::Decimal256:
        case TypeId::FixedSizeBinary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
        case TypeId::LargeList:
        case TypeId::FixedSizeList:
        case TypeId::Map:
            return true;
        case TypeId::Unknown:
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
        case TypeId::Float64:
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::List:
        case TypeId::Struct:
        case TypeId::Date32:
        case TypeId::Date64:
        case TypeId::Time32:
        case TypeId::Time64:
        case TypeId::Timestamp:
        case TypeId::Duration:
            return false;
    }
    return false;
}

/// Every audited TypeId has a row in `rows`.
template <class Rows>
void check_every_audited_type_has_row(const Rows& rows) {
    for (std::int32_t code = 0; code <= static_cast<std::int32_t>(TypeId::Map);
         ++code) {
        const TypeId t = static_cast<TypeId>(code);
        if (!is_audited(t)) continue;
        bool found = false;
        for (const auto& row : rows)
            if (row.id == t) found = true;
        INFO("no TYPE_ROWS entry for ", type_name(t));
        CHECK(found);
    }
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_TYPE_MATRIX_ROWS_H
