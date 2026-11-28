// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_NATIVE_SAMPLE_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_NATIVE_SAMPLE_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <span_list.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

inline Series strings(dstd::Vector<dstd::String> v) {
    return Series::strings(v);
}

// Four Decimal128(20, 3) cells 7, 8, 9 and 1, valid where `validity` says.
inline Series sample_decimal128(const std::uint8_t* validity = nullptr) {
    const std::uint8_t dec[64] = {
        7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    Series d = Series::flat(TypeId::Decimal128, dec, 4, validity);
    d.handle()->set_decimal(20, 3);
    return d;
}

// A frame with a column of each shape the native format writes.
inline DataFrame native_sample() {
    DataFrame f;
    const std::int64_t ints[] = {1, 2, 3, 4};
    const std::uint8_t valid[] = {0b1011};
    const double doubles[] = {1.5, -2.25, 0, 1e300};
    const std::uint8_t bools[] = {0b0101};
    f.names = dstd::make_shared_strings(
        {"i", "d", "s", "b", "j", "ts", "dec", "tags", "st", "nest"});
    f.columns.push_back(Series::flat_i64(ints, 4, valid));
    f.columns.push_back(Series::flat_f64(doubles, 4));
    f.columns.push_back(strings({"", "alpha", "b\"eta", "\xc3\xa9"}));
    f.columns.push_back(Series::flat(TypeId::Bool, bools, 4));
    f.columns.push_back(strings({"1", "\"x\"", "true", "[1,2]"}).as_json());

    Series ts = Series::flat_i64(ints, 4);
    ts.handle()->type = TypeId::Timestamp;
    ts.handle()->set_time_unit(TimeUnit::Milli);
    ts.handle()->set_timezone("Europe/Paris");
    f.columns.push_back(std::move(ts));

    f.columns.push_back(sample_decimal128());

    // List<String>: ["a","b"], [], ["c"], ["d","e","f"]
    f.columns.push_back(
        Series::list(dftu_utils_test::span_of<std::int32_t>({0, 2, 2, 3, 6}),
                     strings({"a", "b", "c", "d", "e", "f"})));

    dstd::Vector<Series> fields;
    fields.push_back(Series::flat_i64(ints, 4));
    fields.push_back(strings({"w", "x", "y", "z"}));
    f.columns.push_back(Series::structs({"n", "name"}, std::move(fields)));

    // List<Struct{n}> with a list offset that does not start at zero.
    dstd::Vector<Series> inner;
    inner.push_back(Series::flat_i64(ints, 4));
    f.columns.push_back(
        Series::list(dftu_utils_test::span_of<std::int32_t>({0, 1, 3, 3, 4}),
                     Series::structs({"n"}, std::move(inner))));
    return f;
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_NATIVE_SAMPLE_H
