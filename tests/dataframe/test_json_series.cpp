// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::frame;
using test_types::i64s;
using test_types::make_string;
using test_types::null_column_like;

namespace {

Series seconds(dstd::Vector<std::int64_t> v) {
    return test_types::make_temporal<std::int64_t>(TypeId::Timestamp, v,
                                                   TimeUnit::Second);
}

void check_refused(const dstd::Result<Series>& got, dstd::StringView part) {
    REQUIRE_FALSE(got);
    const dstd::String message = got.error().c_str();
    CAPTURE(message);
    CHECK(message.find(part) != dstd::String::npos);
}

}  // namespace

TEST_CASE("values with no JSON form are refused, not made null") {
    const std::int64_t cents[] = {150, 275};
    check_refused(to_json_series(seconds({1, 2})), "'timestamp'");
    check_refused(to_json_series(test_types::make_decimal(TypeId::Decimal128,
                                                          {cents, 2}, 10, 2)),
                  "'decimal128'");
    check_refused(to_json_series(test_types::make_binary({"a", "b"})),
                  "'binary'");
    check_refused(
        to_json_series(test_types::make_temporal<std::int64_t>(
            TypeId::Duration, dstd::Vector<std::int64_t>{5}, TimeUnit::Milli)),
        "'duration'");
}

TEST_CASE("a column with no values is nulls beside JSON, whatever its type") {
    const Series nulls = dftu_utils_test::ok(
        to_json_series(Series::nulls(TypeId::Timestamp, 3)));
    CHECK(nulls.is_json());
    CHECK(nulls.length() == 3);
    CHECK(nulls.null_count() == 3);

    const Series json = make_string({"[1]"}).as_json();
    const Series blank = Series::nulls(TypeId::Timestamp, 1);
    const Series both = dftu_utils_test::ok(concat_columns(
        dftu_utils_test::span_of<const Series*>({&json, &blank})));
    CHECK(both.is_json());
    CHECK(both.string_at(0) == "[1]");
    CHECK(both.is_null(1));
}

TEST_CASE("a Float16 column is JSON numbers, NaN null") {
    // 2^-24 is the smallest value of a half.
    const float values[] = {1.5f, -2.0f, std::numeric_limits<float>::infinity(),
                            std::numeric_limits<float>::quiet_NaN(), 0x1p-24f};
    const Series half = test_types::make_float16(values);
    const Series got = dftu_utils_test::ok(to_json_series(half));
    REQUIRE(got.is_json());
    CHECK(got.null_count() == 1);
    // A number text that every JSON reader takes and reads as infinity.
    CHECK(got.string_at(2) == "9e999");
    CHECK(got.is_null(3));
    CHECK(got.string_at(0) == dstd::double_text(1.5));
    CHECK(got.string_at(1) == dstd::double_text(-2.0));
    CHECK(got.string_at(4) == dstd::double_text(0x1p-24));
}

TEST_CASE("joined parts of times and JSON are an error") {
    const Series json = make_string({"[1]"}).as_json();
    const Series time = seconds({1});
    for (const bool json_first : {true, false}) {
        const Series* const parts[] = {json_first ? &json : &time,
                                       json_first ? &time : &json};
        check_refused(concat_columns(parts), "timestamp");
    }
}

TEST_CASE("a diagonal concat of times and JSON is an error") {
    const DataFrame json = frame({"t"}, make_string({"[1]"}).as_json());
    const DataFrame time = frame({"t"}, seconds({1}));
    const DataFrame* const parts[] = {&json, &time};
    CHECK_FALSE(concat(parts, ConcatHow::Diagonal));
}

TEST_CASE("a JSON mark set on any layout stays with its rows") {
    using test_types::Cells;
    const Cells cells{"1", "2", "1"};
    const Series flat = make_string(cells);
    const Series chunked{
        make_chunked({adopt_series(flat.share().release()),
                      adopt_series(flat.take({{2, 0}}).release())})};
    Series constant = flat.take({{0}}).materialize();
    constant.handle()->encoding = Encoding::Constant;
    constant.handle()->length = 3;
    const Series layouts[] = {
        flat.share(),
        chunked.share(),
        constant.share(),
        selection_over(flat, {2, 1, -1}),
        selection_over(chunked, {4, 1}),
        test_types::make_joined_views<TypeId::String>(cells),
        selection_over(test_types::make_joined_views<TypeId::String>(cells),
                       {2, 1}),
        test_types::make_few_used_entries(cells),
        test_types::make_few_used_by_int64(cells)};
    for (const Series& layout : layouts) {
        CAPTURE(static_cast<int>(layout.encoding()));
        const Series json = layout.as_json();
        const std::int64_t last = json.length() - 1;
        CHECK(json.data_type().params.is_json(TypeId::String));
        CHECK(json.materialize().is_json());
        CHECK(json.take({{last, 0}}).materialize().is_json());
        if (json.encoding() != Encoding::Constant)
            CHECK(json.slice(1, 1).materialize().is_json());
        CHECK(null_column_like(json, 1).is_json());
        CHECK(!layout.is_json());
        CHECK(!layout.materialize().is_json());
        CHECK(!layout.data_type().params.is_json(TypeId::String));
    }
}

TEST_CASE("more JSON text than one column holds is an error") {
    // Each byte takes six as JSON, and every row reads the one value.
    const Series value =
        make_string({dstd::String(std::size_t{1} << 20, static_cast<char>(1))});
    const dstd::Vector<std::int64_t> rows(400, 0);
    const Series repeated = selection_over(
        value, dstd::Span<const std::int64_t>(rows.data(), rows.size()));
    check_refused(to_json_series(repeated), "do not fit one column");
}
