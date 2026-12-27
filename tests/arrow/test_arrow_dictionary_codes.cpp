// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <arrow/arrow_helpers.h>
#include <dftracer/utils/arrow/internal.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>

#include <cstdint>

using namespace dftracer::utils;
using dataframe::Series;
using dataframe::test_types::BuiltArrow;

namespace {

// A dictionary column {x, y, x, z} with the code of row `row` set to `code`.
void coded(BuiltArrow& b, std::int64_t row, std::int32_t code,
           const std::uint8_t* validity = nullptr) {
    const Series d =
        Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"x", "y", "x", "z"}),
            validity)
            .dictionary_encode();
    REQUIRE(arrow::detail::to_arrow(d, &b.schema, &b.array));
    REQUIRE(b.array.dictionary != nullptr);
    auto* codes = const_cast<std::int32_t*>(
        static_cast<const std::int32_t*>(b.array.buffers[1]));
    codes[b.array.offset + row] = code;
}

dstd::Result<Series> imported(const BuiltArrow& b) {
    return arrow::series_from_arrow(
        dataframe::test_types::adopt_copy(&b.schema, &b.array));
}

void check_refused(std::int32_t code) {
    CAPTURE(code);
    BuiltArrow b;
    coded(b, 2, code);
    const dstd::Result<Series> got = imported(b);
    REQUIRE_FALSE(got);
    const dstd::String message = got.error().c_str();
    CAPTURE(message);
    CHECK(message.find("the code of row 2 is outside its dictionary of 3") !=
          dstd::String::npos);
}

// The columns s = {x, y, x, z} (dictionary) and v = {0, 1, 2, 3} as a struct
// array whose rows `root` leaves out are null.
void rooted(BuiltArrow& b, const std::uint8_t* root) {
    const Series s = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                                         {"x", "y", "x", "z"}))
                         .dictionary_encode();
    const std::int64_t v[] = {0, 1, 2, 3};
    REQUIRE(arrow::detail::to_arrow(
        arrow::detail::struct_column(dataframe::test_types::frame_of(
            "s", s.share(), "v", Series::flat_i64(v, 4))),
        &b.schema, &b.array));
    b.array.buffers[0] = root;
    b.array.null_count = root != nullptr ? -1 : 0;
}

dstd::Result<dataframe::DataFrame> frame_of_batch(const BuiltArrow& b) {
    return arrow::dataframe_from_arrow(
        dataframe::test_types::adopt_copy(&b.schema, &b.array));
}

void set_code(const BuiltArrow& b, std::int64_t row, std::int32_t code) {
    const ArrowArray* s = b.array.children[0];
    const_cast<std::int32_t*>(static_cast<const std::int32_t*>(
        s->buffers[1]))[s->offset + row] = code;
}

}  // namespace

TEST_CASE("a null row of the struct behind a frame is null in each column") {
    const std::uint8_t root[] = {0x0D};  // row 1 is null
    BuiltArrow b;
    rooted(b, root);
    set_code(b, 1, 9);
    const auto got = frame_of_batch(b);
    REQUIRE(got);
    REQUIRE(got->num_rows() == 4);
    for (const Series& c : got->columns) {
        CHECK(c.null_count() == 1);
        CHECK(c.is_null(1));
    }
    CHECK(got->column("s").string_at(3) == "z");
    CHECK(got->column("v").data<std::int64_t>()[2] == 2);
}

TEST_CASE("a bad code in a valid row of the struct is refused") {
    const std::uint8_t root[] = {0x0D};
    BuiltArrow b;
    rooted(b, root);
    set_code(b, 1, 9);
    set_code(b, 2, 9);
    const auto got = frame_of_batch(b);
    REQUIRE_FALSE(got);
    const dstd::String message = got.error().c_str();
    CAPTURE(message);
    CHECK(message.find("column 's': the code of row 2") != dstd::String::npos);
}

TEST_CASE("a frame has the rows of the window of its struct") {
    const std::uint8_t root[] = {0x0D};
    BuiltArrow b;
    rooted(b, root);
    b.array.offset = 1;
    b.array.length = 2;
    const auto got = frame_of_batch(b);
    REQUIRE(got);
    REQUIRE(got->num_rows() == 2);
    CHECK(got->column("s").is_null(0));
    CHECK(got->column("s").string_at(1) == "x");
    CHECK(got->column("v").is_null(0));
    CHECK(got->column("v").data<std::int64_t>()[1] == 2);
}

TEST_CASE("a code outside the dictionary refuses the import") {
    check_refused(3);
    check_refused(-1);
    check_refused(1 << 30);
}

TEST_CASE("the last code of the dictionary is fine") {
    BuiltArrow b;
    coded(b, 0, 2);
    const dstd::Result<Series> got = imported(b);
    REQUIRE(got);
    CHECK(got->string_at(0) == "z");
}

TEST_CASE("a null row may hold any code") {
    const std::uint8_t validity[] = {0x0B};  // row 2 is null
    for (const std::int32_t code : {3, -1, 1 << 30}) {
        CAPTURE(code);
        BuiltArrow b;
        coded(b, 2, code, validity);
        const dstd::Result<Series> got = imported(b);
        REQUIRE(got);
        CHECK(got->is_null(2));
        CHECK(got->string_at(3) == (*got).materialize().string_at(3));
        CHECK(got->sort(false).length() == 4);
    }
}
