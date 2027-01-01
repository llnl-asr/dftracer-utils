// SPDX-License-Identifier: MIT
// A JSON column that comes from outside is checked where it comes in.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <arrow/arrow_helpers.h>
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>

#include <bit>
#include <cstdint>
#include <initializer_list>
#include <utility>

using namespace dftracer::utils;
using dataframe::DataFrame;
using dataframe::Series;
using dataframe::test_types::exported;
using dataframe::test_types::frame_of;

namespace {

// The engine's own mark, so that an export has a cell of any text.
Series marked(std::initializer_list<dstd::StringView> cells,
              const std::uint8_t* validity = nullptr) {
    return Series::strings(dftu_utils_test::span_of<dstd::StringView>(cells),
                           validity)
        .as_json();
}

Series numbers(std::int64_t rows) {
    const dstd::Vector<std::int64_t> v(static_cast<std::size_t>(rows), 1);
    return Series::flat_i64(v.data(), rows);
}

DataFrame json_frame(Series cells) {
    const std::int64_t rows = cells.length();
    return frame_of("n", numbers(rows), "args.v", std::move(cells));
}

dstd::Result<DataFrame> taken(const DataFrame& frame) {
    return arrow::dataframe_from_arrow(exported(frame));
}

// `text` as a producer with 64-bit offsets writes a JSON column.
Series wide_marked(const Series& text) {
    Series out = text.cast(dataframe::TypeId::LargeString);
    out.handle()->set_json(true);
    return out;
}

// `col` with only the rows of `valid`.
Series with_valid(Series col, std::uint8_t valid) {
    col.handle()->validity = dataframe::copy_bitmap(&valid, col.length());
    col.handle()->null_count = col.length() - std::popcount(valid);
    return col;
}

Series struct_of(Series field) {
    const dstd::String names[] = {"j"};
    dstd::Vector<Series> fields;
    fields.push_back(std::move(field));
    return Series::structs(names, std::move(fields));
}

Series coded(std::initializer_list<std::int32_t> codes, const Series& values) {
    return dataframe::dictionary_from_codes(
        dftu_utils_test::span_of<std::int32_t>(codes), values.share(), nullptr);
}

Series listed(std::initializer_list<std::int32_t> offsets, Series child) {
    return Series::list(dftu_utils_test::span_of<std::int32_t>(offsets),
                        std::move(child));
}

void check_refused(const dstd::Result<DataFrame>& got, dstd::StringView what) {
    REQUIRE_FALSE(got.has_value());
    CAPTURE(got.error().message());
    CHECK(got.error().is(dstd::Condition::InvalidArgument));
    CHECK(got.error().message().find(what) != dstd::StringView::npos);
}

}  // namespace

TEST_CASE("a cell that is no JSON is refused with its column and its row") {
    for (const dstd::StringView cell : {"oops", "", "1 2", "{\"a\":}", "'x'"}) {
        CAPTURE(cell);
        check_refused(taken(json_frame(marked({"1", "\"b\"", cell, "oops"}))),
                      "column 'args.v': the cell of row 2 is not JSON");
    }
}

TEST_CASE("a null row may hold any text") {
    const std::uint8_t valid = 0b101;
    const auto got = taken(json_frame(marked({"1", "oops", "2"}, &valid)));
    REQUIRE(got.has_value());
    CHECK(got->columns[1].is_null(1));
    CHECK(got->columns[1].string_at(2) == "2");
}

TEST_CASE("a value comes in on one line") {
    const auto got = taken(json_frame(
        marked({" \"a b\" ", "{\n  \"k\": [1,\r\n 2]\n}", "[1, 2]", "1e400"})));
    REQUIRE(got.has_value());
    const Series& cells = got->columns[1];
    CHECK(cells.is_json());
    CHECK(cells.string_at(0) == "\"a b\"");
    CHECK(cells.string_at(1) == "{\"k\":[1,2]}");
    CHECK(cells.string_at(2) == "[1, 2]");
    CHECK(cells.string_at(3) == "1e400");
}

TEST_CASE("a column of values on one line keeps the bytes it came in") {
    const DataFrame frame = json_frame(marked({"1", "[1, 2]"}));
    const auto got = taken(frame);
    REQUIRE(got.has_value());
    CHECK(got->columns[1].string_at(0).data() ==
          frame.columns[1].string_at(0).data());
}

TEST_CASE("a batch of a stream names the row of the whole stream") {
    const DataFrame good = json_frame(marked({"1", "2", "3"}));
    const DataFrame bad = json_frame(marked({"4", "oops"}));
    const auto bytes = [&] {
        arrow::Writer writer = arrow::Writer::to_buffer({});
        REQUIRE(writer.write(good));
        REQUIRE(writer.write(bad));
        REQUIRE(writer.finish());
        return writer.take_bytes();
    }();
    auto reader = arrow::Reader::from_bytes(bytes);
    REQUIRE(reader.has_value());
    REQUIRE(reader->next().has_value());
    const auto second = reader->next();
    REQUIRE_FALSE(second.has_value());
    CHECK(second.error().message().find("the cell of row 4 is not JSON") !=
          dstd::StringView::npos);
}

TEST_CASE("a dictionary of JSON names the first row of a bad value") {
    // The last value is no JSON either, but no row shows it.
    const auto coded = [](dstd::StringView used) {
        const std::int32_t codes[] = {0, 1, 0, 1};
        return json_frame(dataframe::dictionary_from_codes(
            codes, marked({"1", used, "oops"}), nullptr));
    };
    check_refused(taken(coded("no")),
                  "column 'args.v': the cell of row 1 is not JSON");
    const auto got = taken(coded(" 2"));
    REQUIRE(got.has_value());
    CHECK(got->columns[1].string_at(3) == "2");
}

TEST_CASE("the JSON field of a struct is checked in the rows that show it") {
    const auto nested = [](std::uint8_t valid) {
        return json_frame(
            with_valid(struct_of(marked({"1", "oops", " 3"})), valid));
    };
    check_refused(taken(nested(0b111)),
                  "column 'args.v' field 'j': the cell of row 1 is not JSON");
    const auto got = taken(nested(0b101));
    REQUIRE(got.has_value());
    CHECK(got->columns[1].child(0).string_at(2) == "3");
}

TEST_CASE("JSON text with 64-bit offsets is a JSON column") {
    const DataFrame frame = json_frame(wide_marked(marked({"1", " [1,\n2]"})));
    const auto got = taken(frame);
    REQUIRE(got.has_value());
    CHECK(got->columns[1].is_json());
    CHECK(got->columns[1].string_at(1) == "[1,2]");
    check_refused(taken(json_frame(wide_marked(marked({"1", "oops"})))),
                  "column 'args.v': the cell of row 1 is not JSON");

    const auto by_code =
        taken(json_frame(coded({1, 0}, wide_marked(marked({"1", " 2"})))));
    REQUIRE(by_code.has_value());
    CHECK(by_code->columns[1].is_json());
    CHECK(by_code->columns[1].string_at(0) == "2");

    const dstd::StringView cells[] = {"1", "oops"};
    const auto plain = taken(json_frame(
        Series::strings(cells, nullptr).cast(dataframe::TypeId::LargeString)));
    REQUIRE(plain.has_value());
    CHECK(plain->columns[1].type() == dataframe::TypeId::LargeString);
    CHECK_FALSE(plain->columns[1].is_json());
}

TEST_CASE("JSON text past 32-bit offsets is refused, a window of it is not") {
    constexpr std::int64_t PAST = std::int64_t{1} << 32;
    // The first cell is never read, so no byte of it exists.
    const char text[] = "7[1]";
    const auto import_of = [&](std::int64_t first, std::int64_t rows) {
        dataframe::test_types::BuiltArrow b;
        const Series like = wide_marked(marked({"1", "2", "3"}));
        dataframe::test_types::export_series(like, &b.schema, &b.array);
        const std::int64_t offsets[] = {0, PAST, PAST + 1, PAST + 4};
        const auto at = reinterpret_cast<std::uintptr_t>(text) -
                        static_cast<std::uintptr_t>(PAST);
        b.array.buffers[1] = offsets;
        b.array.buffers[2] = reinterpret_cast<const void*>(at);
        b.array.offset = first;
        b.array.length = rows;
        return arrow::series_from_arrow(
            dataframe::test_types::adopt_copy(&b.schema, &b.array));
    };
    const auto whole = import_of(0, 3);
    REQUIRE_FALSE(whole.has_value());
    CAPTURE(whole.error().message());
    CHECK(whole.error().is(dstd::Condition::InvalidArgument));
    CHECK(
        whole.error().message().find("the text of a JSON column takes more") !=
        dstd::StringView::npos);
    const auto window = import_of(1, 2);
    REQUIRE(window.has_value());
    CHECK(window->is_json());
    CHECK(window->string_at(0) == "7");
    CHECK(window->string_at(1) == "[1]");
}

TEST_CASE("a dictionary is checked in the cells that a row shows") {
    const auto below = [](std::uint8_t valid) {
        return taken(json_frame(with_valid(
            struct_of(coded({0, 1, 2}, marked({"1", "oops", " 3"}))), valid)));
    };
    const auto got = below(0b101);
    REQUIRE(got.has_value());
    CHECK(got->columns[1].child(0).string_at(2) == "3");
    check_refused(below(0b111),
                  "column 'args.v' field 'j': the cell of row 1 is not JSON");
}

TEST_CASE("the JSON of a struct behind a dictionary is checked where shown") {
    const Series values = struct_of(marked({"1", "oops", " 3"}));
    const auto got = taken(json_frame(coded({0, 2, 0}, values)));
    REQUIRE(got.has_value());
    check_refused(taken(json_frame(coded({0, 2, 2, 1}, values))),
                  "column 'args.v' field 'j': the cell of row 3 is not JSON");
}

TEST_CASE("the error names the first row of the table with a bad cell") {
    check_refused(taken(json_frame(coded({1, 0}, marked({"no", "oops"})))),
                  "column 'args.v': the cell of row 0 is not JSON");
    check_refused(
        taken(json_frame(listed({0, 2, 2, 3}, marked({"1", "2", "oops"})))),
        "column 'args.v': the cell of row 2 is not JSON");
    check_refused(taken(json_frame(listed(
                      {0, 1, 3}, coded({0, 0, 1}, marked({"1", "oops"}))))),
                  "column 'args.v': the cell of row 1 is not JSON");
}

TEST_CASE("the row of a bad cell counts no cell that a row does not show") {
    // The first list is null, and its cell is no JSON either.
    check_refused(
        taken(json_frame(with_valid(
            listed({0, 1, 2, 3}, marked({"no", "1", "oops"})), 0b110))),
        "column 'args.v': the cell of row 2 is not JSON");
    // A later row of the list shows the first bad cell.
    check_refused(
        taken(json_frame(coded({2, 0, 1}, marked({"1", "no", "oops"})))),
        "column 'args.v': the cell of row 0 is not JSON");
}
