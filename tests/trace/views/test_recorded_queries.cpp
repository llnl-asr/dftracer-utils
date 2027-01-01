// SPDX-License-Identifier: MIT
// 500 duql queries over small traces with the answers of an exact model, one
// per line of recorded_queries.jsonl. In a cell, {"i": "..."} is an integer
// past 2^53 and {"f": "nan"} a value that JSON cannot hold. No script writes
// the file: when an answer changes on purpose, edit its line by hand.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <simdjson.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cmath>
#include <cstdint>

using namespace dftracer::utils;
using simdjson::dom::element;
using simdjson::dom::element_type;

namespace {

using dataframe::Series;
using dataframe::TypeId;

dstd::String type_text(const dataframe::DataType& type, bool is_json) {
    if (is_json) return "json";
    if (type.id == TypeId::List)
        return dstd::fmt<"list<item: {}>">(
            type_text(type.fields[0].type, false));
    if (type.id != TypeId::Struct) return dataframe::type_name(type.id);
    dstd::String out = "struct<";
    for (const dataframe::Field& field : type.fields) {
        if (out.back() != '<') out += ", ";
        dstd::fmt_append<"{}: {}">(out, field.name,
                                   type_text(field.type, false));
    }
    return out + ">";
}

// The text in {"i": ...} or {"f": ...}, else empty.
dstd::StringView coded(element want, dstd::StringView kind) {
    dstd::StringView text;
    if (want[kind].get(text) != simdjson::SUCCESS) return {};
    return text;
}

bool is_coded(element want) {
    return !coded(want, "i").empty() || !coded(want, "f").empty();
}

// An integer past 2^53 is no answer of a double, which could have rounded it.
bool same_double(element want, double got, double tolerance) {
    const dstd::StringView text = coded(want, "f");
    if (text == "nan") return std::isnan(got);
    if (text == "inf") return got == HUGE_VAL;
    if (text == "-inf") return got == -HUGE_VAL;
    double value = 0;
    if (want.get(value) != simdjson::SUCCESS) return false;
    // The compare itself rounds, so a billionth of the tolerance more is right.
    const double slack = tolerance * (1 + 1e-9) * std::abs(value);
    return value == got || std::abs(value - got) <= slack;
}

// A wanted double is no integer, also when it is whole.
bool same_int(element want, dstd::StringView got) {
    const dstd::StringView text = coded(want, "i");
    if (!text.empty()) return text == got;
    return want.type() != element_type::DOUBLE && simdjson::minify(want) == got;
}

bool same_json(element want, element got) {
    if (want.is_array() && got.is_array()) {
        const simdjson::dom::array a = want, b = got;
        auto at = b.begin();
        for (element one : a) {
            if (at == b.end() || !same_json(one, *at)) return false;
            ++at;
        }
        return at == b.end();
    }
    if (want.is_object() && got.is_object() && !is_coded(want)) {
        const simdjson::dom::object a = want, b = got;
        if (a.size() != b.size()) return false;
        for (const auto [key, value] : a) {
            element other;
            if (b[key].get(other) != simdjson::SUCCESS ||
                !same_json(value, other))
                return false;
        }
        return true;
    }
    // is_double() is also true for an integer.
    if (got.is_number() && got.type() != element_type::DOUBLE)
        return same_int(want, simdjson::minify(got));
    if (got.type() == element_type::DOUBLE)
        return same_double(want, got.get_double(), 0);
    return simdjson::minify(want) == simdjson::minify(got);
}

bool same_cell(element want, const Series& got, std::int64_t row,
               double tolerance) {
    if (want.is_null() || got.is_null(row))
        return want.is_null() && got.is_null(row);
    switch (got.type()) {
        case TypeId::Bool:
            return want.is_bool() &&
                   bool(want) == (dataframe::read_i64(got, row) != 0);
        case TypeId::Int64:
            return same_int(want,
                            dstd::int_text(dataframe::read_i64(got, row)));
        case TypeId::Uint64:
            return same_int(want,
                            dstd::int_text(dataframe::read_u64(got, row)));
        case TypeId::Float64:
            return same_double(want, dataframe::read_f64(got, row), tolerance);
        case TypeId::String: {
            if (!got.is_json())
                return want.is_string() && dataframe::read_bytes(got, row) ==
                                               want.get_string().value();
            simdjson::dom::parser parser;
            element value;
            return parser.parse(simdjson::padded_string(
                                    dataframe::read_bytes(got, row)))
                           .get(value) == simdjson::SUCCESS &&
                   same_json(want, value);
        }
        case TypeId::List: {
            if (!want.is_array()) return false;
            const simdjson::dom::array items = want;
            const auto offsets = got.offsets();
            std::int64_t at = offsets[row];
            if (static_cast<std::int64_t>(items.size()) !=
                offsets[row + 1] - at)
                return false;
            const Series values = got.child(0);
            for (element item : items)
                if (!same_cell(item, values, at++, tolerance)) return false;
            return true;
        }
        case TypeId::Struct: {
            simdjson::dom::object members;
            if (want.get(members) != simdjson::SUCCESS ||
                static_cast<std::int64_t>(members.size()) != got.num_children())
                return false;
            for (std::int64_t f = 0; f < got.num_children(); ++f) {
                element member;
                if (members[got.field_name(f)].get(member) !=
                        simdjson::SUCCESS ||
                    !same_cell(member, got.child(f), row, tolerance))
                    return false;
            }
            return true;
        }
        default:
            return false;
    }
}

struct Answer {
    dataframe::DataFrame frame;
    dstd::Vector<double> tolerances;

    bool same_row(simdjson::dom::array want, std::int64_t row) const {
        if (want.size() != frame.num_columns()) return false;
        std::size_t c = 0;
        for (element cell : want) {
            if (!same_cell(cell, frame.columns[c], row, tolerances[c]))
                return false;
            ++c;
        }
        return true;
    }
};

// What is wrong with the answer of one case; empty when it is right.
dstd::String problem(element c, dstd::PathView dir) {
    dstd::Vector<dstd::String> files;
    for (element trace : c["traces"].get_array()) {
        const dstd::Path plain = dir / dstd::fmt<"{}.pfw">(files.size());
        dftu_utils_test::ok(
            dstd::fs::write_file(plain, trace.get_string().value()));
        files.push_back(dstd::fmt<"{}.gz">(plain));
        REQUIRE(dftu_utils_test::compress_file_to_gzip(plain, files.back()));
    }
    const auto view = dftu_utils_test::ok(
        trace::views::View::from_inputs(std::move(files), dir / "index").get());
    auto got = view.duql(c["query"].get_string().value()).collect().get();
    if (!got) return dstd::fmt<"error: {}">(got.error().message());

    Answer answer{std::move(*got), {}};
    std::size_t at = 0;
    for (element column : c["columns"].get_array()) {
        const dstd::StringView name = column["name"], type = column["type"];
        if (at == answer.frame.num_columns())
            return dstd::fmt<"column {} is missing">(name);
        const Series flat = answer.frame.columns[at].materialize();
        const dstd::String kind = type_text(flat.data_type(), flat.is_json());
        bool open = false;
        if (column["open"].get(open) != simdjson::SUCCESS) open = false;
        if (answer.frame.names[at] != name || (!open && kind != type))
            return dstd::fmt<"column {} is {} {}, not {} {}">(
                at, answer.frame.names[at], kind, name, type);
        double tolerance = 0;
        if (column["tolerance"].get(tolerance) != simdjson::SUCCESS)
            tolerance = 0;
        answer.tolerances.push_back(tolerance);
        answer.frame.columns[at++] = flat.share();
    }
    if (at != answer.frame.num_columns()) return "too many columns";

    const simdjson::dom::array rows = c["rows"];
    if (static_cast<std::int64_t>(rows.size()) != answer.frame.num_rows())
        return dstd::fmt<"{} rows, not {}">(answer.frame.num_rows(),
                                            rows.size());
    // With no order, each wanted row takes the first one left that fits.
    dstd::Vector<bool> used(rows.size());
    const bool ordered = c["ordered"];
    std::size_t number = 0;
    for (element row : rows) {
        std::size_t k = ordered ? number : 0;
        const std::size_t end = ordered ? number + 1 : rows.size();
        while (k < end &&
               (used[k] || !answer.same_row(row, static_cast<std::int64_t>(k))))
            ++k;
        if (k == end)
            return dstd::fmt<"no row for {}">(
                dstd::String(simdjson::minify(row)));
        used[k] = true;
        ++number;
    }
    return {};
}

}  // namespace

TEST_CASE("the recorded queries give the answers of the exact model") {
    dftu_utils_test::TestEnvironment env(1);
    const auto text = dstd::fs::read_file(DFTRACER_UTILS_RECORDED_QUERIES_PATH);
    REQUIRE(text.has_value());
    dftu_utils_test::LineStream in(*text);
    simdjson::dom::parser parser;
    dstd::HashSet<dstd::String> ids;
    for (dstd::String line; in.next(line);) {
        element c;
        const simdjson::padded_string padded(line);
        REQUIRE(parser.parse(padded).get(c) == simdjson::SUCCESS);
        const dstd::String id(c["id"].get_string().value());
        const dstd::Path dir = env.dir() / id;
        dftu_utils_test::ok(dstd::fs::create_directories(dir));
        const dstd::String wrong = problem(c, dir);
        CAPTURE(id);
        CHECK(ids.insert(id).second);
        CHECK(wrong == "");
    }
    CHECK(ids.size() == 500);
}
