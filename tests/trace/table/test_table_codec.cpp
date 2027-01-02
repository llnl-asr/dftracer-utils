// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/trace/table/table_codec.h>
#include <dftracer/utils/trace/table/table_header.h>
#include <dftracer/utils/trace/writer/trace_writer.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/table/table_helpers.h>

#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::table;
using namespace dftu_utils_test;
using dataframe::DataFrame;
using dataframe::Series;
using dataframe::TypeId;

namespace {

constexpr double INF = std::numeric_limits<double>::infinity();
constexpr std::int64_t I64_MIN = std::numeric_limits<std::int64_t>::min();
constexpr std::int64_t I64_MAX = std::numeric_limits<std::int64_t>::max();
constexpr std::uint64_t U64_MAX = std::numeric_limits<std::uint64_t>::max();

dstd::Vector<std::uint8_t> bitmap(dstd::Span<const bool> valid) {
    return dataframe::bitmap_of(valid);
}

dstd::String field_json(dstd::StringView name, dstd::StringView dtype,
                        dstd::StringView extra = {}) {
    dstd::String s = "{\"name\":\"";
    s += name;
    s += "\",\"dtype\":\"";
    s += dtype;
    s += "\"";
    if (!extra.empty()) {
        s += ",";
        s += extra;
    }
    s += "}";
    return s;
}

dstd::String header_json(std::size_t nrows,
                         dstd::Span<const dstd::String> fields,
                         dstd::StringView version = "1",
                         dstd::StringView format = "dftu.table") {
    dstd::String s = "{\"format\":\"";
    s += format;
    s += "\",\"format_version\":";
    s += version;
    s += ",\"table\":\"t\",\"nrows\":";
    s += dstd::fmt<"{}">(nrows);
    s += ",\"index\":[],\"index_names\":[],\"fields\":[";
    for (std::size_t i = 0; i < fields.size(); ++i) {
        if (i) s += ",";
        s += fields[i];
    }
    s += "],\"meta\":{}}";
    return s;
}

struct Sample {
    DataFrame frame;
    dstd::String header;
};

Sample sample_frame() {
    Sample out;
    const std::int64_t i64[] = {I64_MIN, -1, 0, I64_MAX, 7, 8};
    const bool i64_valid[] = {true, true, true, true, false, true};
    const std::uint64_t u64[] = {0, U64_MAX, 1ull << 63, 5, 6, 7};
    const double f64[] = {1.5, std::nan(""), INF, -INF, 0.0, 0.1};
    const bool f64_valid[] = {true, true, true, true, false, true};
    const std::uint8_t flags = 0b001101;
    const bool b_valid[] = {true, true, true, true, true, false};
    const dstd::StringView s[] = {
        "plain", "q\"uote\\", "line\nbreak\ttab", "\xc3\xa9 \xe4\xb8\xad",
        "",      "null"};
    const bool s_valid[] = {true, true, true, true, true, false};
    const dstd::StringView raw[] = {"[1,2]", "[]",   "[\"a\",{\"x\":null}]",
                                    "[3]",   "null", "[4]"};
    const bool raw_valid[] = {true, true, true, true, false, true};

    auto v_i64 = bitmap(i64_valid);
    auto v_f64 = bitmap(f64_valid);
    auto v_b = bitmap(b_valid);
    auto v_s = bitmap(s_valid);
    auto v_raw = bitmap(raw_valid);
    out.frame.names.push_back(dstd::SharedString("i64"));
    out.frame.columns.push_back(
        Series::flat(TypeId::Int64, i64, 6, v_i64.data()));
    out.frame.names.push_back(dstd::SharedString("u64"));
    out.frame.columns.push_back(Series::flat(TypeId::Uint64, u64, 6));
    out.frame.names.push_back(dstd::SharedString("f64"));
    out.frame.columns.push_back(
        Series::flat(TypeId::Float64, f64, 6, v_f64.data()));
    out.frame.names.push_back(dstd::SharedString("b"));
    out.frame.columns.push_back(
        Series::flat(TypeId::Bool, &flags, 6, v_b.data()));
    out.frame.names.push_back(dstd::SharedString("s"));
    out.frame.columns.push_back(Series::strings(s, v_s.data()));
    out.frame.names.push_back(dstd::SharedString("raw"));
    out.frame.columns.push_back(Series::strings(raw, v_raw.data()));

    const dstd::String fields[] = {
        field_json("i64", "Int64"),
        field_json("u64", "UInt64"),
        field_json("f64", "Float64"),
        field_json("b", "boolean"),
        field_json("s", "string"),
        field_json("raw", "object", "\"elem\":\"set\"")};
    out.header = header_json(6, fields);
    return out;
}

const dstd::StringView RAW_COLUMNS[] = {"raw"};

WriteOptions plain_options() {
    WriteOptions o;
    o.raw_columns = RAW_COLUMNS;
    o.compress = false;
    return o;
}

bool same_column(const Series& a, const Series& b) {
    if (a.type() != b.type() || a.length() != b.length()) return false;
    for (std::int64_t i = 0; i < a.length(); ++i) {
        if (a.is_null(i) != b.is_null(i)) return false;
        if (a.is_null(i)) continue;
        switch (a.type()) {
            case TypeId::Int64:
                if (a.values<std::int64_t>()[static_cast<std::size_t>(i)] !=
                    b.values<std::int64_t>()[static_cast<std::size_t>(i)])
                    return false;
                break;
            case TypeId::Uint64:
                if (a.values<std::uint64_t>()[static_cast<std::size_t>(i)] !=
                    b.values<std::uint64_t>()[static_cast<std::size_t>(i)])
                    return false;
                break;
            case TypeId::Float64:
                if (std::bit_cast<std::uint64_t>(
                        a.values<double>()[static_cast<std::size_t>(i)]) !=
                    std::bit_cast<std::uint64_t>(
                        b.values<double>()[static_cast<std::size_t>(i)]))
                    return false;
                break;
            case TypeId::Bool: {
                const auto bit = [i](const Series& s) {
                    return (s.values<std::uint8_t>()[static_cast<std::size_t>(
                                i / 8)] >>
                            (i % 8)) &
                           1;
                };
                if (bit(a) != bit(b)) return false;
                break;
            }
            case TypeId::String:
                if (a.string_at(i) != b.string_at(i)) return false;
                break;
            default:
                return false;
        }
    }
    return true;
}

bool same_frame(const DataFrame& a, const DataFrame& b) {
    if (a.num_columns() != b.num_columns()) return false;
    for (std::size_t c = 0; c < a.num_columns(); ++c) {
        if (dstd::StringView(a.names[c]) != dstd::StringView(b.names[c]))
            return false;
        if (!same_column(a.columns[c], b.columns[c])) return false;
    }
    return true;
}

void write_text(dstd::PathView path, dstd::StringView text) {
    REQUIRE(dstd::fs::write_file(path, text));
}

// The table at `path`, written as `text` and read back with the codec.
auto read_written_result(dstd::PathView path, dstd::StringView text) {
    write_text(path, text);
    return read_table(path.str());
}

// The same, the read-back having to succeed.
auto read_written(dstd::PathView path, dstd::StringView text) {
    return dftu_utils_test::ok(read_written_result(path, text));
}

auto write_list_table(dstd::PathView path, dstd::StringView name, Series list,
                      int header_rows) {
    DataFrame frame;
    frame.names.push_back(dstd::SharedString(name));
    frame.columns.push_back(std::move(list));
    const dstd::String fields[] = {
        field_json(name, "object", "\"elem\":\"list\"")};
    const dstd::StringView raw[] = {name};
    WriteOptions options;
    options.raw_columns = raw;
    options.compress = false;
    return write_table(frame, dstd::Path(path),
                       header_json(header_rows, fields), options);
}

// The cells the one List column `field` of the table at `path` reads back as,
// the table written with `list` in it as `rows` rows.
dstd::Vector<dstd::String> list_cells(dstd::PathView path,
                                      dstd::StringView field, Series list,
                                      int rows) {
    dftu_utils_test::ok(write_list_table(path, field, std::move(list), rows));
    auto t = dftu_utils_test::ok(read_table(path.str()));
    const Series& back = t.frame.columns[0];
    dstd::Vector<dstd::String> cells;
    for (std::int64_t i = 0; i < back.length(); ++i)
        cells.emplace_back(back.string_at(i));
    return cells;
}

// `sample_frame()` written plain as `<env>/<name>`, with the bytes it wrote and
// the table they read back as.
struct PlainSample {
    Sample sample;
    dstd::Path path;
    dstd::String text;
    trace::table::Table table;
};

PlainSample write_plain_sample(TestEnvironment& env, dstd::StringView name) {
    PlainSample out;
    out.sample = sample_frame();
    out.path = env.dir() / name;
    REQUIRE(write_table(out.sample.frame, out.path.str(), out.sample.header,
                        plain_options()));
    out.text = read_text(out.path);
    out.table = dftu_utils_test::ok(read_table(out.path.str()));
    return out;
}

void write_gzip_members(dstd::PathView path, dstd::StringView text,
                        std::size_t member_bytes) {
    write_text(path, table_helpers::gzip_members(text, member_bytes));
}

dstd::StringView first_line(dstd::StringView text) {
    return text.substr(0, text.find('\n'));
}

// The header line for a hand-written file.
dstd::String header_line(dstd::StringView args) {
    dstd::String s =
        "{\"name\":\"dftu.table\",\"cat\":\"dftu\",\"pid\":0,\"tid\":0,"
        "\"ts\":0,\"ph\":4,\"args\":";
    s += args;
    s += "}\n";
    return s;
}

common::ErrorCode code_of(const dstd::Error& e) {
    return common::errorcode_of(e);
}

using Item = dstd::Optional<std::int32_t>;
using Row = dstd::Optional<dstd::Vector<Item>>;

dstd::Vector<std::uint8_t> pack(dstd::Span<const std::uint8_t> flags) {
    return dataframe::bitmap_of(flags);
}

// A List<Int32> column from rows, a null Row being a null list.
Series int32_lists(dstd::Span<const Row> rows) {
    dstd::Vector<std::int32_t> values;
    dstd::Vector<std::uint8_t> item_valid;
    dstd::Vector<std::int32_t> offsets{0};
    dstd::Vector<std::uint8_t> row_valid;
    for (const Row& row : rows) {
        row_valid.push_back(row.has_value());
        if (row)
            for (const Item& item : *row) {
                values.push_back(item.value_or(0));
                item_valid.push_back(item.has_value());
            }
        offsets.push_back(static_cast<std::int32_t>(values.size()));
    }
    const auto item_bits = pack(item_valid);
    Series child = Series::flat(TypeId::Int32, values.data(),
                                static_cast<std::int64_t>(values.size()),
                                item_bits.data());
    Series list = Series::list(offsets, std::move(child));
    const auto row_bits = pack(row_valid);
    const Series mask = Series::flat(TypeId::Bool, row_bits.data(),
                                     static_cast<std::int64_t>(rows.size()));
    return list.where(mask, ok(dataframe::try_null_column_like(
                                list, static_cast<std::int64_t>(rows.size()))));
}

dstd::Vector<Row> read_int32_lists(const Series& column) {
    const Series list = column.materialize();
    const Series child = list.child(0).materialize();
    const std::int32_t* offsets = dftu_series_offsets(list.handle());
    dstd::Vector<Row> rows;
    for (std::int64_t i = 0; i < list.length(); ++i) {
        if (list.is_null(i)) {
            rows.emplace_back(dstd::nullopt);
            continue;
        }
        dstd::Vector<Item> items;
        for (std::int32_t j = offsets[i]; j < offsets[i + 1]; ++j)
            items.push_back(child.is_null(j)
                                ? Item()
                                : Item(child.values<std::int32_t>()[j]));
        rows.emplace_back(std::move(items));
    }
    return rows;
}

dstd::String list_header(dstd::StringView name, dstd::StringView elem_dtype,
                         std::size_t nrows) {
    const dstd::String fields[] = {field_json(
        name, "object",
        dstd::fmt<"\"elem\":\"list\",\"elem_dtype\":\"{}\"">(elem_dtype))};
    return header_json(nrows, fields, "\"1.0\"");
}

}  // namespace

TEST_SUITE("trace::table codec") {
    TEST_CASE("every column type round trips, plain and gzip") {
        TestEnvironment env(0);
        auto sample = sample_frame();
        for (const bool compress : {false, true}) {
            const dstd::Path path =
                env.dir() / (compress ? "a.pfw.gz" : "a.pfw");
            auto opts = plain_options();
            opts.compress = compress;
            REQUIRE(write_table(sample.frame, path, sample.header, opts));
            auto back = dftu_utils_test::ok(read_table(path));
            CHECK(same_frame(sample.frame, back.frame));
            // The writer puts nrows first, in a fixed-width slot.
            dstd::String want = sample.header;
            const dstd::StringView nrows = "\"nrows\":6,";
            want.erase(want.find(nrows), nrows.size());
            want.insert(1, "\"nrows\":6                   ,");
            CHECK(back.header_json == want);
        }
    }

    TEST_CASE("null, NaN and infinity stay apart in one float column") {
        TestEnvironment env(0);
        auto sample = sample_frame();
        const dstd::Path path = env.dir() / "f.pfw";
        REQUIRE(write_table(sample.frame, path.str(), sample.header,
                            plain_options()));
        auto back = dftu_utils_test::ok(read_table(path.str()));
        const Series& f = back.frame.columns[2];
        CHECK_FALSE(f.is_null(1));
        CHECK(std::isnan(f.values<double>()[1]));
        CHECK(f.values<double>()[2] == INF);
        CHECK(f.values<double>()[3] == -INF);
        CHECK(f.is_null(4));
        CHECK(f.null_count() == 1);
    }

    TEST_CASE("the file lines are DFTracer records with integer ph") {
        TestEnvironment env(0);
        const PlainSample s = write_plain_sample(env, "l.pfw");
        const dstd::String& text = s.text;
        json::Document doc;
        std::size_t line_no = 0;
        std::size_t at = 0;
        while (at < text.size()) {
            const std::size_t end = text.find('\n', at);
            REQUIRE(end != dstd::String::npos);
            auto root = doc.parse(dstd::StringView(text).substr(at, end - at));
            REQUIRE(root.has_value());
            auto ph = root->find("ph");
            REQUIRE(ph.has_value());
            CHECK(ph->as_int().value_or(-1) == (line_no == 0 ? 4 : 3));
            ++line_no;
            at = end + 1;
        }
        CHECK(line_no == 7);
        CHECK(first_line(text).find("\"format\":\"dftu.table\"") !=
              dstd::StringView::npos);
    }

    TEST_CASE("an empty frame round trips with its columns") {
        TestEnvironment env(0);
        DataFrame frame;
        frame.names.push_back(dstd::SharedString("a"));
        frame.columns.push_back(Series::flat(TypeId::Int64, nullptr, 0));
        frame.names.push_back(dstd::SharedString("s"));
        frame.columns.push_back(
            Series::strings(dstd::Span<const dstd::StringView>()));
        const dstd::String fields[] = {field_json("a", "int64"),
                                       field_json("s", "object")};
        const dstd::String header = header_json(0, fields);
        const dstd::Path path = env.dir() / "e.pfw.gz";
        REQUIRE(write_table(frame, path.str(), header));
        auto back = dftu_utils_test::ok(read_table(path.str()));
        CHECK(back.frame.num_columns() == 2);
        CHECK(back.frame.num_rows() == 0);
        CHECK(back.frame.columns[0].type() == TypeId::Int64);
        CHECK(back.frame.columns[1].type() == TypeId::String);
    }

    TEST_CASE("single member, many members and members cut mid line agree") {
        TestEnvironment env(0);
        const PlainSample s = write_plain_sample(env, "p.pfw");
        const dstd::Path plain = s.path;
        const dstd::String& text = s.text;
        const auto& want = s.table;
        for (const std::size_t member : {text.size(), std::size_t{200},
                                         std::size_t{97}, std::size_t{16}}) {
            const dstd::Path path = env.dir() / "m.pfw.gz";
            write_gzip_members(path.str(), text, member);
            auto got = dftu_utils_test::ok(read_table(path.str()));
            CHECK(same_frame(want.frame, got.frame));
            CHECK_FALSE(got.inflated_in_order);
            CHECK(got.members_in_parallel >= 1);
        }
        CHECK(want.members_in_parallel == 0);
    }

    TEST_CASE("a gzip header mark inside a member sends the file in order") {
        TestEnvironment env(0);
        const PlainSample s = write_plain_sample(env, "p.pfw");
        const dstd::String& text = s.text;
        const auto& want = s.table;
        const dstd::String one = table_helpers::gzip_members(text, text.size());
        // An extra field holding a whole gzip header puts a false member start
        // in the file.
        dstd::String forged = one.substr(0, 3);
        forged += '\x04';
        forged.append(one.data() + 4, 6);
        forged.append("\x0a\x00\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03", 12);
        forged.append(one.data() + 10, one.size() - 10);
        const dstd::Path path = env.dir() / "forged.pfw.gz";
        auto got = read_written(path, forged);
        CHECK(got.inflated_in_order);
        CHECK(same_frame(want.frame, got.frame));
    }

    TEST_CASE("corrupt gzip data is refused") {
        TestEnvironment env(0);
        const PlainSample s = write_plain_sample(env, "p.pfw");
        const dstd::String good = table_helpers::gzip_members(s.text, 1 << 20);
        const dstd::Path path = env.dir() / "bad.pfw.gz";

        dstd::String crc = good;
        crc[crc.size() - 8] = static_cast<char>(crc[crc.size() - 8] ^ 0x55);
        write_text(path.str(), crc);
        auto bad_crc = read_table(path.str());
        REQUIRE_FALSE(bad_crc.has_value());
        CHECK(code_of(bad_crc.error()) == common::ErrorCode::Compression);

        auto trailing = read_written_result(path, good + "trailing garbage");
        REQUIRE_FALSE(trailing.has_value());
        CHECK(code_of(trailing.error()) == common::ErrorCode::Compression);

        write_text(path.str(), good.substr(0, good.size() / 2));
        CHECK_FALSE(read_table(path.str()).has_value());
    }

    TEST_CASE("a forged size in a gzip trailer cannot make a huge allocation") {
        TestEnvironment env(0);
        auto sample = sample_frame();
        const dstd::Path plain = env.dir() / "p.pfw";
        REQUIRE(write_table(sample.frame, plain.str(), sample.header,
                            plain_options()));
        dstd::String forged =
            table_helpers::gzip_members(read_text(plain), 1 << 20);
        for (std::size_t i = 1; i <= 4; ++i) forged[forged.size() - i] = '\xff';
        const dstd::Path path = env.dir() / "isize.pfw.gz";
        auto r = read_written_result(path, forged);
        REQUIRE_FALSE(r.has_value());
        CHECK(code_of(r.error()) == common::ErrorCode::Compression);
    }

    TEST_CASE("CRLF line ends read like LF") {
        TestEnvironment env(0);
        auto sample = sample_frame();
        const dstd::Path plain = env.dir() / "p.pfw";
        REQUIRE(write_table(sample.frame, plain.str(), sample.header,
                            plain_options()));
        const dstd::String text = read_text(plain);
        dstd::String crlf;
        for (const char c : text) {
            if (c == '\n') crlf += '\r';
            crlf += c;
        }
        const dstd::Path path = env.dir() / "crlf.pfw";
        auto got = read_written(path, crlf);
        auto want = dftu_utils_test::ok(read_table(plain.str()));
        CHECK(same_frame(want.frame, got.frame));
    }

    TEST_CASE("a token that is not JSON is never a null") {
        TestEnvironment env(0);
        const dstd::Path path = env.dir() / "tok.pfw";
        const char* const dtypes[] = {"Float64", "Int64",  "UInt64",
                                      "boolean", "string", "object"};
        const char* const tokens[] = {"NaN",  "Infinity", "nan",
                                      "None", "@@",       "nul"};
        for (const char* dtype : dtypes) {
            const dstd::String fields[] = {field_json("x", dtype)};
            for (const char* token : tokens) {
                CAPTURE(dstd::StringView(dtype));
                CAPTURE(dstd::StringView(token));
                dstd::String text = header_line(header_json(1, fields));
                text += "{\"args\":{\"x\":";
                text += token;
                text += "}}\n";
                write_text(path.str(), text);
                CHECK_FALSE(read_table(path.str()).has_value());
            }
        }
        const dstd::String raw_field[] = {
            field_json("x", "object", "\"elem\":\"list\"")};
        dstd::String text = header_line(header_json(1, raw_field));
        text += "{\"args\":{\"x\":NaN}}\n";
        write_text(path.str(), text);
        CHECK_FALSE(read_table(path.str()).has_value());
    }

    TEST_CASE("the string NaN is a string, a float and not an integer") {
        TestEnvironment env(0);
        const dstd::Path path = env.dir() / "nan.pfw";
        const dstd::String ints[] = {field_json("x", "Int64")};
        write_text(path.str(), header_line(header_json(1, ints)) +
                                   "{\"args\":{\"x\":\"NaN\"}}\n");
        CHECK_FALSE(read_table(path.str()).has_value());
        const dstd::String strs[] = {field_json("x", "string")};
        auto s = read_written(path, header_line(header_json(1, strs)) +
                                        "{\"args\":{\"x\":\"NaN\"}}\n");
        CHECK(s.frame.columns[0].null_count() == 0);
        CHECK(s.frame.columns[0].string_at(0) == "NaN");
        const dstd::String floats[] = {field_json("x", "Float64")};
        auto f = read_written(path, header_line(header_json(1, floats)) +
                                        "{\"args\":{\"x\":\"NaN\"}}\n");
        CHECK(f.frame.columns[0].null_count() == 0);
        CHECK(std::isnan(f.frame.columns[0].values<double>()[0]));
    }

    TEST_CASE("the writer's own members decode in parallel to the same frame") {
        TestEnvironment env(0);
        const std::size_t n = 20000;
        dstd::Vector<std::int64_t> a(n);
        dstd::Vector<double> b(n);
        dstd::Vector<dstd::String> owned(n);
        dstd::Vector<dstd::StringView> views(n);
        for (std::size_t i = 0; i < n; ++i) {
            a[i] = static_cast<std::int64_t>(i) * 37 - 1000;
            b[i] = static_cast<double>(i) / 7.0;
            owned[i] = dstd::fmt<"row {}">(i);
        }
        for (std::size_t i = 0; i < n; ++i) views[i] = owned[i];
        DataFrame frame;
        frame.names.push_back(dstd::SharedString("a"));
        frame.columns.push_back(Series::flat(TypeId::Int64, a.data(),
                                             static_cast<std::int64_t>(n)));
        frame.names.push_back(dstd::SharedString("b"));
        frame.columns.push_back(Series::flat(TypeId::Float64, b.data(),
                                             static_cast<std::int64_t>(n)));
        frame.names.push_back(dstd::SharedString("s"));
        frame.columns.push_back(Series::strings(views));
        const dstd::String fields[] = {field_json("a", "int64"),
                                       field_json("b", "float64"),
                                       field_json("s", "object")};
        const dstd::String header = header_json(n, fields);
        const dstd::Path path = env.dir() / "big.pfw.gz";
        WriteOptions opts;
        opts.member_size = 64 * 1024;
        REQUIRE(write_table(frame, path.str(), header, opts));
        auto one = dftu_utils_test::ok(read_table(path.str(), {.parts = 1}));
        auto many = dftu_utils_test::ok(read_table(path.str(), {.parts = 7}));
        CHECK(many.members_in_parallel > 1);
        CHECK_FALSE(many.inflated_in_order);
        CHECK(same_frame(frame, one.frame));
        CHECK(same_frame(frame, many.frame));
    }

    TEST_CASE("a row needs only args and a header may lack index_names") {
        TestEnvironment env(0);
        const dstd::String fields[] = {field_json("x", "int64"),
                                       field_json("y", "Float64")};
        dstd::String args =
            "{\"format\":\"dftu.table\",\"format_version\":1,\"nrows\":2,"
            "\"index\":[],\"future\":{\"k\":1},\"fields\":[" +
            fields[0] + "," + fields[1] + "]}";
        dstd::String text = header_line(args);
        text += "{\"ph\": 3, \"args\": {\"x\": 1, \"y\": null}}\n";
        text += "{\"args\":{\"y\":\"-Infinity\",\"x\":-2}}";
        const dstd::Path path = env.dir() / "tol.pfw";
        auto t = read_written(path, text);
        CHECK(t.frame.num_rows() == 2);
        CHECK(t.frame.columns[0].values<std::int64_t>()[1] == -2);
        CHECK(t.frame.columns[1].is_null(0));
        CHECK(t.frame.columns[1].values<double>()[1] == -INF);
    }

    TEST_CASE("category labels decode as strings, integers or numbers") {
        TestEnvironment env(0);
        const dstd::String fields[] = {
            field_json("cs", "category",
                       "\"categories\":[\"a\",\"b\"],\"ordered\":false"),
            field_json("ci", "category",
                       "\"categories\":[3,4],\"ordered\":true"),
            field_json("cf", "category", "\"categories\":[1.5,2.5]")};
        dstd::String text = header_line(header_json(2, fields));
        text += "{\"args\":{\"cs\":\"b\",\"ci\":3,\"cf\":2.5}}\n";
        text += "{\"args\":{\"cs\":null,\"ci\":4,\"cf\":null}}\n";
        const dstd::Path path = env.dir() / "cat.pfw";
        auto t = read_written(path, text);
        CHECK(t.frame.columns[0].type() == TypeId::String);
        CHECK(t.frame.columns[0].string_at(0) == "b");
        CHECK(t.frame.columns[0].is_null(1));
        CHECK(t.frame.columns[1].type() == TypeId::Int64);
        CHECK(t.frame.columns[1].values<std::int64_t>()[1] == 4);
        CHECK(t.frame.columns[2].type() == TypeId::Float64);
        CHECK(t.frame.columns[2].values<double>()[0] == 2.5);
    }

    TEST_CASE("the reader refuses what it cannot read") {
        TestEnvironment env(0);
        const dstd::String fields[] = {field_json("x", "int64")};
        const dstd::String row1 = "{\"args\":{\"x\":1}}\n";
        struct Case {
            const char* name;
            dstd::String text;
            common::ErrorCode code;
        };
        const dstd::Vector<Case> cases = {
            {"unknown format_version",
             header_line(header_json(1, fields, "2")) + row1,
             common::ErrorCode::Parse},
            {"a higher minor than the engine's",
             header_line(header_json(1, fields, "\"1.1\"")) + row1,
             common::ErrorCode::Parse},
            {"another major",
             header_line(header_json(1, fields, "\"2.0\"")) + row1,
             common::ErrorCode::Parse},
            {"a major below the engine's",
             header_line(header_json(1, fields, "\"0.0\"")) + row1,
             common::ErrorCode::Parse},
            {"a version with no minor",
             header_line(header_json(1, fields, "\"1\"")) + row1,
             common::ErrorCode::Parse},
            {"a malformed version",
             header_line(header_json(1, fields, "\"1.x\"")) + row1,
             common::ErrorCode::Parse},
            {"a version with three parts",
             header_line(header_json(1, fields, "\"1.0.0\"")) + row1,
             common::ErrorCode::Parse},
            {"another format",
             header_line(header_json(1, fields, "1", "other")) + row1,
             common::ErrorCode::Parse},
            {"fewer rows than the header says",
             header_line(header_json(3, fields)) + row1 + row1,
             common::ErrorCode::Parse},
            {"more rows than the header says",
             header_line(header_json(1, fields)) + row1 + row1,
             common::ErrorCode::Parse},
            {"a row that misses a field",
             header_line(header_json(1, fields)) + "{\"args\":{\"y\":1}}\n",
             common::ErrorCode::Parse},
            {"a string in an integer column",
             header_line(header_json(1, fields)) + "{\"args\":{\"x\":\"7\"}}\n",
             common::ErrorCode::Parse},
            {"a float in an integer column",
             header_line(header_json(1, fields)) + "{\"args\":{\"x\":1.5}}\n",
             common::ErrorCode::Parse},
            {"null in a numpy integer column",
             header_line(header_json(1, fields)) + "{\"args\":{\"x\":null}}\n",
             common::ErrorCode::Parse},
            {"a row that is not JSON",
             header_line(header_json(1, fields)) + "{\"args\":\n",
             common::ErrorCode::Parse},
            {"a header that is not a table",
             "{\"ph\":4,\"args\":{\"nope\":1}}\n", common::ErrorCode::Parse},
        };
        for (const Case& c : cases) {
            CAPTURE(dstd::StringView(c.name));
            const dstd::Path path = env.dir() / "bad.pfw";
            auto r = read_written_result(path, c.text);
            REQUIRE_FALSE(r.has_value());
            CHECK(code_of(r.error()) == c.code);
            CHECK_FALSE(r.error().message().empty());
        }
        auto missing = read_table((env.dir() / "missing.pfw").str());
        REQUIRE_FALSE(missing.has_value());
    }

    TEST_CASE("the reader takes the engine's major with a minor not above it") {
        TestEnvironment env(0);
        const dstd::String fields[] = {field_json("x", "int64")};
        const dstd::String row1 = "{\"args\":{\"x\":1}}\n";
        for (const char* version : {"\"1.0\"", "1"}) {
            CAPTURE(dstd::StringView(version));
            const dstd::Path path = env.dir() / "ok.pfw";
            write_text(path.str(),
                       header_line(header_json(1, fields, version)) + row1);
            auto r = read_table(path.str());
            REQUIRE(r.has_value());
            CHECK(r->frame.num_rows() == 1);
        }
    }

    TEST_CASE("blank lines between rows are skipped") {
        TestEnvironment env(0);
        const dstd::String fields[] = {field_json("x", "int64")};
        const dstd::String text = header_line(header_json(2, fields)) +
                                  "{\"args\":{\"x\":1}}\n\n  \n"
                                  "{\"args\":{\"x\":2}}\n\n";
        const dstd::Path path = env.dir() / "blank.pfw";
        auto t = read_written(path, text);
        CHECK(t.frame.num_rows() == 2);
        CHECK(t.frame.columns[0].values<std::int64_t>()[1] == 2);
    }

    TEST_CASE("a value outside the width of its dtype is refused") {
        TestEnvironment env(0);
        const dstd::String small[] = {field_json("x", "int8")};
        dstd::String text =
            header_line(header_json(1, small)) + "{\"args\":{\"x\":200}}\n";
        const dstd::Path path = env.dir() / "w.pfw";
        write_text(path.str(), text);
        CHECK_FALSE(read_table(path.str()).has_value());
        const dstd::String uns[] = {field_json("x", "uint64")};
        text = header_line(header_json(1, uns)) + "{\"args\":{\"x\":-1}}\n";
        write_text(path.str(), text);
        CHECK_FALSE(read_table(path.str()).has_value());
        text = header_line(header_json(1, uns)) +
               "{\"args\":{\"x\":18446744073709551615}}\n";
        auto ok_read = read_written(path, text);
        CHECK(ok_read.frame.columns[0].values<std::uint64_t>()[0] == U64_MAX);
    }

    TEST_CASE("a List column writes each cell as a JSON array") {
        TestEnvironment env(0);
        // [["a", "b"], [], [null, "c"]]
        const dstd::StringView items[] = {"a", "b", "", "c"};
        const std::uint8_t item_valid[1] = {0x0b};
        Series child = Series::strings(items, item_valid);
        const std::int32_t offsets[] = {0, 2, 2, 4};
        Series list = Series::list(offsets, std::move(child));
        const dstd::Path path = env.dir() / "list.pfw";
        CHECK(
            list_cells(path, "tags", std::move(list), 3) ==
            dstd::Vector<dstd::String>{"[\"a\",\"b\"]", "[]", "[null,\"c\"]"});
    }

    TEST_CASE("a List column with NaN and infinite elements is written") {
        TestEnvironment env(0);
        const double items[] = {1.0, std::nan(""), INF, -INF};
        Series child = Series::flat_f64(items, 4);
        const std::int32_t offsets[] = {0, 4};
        Series list = Series::list(offsets, std::move(child));
        const dstd::Path path = env.dir() / "nan_list.pfw";
        CHECK(list_cells(path, "xs", std::move(list), 1) ==
              dstd::Vector<dstd::String>{
                  "[1.0,\"NaN\",\"Infinity\",\"-Infinity\"]"});
    }

    TEST_CASE("a List column with a dictionary child writes its values") {
        TestEnvironment env(0);
        // [["x", "y"], ["x"]], the items dictionary-encoded
        const dstd::StringView items[] = {"x", "y", "x"};
        Series child = Series::strings(items).dictionary_encode();
        REQUIRE(child.encoding() == dataframe::Encoding::Dictionary);
        const std::int32_t offsets[] = {0, 2, 3};
        Series list = Series::list(offsets, std::move(child));
        const dstd::Path path = env.dir() / "dict_list.pfw";
        CHECK(list_cells(path, "tags", std::move(list), 2) ==
              dstd::Vector<dstd::String>{"[\"x\",\"y\"]", "[\"x\"]"});
    }

    TEST_CASE("the writer checks the header against the frame") {
        TestEnvironment env(0);
        auto sample = sample_frame();
        const dstd::Path path = env.dir() / "h.pfw";
        const dstd::String fields[] = {field_json("i64", "Int64")};
        auto few = write_table(sample.frame, path.str(), header_json(6, fields),
                               plain_options());
        REQUIRE_FALSE(few.has_value());
        CHECK(code_of(few.error()) == common::ErrorCode::InvalidArgument);
        auto rows = write_table(sample.frame, path.str(), header_json(5, {}),
                                plain_options());
        REQUIRE_FALSE(rows.has_value());
        CHECK(code_of(rows.error()) == common::ErrorCode::InvalidArgument);
        const dstd::StringView unknown[] = {"nope"};
        WriteOptions bad = plain_options();
        bad.raw_columns = unknown;
        auto raw = write_table(sample.frame, path.str(), sample.header, bad);
        REQUIRE_FALSE(raw.has_value());
        CHECK(code_of(raw.error()) == common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("the writer refuses a dtype the column cannot carry") {
        TestEnvironment env(0);
        auto sample = sample_frame();
        const dstd::Path path = env.dir() / "d.pfw";
        const auto with_dtype = [&](std::size_t at, dstd::StringView dtype,
                                    dstd::StringView extra = {}) {
            dstd::String fields[] = {
                field_json("i64", "Int64"),
                field_json("u64", "UInt64"),
                field_json("f64", "Float64"),
                field_json("b", "boolean"),
                field_json("s", "string"),
                field_json("raw", "object", "\"elem\":\"set\"")};
            static const char* const names[] = {"i64", "u64", "f64",
                                                "b",   "s",   "raw"};
            fields[at] = field_json(names[at], dtype, extra);
            return write_table(sample.frame, path.str(), header_json(6, fields),
                               plain_options());
        };
        CHECK_FALSE(with_dtype(0, "float64").has_value());
        CHECK_FALSE(with_dtype(1, "int64").has_value());
        CHECK_FALSE(with_dtype(2, "Int64").has_value());
        CHECK_FALSE(with_dtype(3, "string").has_value());
        CHECK_FALSE(with_dtype(4, "int64").has_value());
        CHECK_FALSE(with_dtype(5, "string").has_value());
        CHECK_FALSE(with_dtype(4, "object", "\"elem\":\"set\"").has_value());
        CHECK_FALSE(with_dtype(0, "int8").has_value());
        CHECK(with_dtype(0, "Int64").has_value());
        // The i64 column holds a null; a numpy int64 dtype has no nulls.
        auto nulls = with_dtype(0, "int64");
        REQUIRE_FALSE(nulls.has_value());
        CHECK(code_of(nulls.error()) == common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("the writer refuses an empty or multi-line raw cell and header") {
        TestEnvironment env(0);
        const dstd::Path path = env.dir() / "r.pfw";
        const dstd::String fields[] = {
            field_json("raw", "object", "\"elem\":\"list\"")};
        const dstd::StringView bad_cells[] = {"", "[1,\n2]"};
        for (const dstd::StringView cell : bad_cells) {
            const dstd::StringView cells[] = {"[1]", cell};
            DataFrame frame;
            frame.names.push_back(dstd::SharedString("raw"));
            frame.columns.push_back(Series::strings(cells));
            auto r = write_table(frame, path.str(), header_json(2, fields),
                                 plain_options());
            REQUIRE_FALSE(r.has_value());
            CHECK(code_of(r.error()) == common::ErrorCode::InvalidArgument);
        }
        auto sample = sample_frame();
        dstd::String header = sample.header;
        header.insert(header.size() - 1, "\n");
        auto r = write_table(sample.frame, path.str(), header, plain_options());
        REQUIRE_FALSE(r.has_value());
        CHECK(code_of(r.error()) == common::ErrorCode::InvalidArgument);
    }

    TEST_CASE("a list with an elem_dtype reads as a native List of that type") {
        TestEnvironment env(0);
        const dstd::Vector<Row> rows = {dstd::Vector<Item>{1, 2}, dstd::nullopt,
                                        dstd::Vector<Item>{},
                                        dstd::Vector<Item>{Item(), 5}};
        DataFrame frame;
        frame.names.push_back(dstd::SharedString("v"));
        frame.columns.push_back(int32_lists(rows));
        const dstd::Path path = env.dir() / "typed.pfw";
        WriteOptions options;
        options.compress = false;
        dftu_utils_test::ok(write_table(frame, path.str(),
                                        list_header("v", "int32", 4), options));
        const dstd::String text = read_text(path);
        CHECK(text.find("\"elem_dtype\":\"int32\"") != dstd::String::npos);
        auto t = dftu_utils_test::ok(read_table(path.str()));
        const Series& back = t.frame.columns[0];
        REQUIRE(back.type() == TypeId::List);
        CHECK(back.child(0).type() == TypeId::Int32);
        CHECK(back.is_null(1));
        CHECK_FALSE(back.is_null(2));
        CHECK(read_int32_lists(back) == rows);
        CHECK(back.null_count() == 1);
        CHECK(back.child(0).length() == 4);
    }

    TEST_CASE("typed lists decode the same across parts and members") {
        TestEnvironment env(0);
        dstd::Vector<Row> rows;
        for (std::int32_t i = 0; i < 200; ++i) {
            if (i % 7 == 3) {
                rows.emplace_back(dstd::nullopt);
                continue;
            }
            dstd::Vector<Item> items;
            for (std::int32_t j = 0; j < i % 5; ++j)
                items.push_back(j == 2 ? Item() : Item(i * 10 + j));
            rows.emplace_back(std::move(items));
        }
        DataFrame frame;
        frame.names.push_back(dstd::SharedString("v"));
        frame.columns.push_back(int32_lists(rows));
        const dstd::Path path = env.dir() / "many.pfw.gz";
        WriteOptions options;
        options.member_size = 512;
        dftu_utils_test::ok(write_table(
            frame, path.str(), list_header("v", "int32", 200), options));
        for (const std::size_t parts :
             {std::size_t{1}, std::size_t{3}, std::size_t{16}}) {
            ReadOptions read;
            read.parts = parts;
            auto t = dftu_utils_test::ok(read_table(path.str(), read));
            CHECK(read_int32_lists(t.frame.columns[0]) == rows);
        }
    }

    TEST_CASE(
        "string, bool, float and unsigned lists keep their element type") {
        TestEnvironment env(0);
        const dstd::StringView text_items[] = {"a", "", "b\"q"};
        const std::uint8_t text_valid[1] = {0b101};
        const std::int32_t text_offsets[] = {0, 2, 2, 3};
        const std::uint8_t flags[1] = {0b011};
        const bool bool_valid_bits[] = {true, true, false};
        const auto bool_valid = bitmap(bool_valid_bits);
        const std::int32_t bool_offsets[] = {0, 1, 3, 3};
        const float floats[] = {1.5f, -2.0f, 0.25f};
        const std::int32_t float_offsets[] = {0, 3, 3, 3};
        const std::uint8_t bytes[] = {0, 255, 7};
        const std::int32_t byte_offsets[] = {0, 0, 2, 3};
        DataFrame frame;
        frame.names.push_back(dstd::SharedString("s"));
        frame.columns.push_back(Series::list(
            text_offsets, Series::strings(text_items, text_valid)));
        frame.names.push_back(dstd::SharedString("b"));
        frame.columns.push_back(Series::list(
            bool_offsets,
            Series::flat(TypeId::Bool, flags, 3, bool_valid.data())));
        frame.names.push_back(dstd::SharedString("f"));
        frame.columns.push_back(Series::list(
            float_offsets, Series::flat(TypeId::Float32, floats, 3)));
        frame.names.push_back(dstd::SharedString("u"));
        frame.columns.push_back(
            Series::list(byte_offsets, Series::flat(TypeId::Uint8, bytes, 3)));
        const dstd::String fields[] = {
            field_json("s", "object",
                       "\"elem\":\"list\",\"elem_dtype\":\"string\""),
            field_json("b", "object",
                       "\"elem\":\"list\",\"elem_dtype\":\"bool\""),
            field_json("f", "object",
                       "\"elem\":\"list\",\"elem_dtype\":\"float32\""),
            field_json("u", "object",
                       "\"elem\":\"list\",\"elem_dtype\":\"uint8\"")};
        const dstd::Path path = env.dir() / "kinds.pfw";
        WriteOptions options;
        options.compress = false;
        dftu_utils_test::ok(write_table(
            frame, path.str(), header_json(3, fields, "\"1.0\""), options));
        auto t = dftu_utils_test::ok(read_table(path.str()));
        const TypeId want[] = {TypeId::String, TypeId::Bool, TypeId::Float32,
                               TypeId::Uint8};
        for (std::size_t c = 0; c < 4; ++c) {
            CAPTURE(c);
            REQUIRE(t.frame.columns[c].type() == TypeId::List);
            CHECK(t.frame.columns[c].child(0).type() == want[c]);
            CHECK(t.frame.columns[c].length() == 3);
        }
        const Series text = t.frame.columns[0].child(0).materialize();
        CHECK(text.string_at(0) == "a");
        CHECK(text.is_null(1));
        CHECK(text.string_at(2) == "b\"q");
        const Series b = t.frame.columns[1].child(0).materialize();
        CHECK(b.is_null(2));
        CHECK((b.values<std::uint8_t>()[0] & 0b011) == 0b011);
        const Series f = t.frame.columns[2].child(0).materialize();
        CHECK(f.values<float>()[1] == -2.0f);
        const Series u = t.frame.columns[3].child(0).materialize();
        CHECK(u.values<std::uint8_t>()[1] == 255);
    }

    TEST_CASE("a list field with no elem_dtype still reads as JSON text") {
        TestEnvironment env(0);
        const dstd::String fields[] = {
            field_json("v", "object", "\"elem\":\"list\"")};
        const dstd::Path path = env.dir() / "old.pfw";
        auto t =
            read_written(path, header_line(header_json(2, fields, "\"1.0\"")) +
                                   "{\"args\":{\"v\":[1,2]}}\n"
                                   "{\"args\":{\"v\":null}}\n");
        REQUIRE(t.frame.columns[0].type() == TypeId::String);
        CHECK(t.frame.columns[0].string_at(0) == "[1,2]");
        CHECK(t.frame.columns[0].is_null(1));
    }

    TEST_CASE("the reader refuses a typed list cell that does not fit") {
        TestEnvironment env(0);
        const dstd::Path path = env.dir() / "bad.pfw";
        const auto read_cell = [&](dstd::StringView dtype,
                                   dstd::StringView cell) {
            dstd::String text = header_line(list_header("v", dtype, 1));
            text += "{\"args\":{\"v\":";
            text += cell;
            text += "}}\n";
            write_text(path.str(), text);
            return read_table(path.str());
        };
        const struct {
            const char* dtype;
            const char* cell;
            bool reads;
        } cases[] = {
            {"int8", "[1,2]", true},
            {"int8", "[200]", false},
            {"int8", "[\"1\"]", false},
            {"int8", "[1.5]", false},
            {"int8", "7", false},
            {"string", "[1]", false},
            {"bool", "[0]", false},
            {"uint8", "[-1]", false},
            {"int8", "[[1]]", false},
            {"float16", "[65504,\"NaN\",\"-Infinity\"]", true},
            {"float16", "[65520]", false},
            {"decimal128(5, 2)", "[\"-123.45\",\"1.5\",\"7\"]", true},
            {"decimal128(39, 2)", "[\"1\"]", false},
            {"timestamp[ns, tz=]", "[1]", false},
            {"timestamp[ps]", "[1]", false},
            {"date32", "[19000]", true},
            {"date32", "[3000000000]", false},
        };
        for (const auto& c : cases) {
            CAPTURE(dstd::StringView(c.dtype));
            CAPTURE(dstd::StringView(c.cell));
            CHECK(read_cell(c.dtype, c.cell).has_value() == c.reads);
        }
        const char* bad_decimals[] = {"[\"1234.5\"]", "[\"1.234\"]", "[1.5]",
                                      "[\"1e3\"]", "[\"-\"]"};
        for (const char* cell : bad_decimals) {
            CAPTURE(dstd::StringView(cell));
            CHECK_FALSE(read_cell("decimal128(5, 2)", cell).has_value());
        }
        auto unknown = read_cell("decimal", "[1]");
        REQUIRE_FALSE(unknown.has_value());
        CHECK(code_of(unknown.error()) == common::ErrorCode::Parse);
    }

    TEST_CASE(
        "a malformed list cell is an error that names the row and field") {
        TestEnvironment env(0);
        const dstd::Path path = env.dir() / "malformed.pfw";
        const struct {
            const char* dtype;
            const char* cell;
        } bad[] = {{"int32", "[1 2]"},          {"int32", "[1]junk"},
                   {"int32", "[1,2"},           {"uint64", "[01]"},
                   {"int32", "[01]"},           {"float32", "[3.5e38]"},
                   {"float64", "[1e999]"},      {"float64", "[\"nan\"]"},
                   {"string", "[\"a\" \"b\"]"}, {"bool", "[true false]"}};
        for (const auto& c : bad) {
            CAPTURE(dstd::StringView(c.cell));
            dstd::String text = header_line(list_header("v", c.dtype, 2));
            text += "{\"args\":{\"v\":[]}}\n{\"args\":{\"v\":";
            text += c.cell;
            text += "}}\n";
            auto r = read_written_result(path, text);
            REQUIRE_FALSE(r.has_value());
            CHECK(code_of(r.error()) == common::ErrorCode::Parse);
            const dstd::StringView why(r.error().c_str());
            CHECK(why.find("row 1") != dstd::StringView::npos);
            CHECK(why.find("v") != dstd::StringView::npos);
        }
        dstd::String ok = header_line(list_header("v", "uint64", 1));
        ok += "{\"args\":{\"v\":[0,10]}}\n";
        write_text(path.str(), ok);
        CHECK(read_table(path.str()).has_value());
    }

    TEST_CASE(
        "an elem_dtype that is present must be a valid list element name") {
        TestEnvironment env(0);
        const dstd::Path path = env.dir() / "inv.pfw";
        const char* values[] = {"34", "null", "\"\"", "\"int33\"", "true"};
        for (const char* value : values) {
            CAPTURE(dstd::StringView(value));
            const dstd::String fields[] = {field_json(
                "v", "object",
                dstd::fmt<"\"elem\":\"list\",\"elem_dtype\":{}">(value))};
            auto r = read_written_result(
                path, header_line(header_json(1, fields, "\"1.0\"")) +
                          "{\"args\":{\"v\":[1]}}\n");
            REQUIRE_FALSE(r.has_value());
            CHECK(code_of(r.error()) == common::ErrorCode::Parse);
            CHECK(dstd::StringView(r.error().c_str()).find("elem_dtype") !=
                  dstd::StringView::npos);
        }
        const dstd::String not_list[] = {
            field_json("v", "int64", "\"elem_dtype\":\"int32\""),
            field_json("v", "object",
                       "\"elem\":\"set\",\"elem_dtype\":\"int32\"")};
        for (const dstd::String& field : not_list) {
            const dstd::String fields[] = {field};
            write_text(path.str(),
                       header_line(header_json(1, fields, "\"1.0\"")) +
                           "{\"args\":{\"v\":[1]}}\n");
            auto r = read_table(path.str());
            REQUIRE_FALSE(r.has_value());
            CHECK(dstd::StringView(r.error().c_str()).find("not a list") !=
                  dstd::StringView::npos);
        }
    }

    TEST_CASE("the writer refuses a list that is not of the header's element") {
        TestEnvironment env(0);
        const dstd::Vector<Row> rows = {dstd::Vector<Item>{1}};
        DataFrame frame;
        frame.names.push_back(dstd::SharedString("v"));
        frame.columns.push_back(int32_lists(rows));
        const dstd::Path path = env.dir() / "m.pfw";
        WriteOptions options;
        options.compress = false;
        CHECK(write_table(frame, path.str(), list_header("v", "int32", 1),
                          options)
                  .has_value());
        auto wide = write_table(frame, path.str(), list_header("v", "int64", 1),
                                options);
        REQUIRE_FALSE(wide.has_value());
        CHECK(code_of(wide.error()) == common::ErrorCode::InvalidArgument);
        DataFrame flat;
        flat.names.push_back(dstd::SharedString("v"));
        flat.columns.push_back(Series::flat(TypeId::Int32, nullptr, 0));
        CHECK_FALSE(
            write_table(flat, path.str(), list_header("v", "int32", 0), options)
                .has_value());
    }

    TEST_CASE("parts with another elem_dtype do not merge") {
        json::Document doc;
        const auto parse = [&](dstd::StringView elem_dtype) {
            const dstd::String text = list_header("v", elem_dtype, 1);
            auto root = doc.parse(text);
            REQUIRE(root.has_value());
            auto h = detail::parse_header(*root);
            REQUIRE(h.has_value());
            return std::move(*h);
        };
        const auto a = parse("int32");
        const auto b = parse("int32");
        const auto c = parse("int64");
        CHECK_FALSE(detail::disagreement(a, b).has_value());
        const auto why = detail::disagreement(a, c);
        REQUIRE(why.has_value());
        CHECK(why->find("elem_dtype") != dstd::String::npos);
        CHECK(a.fields[0].kind == detail::Kind::List);
        CHECK(a.fields[0].elem_kind == detail::Kind::Int);
        CHECK(a.fields[0].bits == 32);
    }
}
