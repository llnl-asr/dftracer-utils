// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/files.h>
#include <dftracer/utils/artifact/piece_decoder.h>
#include <dftracer/utils/artifact/piece_encoder.h>
#include <dftracer/utils/artifact/table_source.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dstd/little_endian.h>

using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::File;
using artifact::Kind;
using artifact::Writer;
using dataframe::Encoding;

namespace {

void check_round_trip(const dstd::Path& path, const DataFrame& frame) {
    save(path, "t", frame);
    auto got = load(path, "t");
    INFO((got ? dstd::String() : dstd::String(got.error().message())));
    REQUIRE(got.has_value());
    CHECK(same_frame(*got, frame));
}

Series ints(std::int64_t rows, std::int64_t first = 0) {
    dstd::Vector<std::int64_t> v;
    for (std::int64_t i = 0; i < rows; ++i) v.push_back(first + i);
    return Series::flat_i64(v.data(), rows);
}

DataFrame one_column(Series column) {
    DataFrame out;
    out.names.emplace_back("c");
    out.columns.push_back(std::move(column));
    return out;
}

}  // namespace

TEST_CASE("a table comes back with every type and every shape of values") {
    ScopedTestDir dir("artifact_types");
    Random random(1);
    for (const Shape shape :
         {Shape::Mixed, Shape::Few, Shape::Constant, Shape::Rising})
        for (const unsigned nulls : {0U, 30U, 100U})
            for (const std::int64_t rows : {0, 1, 9, 1000}) {
                CAPTURE(static_cast<int>(shape));
                CAPTURE(nulls);
                CAPTURE(rows);
                check_round_trip(
                    dir.file("t.dfa"),
                    make_frame(random, flat_types(), rows, nulls, shape));
            }
}

TEST_CASE("random nested tables come back equal") {
    ScopedTestDir dir("artifact_nested");
    Random random(2);
    for (int n = 0; n < 150; ++n) {
        CAPTURE(n);
        dstd::Vector<DataType> types;
        for (std::uint64_t i = below(random, 4) + 1; i > 0; --i)
            types.push_back(random_type(random, 4));
        const std::int64_t rows[] = {0, 1, 7, 8, 200};
        const unsigned nulls[] = {0, 20, 100};
        check_round_trip(dir.file("t.dfa"),
                         make_frame(random, types, rows[below(random, 5)],
                                    nulls[below(random, 3)],
                                    static_cast<Shape>(below(random, 4))));
    }
}

TEST_CASE("a table of many parts keeps the order of its rows") {
    ScopedTestDir dir("artifact_parts");
    Random random(3);
    DataType list = dataframe::list_of(dataframe::scalar(TypeId::Int32), "");
    DataFrame frame = make_frame(
        random,
        {dataframe::scalar(TypeId::Int64), dataframe::scalar(TypeId::String),
         list, dataframe::scalar(TypeId::Bool)},
        100'000, 5, Shape::Rising);
    check_round_trip(dir.file("t.dfa"), frame);

    SUBCASE("also when the plan has a budget smaller than a part") {
        auto plan = plan_of(dir.file("t.dfa"), "t");
        REQUIRE(plan.has_value());
        auto got = collect(plan->memory_budget(1));
        REQUIRE(got.has_value());
        CHECK(same_frame(*got, frame));
    }
    SUBCASE("the scan stays inside its budget") {
        constexpr std::uint64_t BUDGET = 6 << 20;
        auto plan = plan_of(dir.file("t.dfa"), "t");
        REQUIRE(plan.has_value());
        artifact::detail::reset_scan_bytes_for_test();
        auto got = collect(plan->memory_budget(BUDGET));
        REQUIRE(got.has_value());
        CHECK(artifact::detail::peak_scan_bytes_for_test() <= BUDGET);
        CHECK(artifact::detail::peak_scan_bytes_for_test() > 0);
    }
    SUBCASE("head reads only the first parts") {
        auto plan = plan_of(dir.file("t.dfa"), "t");
        REQUIRE(plan.has_value());
        artifact::detail::reset_scan_bytes_for_test();
        auto all = collect(*plan);
        const std::uint64_t whole =
            artifact::detail::peak_scan_bytes_for_test();
        artifact::detail::reset_scan_bytes_for_test();
        auto got = collect(plan->head(10));
        REQUIRE(got.has_value());
        CHECK(same_frame(*got, frame.slice(0, 10)));
        CHECK(artifact::detail::peak_scan_bytes_for_test() < whole / 3);
    }
    SUBCASE("selected columns come in the order of the plan") {
        auto plan = plan_of(dir.file("t.dfa"), "t");
        REQUIRE(plan.has_value());
        auto got = collect(plan->select({"c3", "c1"}));
        REQUIRE(got.has_value());
        const dstd::Vector<dstd::String> names{"c3", "c1"};
        auto want = frame.select(names);
        REQUIRE(want.has_value());
        CHECK(same_frame(*got, *want));
    }
}

TEST_CASE("cells that are larger than a part and a block come back") {
    ScopedTestDir dir("artifact_large_cells");
    Random random(4);
    dstd::Vector<dstd::String> cells;
    for (const std::size_t size : {std::size_t{0}, std::size_t{5} << 20,
                                   std::size_t{70} << 20, std::size_t{3}}) {
        dstd::String cell(size, 'x');
        for (std::size_t i = 0; i < size; i += 4096)
            cell[i] = static_cast<char>('a' + below(random, 26));
        cells.push_back(std::move(cell));
    }
    check_round_trip(
        dir.file("t.dfa"),
        one_column(Series::strings(dstd::Span<const dstd::String>(cells))));
}

TEST_CASE("a table of many small columns comes back") {
    ScopedTestDir dir("artifact_wide");
    Random random(5);
    dstd::Vector<DataType> types;
    for (int i = 0; i < 600; ++i)
        types.push_back(flat_types()[static_cast<std::size_t>(i) % 34]);
    check_round_trip(dir.file("t.dfa"),
                     make_frame(random, types, 85, 40, Shape::Few));
}

TEST_CASE("the row index comes back") {
    ScopedTestDir dir("artifact_index");
    DataFrame frame;
    for (const char* name : {"a", "b", "c"}) {
        frame.names.emplace_back(name);
        frame.columns.push_back(ints(20));
    }
    const dstd::Vector<dstd::StringView> in_order{"a", "c"};
    auto indexed = frame.with_index(in_order);
    REQUIRE(indexed.has_value());
    check_round_trip(dir.file("t.dfa"), *indexed);

    SUBCASE("and one in another order than the columns is refused") {
        const dstd::Vector<dstd::StringView> turned{"c", "a"};
        auto other = frame.with_index(turned);
        REQUIRE(other.has_value());
        auto writer = Writer::open(dir.file("t.dfa"));
        REQUIRE(writer.has_value());
        const auto added = writer->add_table("u", *other);
        REQUIRE(!added.has_value());
        CHECK(added.error().is(dstd::Condition::InvalidArgument));
    }
}

TEST_CASE("a frame that is not whole is refused") {
    ScopedTestDir dir("artifact_not_whole");
    auto writer = Writer::open(dir.file("t.dfa"));
    REQUIRE(writer.has_value());
    DataFrame uneven = one_column(ints(3));
    uneven.names.emplace_back("d");
    uneven.columns.push_back(ints(2));
    const DataFrame hollow = one_column(Series{});
    DataFrame unnamed = one_column(ints(3));
    unnamed.names.clear();
    DataFrame renamed = one_column(ints(3));
    renamed.names.emplace_back("d");
    for (const DataFrame* frame : std::initializer_list<const DataFrame*>{
             &uneven, &hollow, &unnamed, &renamed}) {
        const auto added = writer->add_table("t", *frame);
        REQUIRE(!added.has_value());
        CHECK(added.error().is(dstd::Condition::InvalidArgument));
    }
}

TEST_CASE("columns of every layout in memory are read") {
    ScopedTestDir dir("artifact_layouts");
    Random random(6);
    const DataFrame base =
        make_frame(random, flat_types(), 400, 20, Shape::Few);
    dstd::Vector<std::int64_t> rows;
    for (int i = 0; i < 300; ++i)
        rows.push_back(static_cast<std::int64_t>(below(random, 400)));
    check_round_trip(dir.file("t.dfa"), base.take(rows));
    check_round_trip(dir.file("t.dfa"), base.slice(13, 200));
    DataFrame coded = one_column(base.columns[12].dictionary_encode());
    check_round_trip(dir.file("t.dfa"), coded);
}

TEST_CASE("columns of every encoding in memory are read") {
    ScopedTestDir dir("artifact_encodings");
    const dstd::Path path = dir.file("t.dfa");
    Random random(16);
    constexpr std::int64_t ROWS = 20'000;
    for (const DataType& type : flat_types())
        for (const unsigned nulls : {0U, 30U}) {
            CAPTURE(static_cast<int>(type.id));
            CAPTURE(nulls);
            const Series flat =
                make_column(random, type, ROWS, nulls, Shape::Few);
            const auto check = [&](Series column, Encoding encoding) {
                CAPTURE(static_cast<int>(encoding));
                REQUIRE(column.encoding() == encoding);
                check_round_trip(path, one_column(std::move(column)));
            };
            dstd::Vector<dstd::SharedPtr<dftu_series>> parts;
            for (std::int64_t at = 0; at < ROWS; at += 7'000)
                parts.push_back(adopt_series(flat.slice(at, 7'000).release()));
            check(Series{dataframe::make_chunked(std::move(parts))},
                  Encoding::Chunked);
            Series one = make_column(random, type, 1, 0, Shape::Few);
            one.handle()->encoding = Encoding::Constant;
            one.handle()->length = ROWS;
            if (nulls != 0) {
                one.handle()->validity = flat.handle()->validity;
                one.handle()->null_count = flat.null_count();
            }
            check(std::move(one), Encoding::Constant);
            if (nulls != 0) check(flat.drop_nulls(), Encoding::Selection);
        }
    // Parts of two encodings join to a column of views.
    for (const TypeId id : {TypeId::String, TypeId::LargeString}) {
        const Series flat =
            make_column(random, dataframe::scalar(id), ROWS, 20, Shape::Mixed);
        const Series coded = flat.dictionary_encode();
        const dstd::Vector<const Series*> parts{&coded, &flat};
        auto views = dataframe::concat_columns(parts);
        REQUIRE(views.has_value());
        REQUIRE(views->encoding() == Encoding::View);
        check_round_trip(path, one_column(std::move(*views)));
    }
}

TEST_CASE("the cuts of a table do not depend on how its rows come") {
    ScopedTestDir dir("artifact_small_frames");
    Random random(17);
    const DataFrame frame = make_frame(
        random,
        {dataframe::scalar(TypeId::Int64), dataframe::scalar(TypeId::String)},
        20'000, 10, Shape::Few);
    dataframe::LazyFrame plan = frame.slice(0, 137).lazy();
    for (std::int64_t at = 137; at < frame.num_rows(); at += 137)
        plan = plan.concat(frame.slice(at, 137).lazy());
    auto writer = Writer::open(dir.file("a.dfa"));
    REQUIRE(writer.has_value());
    REQUIRE(writer->add_table("many", plan).has_value());
    REQUIRE(writer->add_table("one", frame).has_value());
    REQUIRE(writer->commit().has_value());
    CHECK(same_frame(*load(dir.file("a.dfa"), "many"), frame));
    const auto file = File::open(dir.file("a.dfa"));
    REQUIRE(file.has_value());
    CHECK(file->items()[0].size == file->items()[1].size);
}

TEST_CASE("wide cells of a dictionary are cut before they are copied") {
    ScopedTestDir dir("artifact_wide_dictionary");
    dstd::Vector<dstd::String> cells;
    for (int i = 0; i < 30'000; ++i)
        cells.emplace_back(dstd::String(10'000, i % 2 != 0 ? 'a' : 'b'));
    const DataFrame frame =
        one_column(Series::strings(dstd::Span<const dstd::String>(cells))
                       .dictionary_encode());
    cells = {};
    const Series& column = frame.columns[0];
    CHECK(artifact::detail::plain_bytes(column, 5, 1000) == 1000 * 10'004);
    check_round_trip(dir.file("t.dfa"), frame);
}

TEST_CASE("columns may share a name or have none") {
    ScopedTestDir dir("artifact_names");
    DataFrame frame;
    for (const char* name : {"a", "", "a", ""}) {
        frame.names.emplace_back(name);
        frame.columns.push_back(
            ints(20, static_cast<std::int64_t>(frame.columns.size()) * 100));
    }
    check_round_trip(dir.file("t.dfa"), frame);
}

TEST_CASE("special numbers come back bit for bit") {
    ScopedTestDir dir("artifact_special");
    const auto check = [&]<class Bits>(TypeId id, dstd::Vector<Bits> values) {
        for (const Bits one : values) {
            // One value alone is a constant, and must not stand for another
            // that is equal to it.
            for (const Bits other : {one, values[0], values[1]}) {
                const dstd::Vector<Bits> column{one, one, other, one};
                check_round_trip(dir.file("t.dfa"), one_column(Series::flat(
                                                        id, column.data(), 4)));
            }
        }
        check_round_trip(
            dir.file("t.dfa"),
            one_column(Series::flat(id, values.data(),
                                    static_cast<std::int64_t>(values.size()))));
    };
    // 0, -0, the infinities, a quiet NaN, one with a payload and a signaling
    // one, and the smallest number.
    check(TypeId::Float64, dstd::Vector<std::uint64_t>{
                               0, 0x8000000000000000U, 0x7ff0000000000000U,
                               0xfff0000000000000U, 0x7ff8000000000000U,
                               0xfff8000000001234U, 0x7ff0000000000001U, 1});
    check(TypeId::Float32, dstd::Vector<std::uint32_t>{
                               0, 0x80000000U, 0x7f800000U, 0xff800000U,
                               0x7fc00000U, 0xffc01234U, 0x7f800001U, 1});
    check(TypeId::Float16,
          dstd::Vector<std::uint16_t>{0, 0x8000U, 0x7c00U, 0xfc00U, 0x7e00U,
                                      0xfe12U, 0x7c01U, 1});
}

TEST_CASE("dictionaries of every code width come back") {
    ScopedTestDir dir("artifact_dictionaries");
    Random random(24);
    const dstd::Path path = dir.file("t.dfa");
    for (const TypeId id : {TypeId::String, TypeId::LargeString}) {
        CAPTURE(static_cast<int>(id));
        const DataType type = dataframe::scalar(id);
        // The writer makes codes of 1 and 2 bytes.
        for (const std::uint64_t entries : {200, 300}) {
            dstd::Vector<dstd::String> cells;
            for (int i = 0; i < 16'384; ++i)
                cells.push_back(dstd::fmt<"/a/path/of/some/length/{}">(
                    below(random, entries)));
            Series text =
                Series::strings(dstd::Span<const dstd::String>(cells)).cast(id);
            REQUIRE(text.valid());
            const Field field{"c", type, true};
            const auto encoded = artifact::detail::encode_column(field, text);
            REQUIRE(encoded.has_value());
            CHECK(encoded->pieces[0].encoding ==
                  artifact::detail::PieceEncoding::Dictionary);
            check_round_trip(path, one_column(std::move(text)));
        }
        // A part of another writer can have more rows, and codes of 4 bytes.
        constexpr std::uint32_t ENTRIES = 70'000;
        const std::size_t width = id == TypeId::String ? 4 : 8;
        dstd::Vector<dstd::String> cells;
        Bytes piece;
        dstd::append_u32_le(piece, ENTRIES);
        dstd::append_u32_le(piece, 4);
        const std::size_t head = piece.size();
        piece.resize(head + ENTRIES * width);
        for (std::uint32_t i = 0; i < ENTRIES; ++i) {
            cells.push_back(dstd::to_string(i));
            // Split bytes: the low bytes of all lengths come first.
            piece[head + i] = static_cast<std::uint8_t>(cells.back().size());
        }
        for (const dstd::String& cell : cells)
            piece.insert(piece.end(), cell.begin(), cell.end());
        for (int byte = 0; byte < 4; ++byte)
            for (std::uint32_t i = 0; i < ENTRIES; ++i)
                piece.push_back(static_cast<std::uint8_t>(i >> (8 * byte)));
        RawTable raw;
        raw.directory.add_node(Field{"c", type, true}, false);
        raw.directory.parts.push_back(ENTRIES);
        raw.piece(ENTRIES, 0, 6, piece);
        write_bytes(path, raw.file());
        const auto got = load(path, "t");
        REQUIRE(got.has_value());
        const auto want =
            Series::strings(dstd::Span<const dstd::String>(cells)).cast(id);
        REQUIRE(want.valid());
        CHECK(same_frame(*got, one_column(want.share())));
    }
}

TEST_CASE("the memory of a column is known before it is read") {
    Random random(18);
    for (const DataType& type : flat_types())
        for (const Shape shape : {Shape::Mixed, Shape::Constant})
            for (const unsigned nulls : {0U, 40U, 100U})
                for (const std::int64_t rows : {8, 61, 640}) {
                    CAPTURE(static_cast<int>(type.id));
                    CAPTURE(static_cast<int>(shape));
                    CAPTURE(nulls);
                    CAPTURE(rows);
                    const Series column =
                        make_column(random, type, rows, nulls, shape);
                    const auto encoded = artifact::detail::encode_column(
                        Field{"c", type, true}, column);
                    REQUIRE(encoded.has_value());
                    const auto& piece = encoded->pieces[0];
                    if (piece.encoding ==
                        artifact::detail::PieceEncoding::Dictionary)
                        continue;
                    artifact::detail::PieceRecord record;
                    record.values = piece.values;
                    record.nulls = piece.nulls;
                    record.encoding =
                        static_cast<std::uint16_t>(piece.encoding);
                    record.size = piece.size;
                    // The column as the reader makes it: null cells have no
                    // bytes of text.
                    const dftu_series& s = *column.handle();
                    std::uint64_t want = s.validity.size() + s.offsets.size();
                    if (s.offsets.size() == 0) want += s.data.size();
                    for (std::int64_t i = 0; s.offsets.size() != 0 && i < rows;
                         ++i)
                        if (!column.is_null(i))
                            want += static_cast<std::uint64_t>(
                                offset_at(s, i + 1) - offset_at(s, i));
                    CHECK(artifact::detail::memory_bytes(type, record) == want);
                }
}

TEST_CASE("a plan is written as its rows come") {
    ScopedTestDir dir("artifact_plan");
    Random random(7);
    const DataFrame frame = make_frame(
        random,
        {dataframe::scalar(TypeId::Int64), dataframe::scalar(TypeId::String)},
        70'000, 10, Shape::Rising);
    save(dir.file("a.dfa"), "t", frame);
    auto plan = plan_of(dir.file("a.dfa"), "t");
    REQUIRE(plan.has_value());

    const auto write = [&](const dataframe::LazyFrame& rows) {
        auto writer = Writer::open(dir.file("b.dfa"));
        require_ok(writer, "open");
        dstd::Result<void> added = writer->add_table("t", rows);
        if (!added) return added;
        return writer->commit();
    };
    REQUIRE(write(*plan).has_value());
    auto got = load(dir.file("b.dfa"), "t");
    REQUIRE(got.has_value());
    CHECK(same_frame(*got, frame));

    // A filter that drops every row leaves the columns and their types.
    REQUIRE(write(plan->filter(dataframe::expr_cmp(dataframe::CmpOp::Lt,
                                                   dataframe::expr_col(0),
                                                   dataframe::i64(-5))))
                .has_value());
    got = load(dir.file("b.dfa"), "t");
    REQUIRE(got.has_value());
    CHECK(same_frame(*got, frame.slice(0, 0)));
}

TEST_CASE("a column declared never null comes back so") {
    ScopedTestDir dir("artifact_never_null");
    RawTable raw;
    raw.directory.add_node(Field{"c", dataframe::scalar(TypeId::Int8), false},
                           false);
    raw.directory.mark(0, artifact::detail::NODE_NEVER_NULL);
    raw.directory.parts.push_back(3);
    raw.piece(3, 0, 1, {1, 2, 3});
    write_bytes(dir.file("a.dfa"), raw.file());
    auto plan = plan_of(dir.file("a.dfa"), "t");
    REQUIRE(plan.has_value());
    REQUIRE(plan->output_schema().fields.size() == 1);
    CHECK(!plan->output_schema().fields[0].nullable);

    auto writer = Writer::open(dir.file("b.dfa"));
    REQUIRE(writer.has_value());
    REQUIRE(writer->add_table("t", *plan).has_value());
    REQUIRE(writer->commit().has_value());
    auto copy = plan_of(dir.file("b.dfa"), "t");
    REQUIRE(copy.has_value());
    CHECK(!copy->output_schema().fields[0].nullable);
}

TEST_CASE("the rows of a table with no columns are kept") {
    ScopedTestDir dir("artifact_no_columns");
    const dstd::Path one = dir.file("one.dfa");
    const dstd::Path two = dir.file("two.dfa");
    RawTable raw;
    raw.directory.parts = {16'384, 9, 16'384};
    write_bytes(one, raw.file(0));
    constexpr std::int64_t ROWS = 32'777;
    const auto rows_in = [](const dstd::Path& path, dstd::StringView name) {
        const auto plan = plan_of(path, name);
        require_ok(plan, "plan_of");
        const auto got =
            collect(plan->with_column("one", dataframe::expr_lit(1.0)));
        require_ok(got, "collect");
        return got->num_rows();
    };
    CHECK(rows_in(one, "t") == ROWS);
    {
        auto writer = Writer::open(two);
        REQUIRE(writer.has_value());
        REQUIRE(writer->add_table("copy", *plan_of(one, "t")).has_value());
        // A frame knows its rows by its columns alone.
        REQUIRE(writer->add_table("empty", DataFrame{}).has_value());
        REQUIRE(writer->add_table("full", one_column(ints(5))).has_value());
        REQUIRE(writer->commit().has_value());
        writer = Writer::open(two);
        REQUIRE(writer.has_value());
        // The engine cannot tell this from a plan that names its columns
        // when it runs, so it is an error and no table without its rows.
        const auto none =
            plan_of(two, "full")->select(dstd::Vector<dstd::String>{});
        CHECK(!writer->add_table("none", none).has_value());
    }
    const auto file = File::open(two);
    REQUIRE(file.has_value());
    CHECK(file->items()[0].rows == ROWS);
    CHECK(file->items()[0].columns == 0);
    CHECK(rows_in(two, "copy") == ROWS);
    CHECK(rows_in(two, "empty") == 0);
}

TEST_CASE("a type that no reader takes is refused by the writer") {
    ScopedTestDir dir("artifact_bad_types");
    const dstd::Path path = dir.file("a.dfa");
    Random random(8);
    const auto timed = [](TypeId id, TimeUnit unit) {
        return dataframe::scalar(id).set_time_unit(unit);
    };
    const auto decimal = [](TypeId id, std::int32_t precision,
                            std::int32_t scale) {
        return dataframe::scalar(id).set_decimal(precision, scale);
    };
    auto writer = Writer::open(path);
    REQUIRE(writer.has_value());
    int refused = 0;
    for (const DataType& type :
         {timed(TypeId::Time32, TimeUnit::Micro),
          timed(TypeId::Time32, TimeUnit::Nano),
          timed(TypeId::Time64, TimeUnit::Second),
          timed(TypeId::Time64, TimeUnit::Milli),
          decimal(TypeId::Decimal128, 0, 0), decimal(TypeId::Decimal128, 39, 0),
          decimal(TypeId::Decimal128, 5, 39),
          decimal(TypeId::Decimal128, 5, -39),
          decimal(TypeId::Decimal256, 77, 0),
          decimal(TypeId::Decimal256, 5, 77)}) {
        CAPTURE(refused);
        const DataFrame frame =
            one_column(make_column(random, type, 5, 0, Shape::Few));
        const auto added = writer->add_table("t", frame);
        REQUIRE(!added.has_value());
        CHECK(added.error().is(dstd::Condition::InvalidArgument));
        ++refused;
    }
    for (const DataType& type : {decimal(TypeId::Decimal128, 38, -38),
                                 decimal(TypeId::Decimal256, 76, 76)}) {
        const DataFrame frame =
            one_column(make_column(random, type, 5, 0, Shape::Few));
        check_round_trip(dir.file("b.dfa"), frame);
    }
}

TEST_CASE("values of no bytes are cut and lie in lists") {
    ScopedTestDir dir("artifact_no_bytes");
    Random random(9);
    const DataType empty =
        dataframe::scalar(TypeId::FixedSizeBinary).set_fixed_size(0);
    const DataType list = dataframe::list_of(empty, "item");
    for (const unsigned nulls : {0U, 30U}) {
        const DataFrame frame =
            make_frame(random, {empty, list}, 40'000, nulls, Shape::Few);
        check_round_trip(dir.file("t.dfa"), frame);
    }
}
