// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/files.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/prune.h>
#include <dftracer/utils/artifact/table_source.h>
#include <dftracer/utils/artifact/value_filter.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/store/crc.h>

#include <limits>
#include <numeric>

using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::detail::IoCounters;
using dataframe::CmpOp;
using dataframe::Expr;
using dataframe::expr_col;
using dataframe::LogicalOp;
using dataframe::Scalar;

namespace {

constexpr std::int64_t PART = 16'384;

/// What @p run reads, in reads and bytes.
template <class F>
IoCounters reads_of(F run) {
    const IoCounters before = artifact::detail::io_counters();
    run();
    IoCounters after = artifact::detail::io_counters();
    after.reads -= before.reads;
    after.bytes_read -= before.bytes_read;
    return after;
}

/// An id with no order, as a trace has.
dstd::String id_of(std::int64_t row) {
    return dstd::fmt<"{}">(static_cast<std::uint64_t>(row) *
                           dstd::hash::GOLDEN_RATIO);
}

/// Rows with a text id, an integer id with no order, a rising time and a text
/// of few values.
DataFrame events(std::int64_t rows) {
    dstd::Vector<dstd::String> ids;
    dstd::Vector<std::int64_t> numbers;
    dstd::Vector<std::int64_t> times;
    dstd::Vector<dstd::String> names;
    for (std::int64_t i = 0; i < rows; ++i) {
        ids.push_back(id_of(i));
        numbers.push_back(
            static_cast<std::int64_t>(dstd::hash::value_hash_int64(i)));
        times.push_back(1'000'000 + i * 10);
        names.push_back(i % 3 == 0 ? "read" : "write");
    }
    DataFrame out;
    for (const dstd::StringView name : {"id", "number", "ts", "name"})
        out.names.emplace_back(name);
    out.columns.push_back(Series::strings(ids));
    out.columns.push_back(Series::flat_i64(numbers.data(), rows));
    out.columns.push_back(Series::flat_i64(times.data(), rows));
    out.columns.push_back(Series::strings(names));
    return out;
}

DataFrame rows_of(const dataframe::LazyFrame& plan) {
    auto got = collect(plan);
    require_ok(got, "collect");
    return std::move(*got);
}

}  // namespace

TEST_CASE("the search for one value reads one part") {
    ScopedTestDir dir("artifact_search");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::int64_t PARTS = 40;
    constexpr std::int64_t ROWS = PARTS * PART;
    const DataFrame frame = events(ROWS);
    save(path, "t", frame);
    const std::uint64_t file_bytes = read_bytes(path).size();
    const auto trusted = plan_of(path, "t", true);
    const auto untrusted = plan_of(path, "t");
    REQUIRE((trusted.has_value() && untrusted.has_value()));
    const std::int64_t row = 17 * PART + 123;
    const std::int64_t number = frame.columns[1].data<std::int64_t>()[row];
    const std::int64_t ts = frame.columns[2].data<std::int64_t>()[row];
    const auto search = [&](const Expr& filter, bool has_filter_row) {
        DataFrame some;
        const IoCounters few =
            reads_of([&] { some = rows_of(trusted->filter(filter)); });
        DataFrame all;
        const IoCounters whole =
            reads_of([&] { all = rows_of(untrusted->filter(filter)); });
        REQUIRE(some.num_rows() == 1);
        CHECK(same_frame(some, frame.slice(row, 1)));
        CHECK(same_frame(all, some));
        // One row of the filters, then the four blocks of a part, which lie
        // side by side.
        CHECK(few.reads == (has_filter_row ? 2 : 1));
        CHECK(few.bytes_read < file_bytes / PARTS * 5 / 4 + PARTS * 32 + 4);
        CHECK(whole.bytes_read > file_bytes / 2);
    };
    SUBCASE("a text, by its filter") {
        search(expr_cmp(CmpOp::Eq, expr_col(0), dataframe::str(id_of(row))),
               true);
    }
    SUBCASE("an integer, by its filter") {
        search(expr_cmp(CmpOp::Eq, expr_col(1), dataframe::i64(number)), true);
    }
    SUBCASE("a time, by its bounds alone") {
        // The bounds separate the parts, so the column has no filter.
        search(expr_cmp(CmpOp::Eq, expr_col(2), dataframe::i64(ts)), false);
    }
    SUBCASE("a value that is not there") {
        const IoCounters none = reads_of([&] {
            const DataFrame got = rows_of(trusted->filter(
                expr_cmp(CmpOp::Eq, expr_col(2), dataframe::i64(999'999))));
            CHECK(got.num_rows() == 0);
            CHECK(got.columns.size() == 4);
            CHECK(got.columns[0].type() == TypeId::String);
        });
        CHECK(none.reads == 0);
    }
}

TEST_CASE("a query reads only the columns and the parts it needs") {
    ScopedTestDir dir("artifact_projection");
    const dstd::Path path = dir.file("a.dfa");
    const DataFrame frame = events(20 * PART);
    save(path, "t", frame);
    const auto plan = plan_of(path, "t");
    REQUIRE(plan.has_value());
    const auto bytes = [&](const dataframe::LazyFrame& query,
                           std::int64_t rows) {
        return reads_of([&] { CHECK(rows_of(query).num_rows() == rows); })
            .bytes_read;
    };
    const std::uint64_t all = bytes(*plan, 20 * PART);
    CHECK(bytes(plan->select({"ts"}), 20 * PART) < all / 20);
    CHECK(bytes(plan->head(10), 10) < all / 10);
    const DataFrame two = rows_of(plan->select({"name", "ts"}));
    REQUIRE(two.columns.size() == 2);
    CHECK(two.names[0] == "name");
    CHECK(two.columns[1].data_type() == frame.columns[2].data_type());
}

TEST_CASE("columns that lie side by side come from one read") {
    ScopedTestDir dir("artifact_wide");
    const dstd::Path path = dir.file("a.dfa");
    Random random(20);
    save(path, "t",
         make_frame(random, dstd::Vector<DataType>(500, flat_types()[4]), 50, 0,
                    Shape::Mixed));
    const auto plan = plan_of(path, "t");
    REQUIRE(plan.has_value());
    CHECK(reads_of([&] { rows_of(*plan); }).reads == 1);
}

TEST_CASE("a scan stays in its memory budget") {
    ScopedTestDir dir("artifact_budget");
    const dstd::Path path = dir.file("a.dfa");
    const DataFrame frame = events(30 * PART);
    save(path, "t", frame);
    const auto plan = plan_of(path, "t");
    REQUIRE(plan.has_value());
    constexpr std::uint64_t BUDGET = std::uint64_t{8} << 20;
    artifact::detail::reset_scan_bytes_for_test();
    CHECK(same_frame(rows_of(plan->memory_budget(BUDGET)), frame));
    const std::uint64_t peak = artifact::detail::peak_scan_bytes_for_test();
    CHECK(peak > 0);
    CHECK(peak <= BUDGET);
    // Two columns with others between them: a scan holds what lies between
    // too, as one read brings all.
    artifact::detail::reset_scan_bytes_for_test();
    const DataFrame some =
        rows_of(plan->select({"name", "ts"}).memory_budget(BUDGET));
    CHECK(some.num_rows() == frame.num_rows());
    CHECK(artifact::detail::peak_scan_bytes_for_test() <= BUDGET);
}

TEST_CASE("ranges that are near come from one read") {
    using artifact::detail::ByteRange;
    using artifact::detail::RangeReads;
    constexpr std::uint64_t NEAR_BYTES = RangeReads::NEAR_BYTES;
    const auto check = [](dstd::Vector<ByteRange> ranges,
                          dstd::Vector<ByteRange> want) {
        const auto same = [&](dstd::Span<const ByteRange> got) {
            REQUIRE(got.size() == want.size());
            for (std::size_t i = 0; i < got.size(); ++i) {
                CHECK(got[i].offset == want[i].offset);
                CHECK(got[i].size == want[i].size);
            }
        };
        dstd::Vector<ByteRange> once = RangeReads::join(std::move(ranges));
        same(once);
        same(RangeReads::join(std::move(once)));
    };
    check({}, {});
    check({{5, 0}}, {});
    check({{100, 10}, {0, 10}, {0, 10}}, {{0, 110}});
    check({{0, 1}, {NEAR_BYTES, 1}}, {{0, NEAR_BYTES + 1}});
    check({{0, 1}, {NEAR_BYTES + 1, 1}}, {{0, 1}, {NEAR_BYTES + 1, 1}});
    check({{0, RangeReads::MAX_READ}, {RangeReads::MAX_READ, 1}},
          {{0, RangeReads::MAX_READ}, {RangeReads::MAX_READ, 1}});
}

TEST_CASE("a trusted file gives the rows that the frame gives") {
    ScopedTestDir dir("artifact_differential");
    const dstd::Path path = dir.file("a.dfa");
    Random random(21);
    // A filter only chooses rows, so most answers have only the number of each
    // row, which no filter names.
    constexpr std::int64_t ROWS = 3 * PART + 77;
    dstd::Vector<std::int64_t> numbers(ROWS);
    std::iota(numbers.begin(), numbers.end(), std::int64_t{0});
    int kept = 0;
    int ran = 0;
    for (int round = 0; round < 12; ++round) {
        dstd::Vector<DataType> types;
        for (const TypeId id :
             {TypeId::Int8, TypeId::Int32, TypeId::Int64, TypeId::Uint8,
              TypeId::Uint32, TypeId::Uint64, TypeId::Float16, TypeId::Float32,
              TypeId::Float64, TypeId::String, TypeId::LargeString,
              TypeId::Bool})
            types.push_back(dataframe::scalar(id));
        types.push_back(dataframe::scalar(TypeId::Timestamp)
                            .set_time_unit(TimeUnit::Micro));
        types.push_back(dataframe::scalar(TypeId::String).set_json(true));
        const auto shape = static_cast<Shape>(round % 4);
        DataFrame frame =
            make_frame(random, types, ROWS, round % 3 == 0 ? 0 : 20, shape);
        frame.names.emplace_back("row");
        frame.columns.push_back(Series::flat_i64(numbers.data(), ROWS));
        save(path, "t", frame);
        const auto trusted = plan_of(path, "t", true);
        const auto untrusted = plan_of(path, "t");
        REQUIRE((trusted.has_value() && untrusted.has_value()));
        REQUIRE(same_frame(rows_of(*trusted), frame));
        REQUIRE(same_frame(rows_of(*untrusted), frame));
        const auto literal = [&](std::int32_t column) {
            const Series& s = frame.columns[static_cast<std::size_t>(column)];
            const auto row = static_cast<std::int64_t>(
                below(random, static_cast<std::uint64_t>(ROWS)));
            if (s.type() == TypeId::String || s.type() == TypeId::LargeString)
                return below(random, 4) == 0 ? dataframe::str("no such text")
                                             : dataframe::str(s.string_at(row));
            if (s.type() == TypeId::Bool)
                return dataframe::i64(
                    static_cast<std::int64_t>(below(random, 2)));
            const std::uint64_t kind = below(random, 8);
            if (kind == 0)
                return dataframe::f64(static_cast<double>(below(random, 99)) /
                                      7);
            if (kind == 1)
                return dataframe::i64(std::numeric_limits<std::int64_t>::min());
            if (kind == 2)
                return dataframe::i64(static_cast<std::int64_t>(random()));
            if (s.type() == TypeId::Float32)
                return dataframe::f64(
                    static_cast<double>(s.data<float>()[row]));
            if (s.type() == TypeId::Float64)
                return dataframe::f64(s.data<double>()[row]);
            std::int64_t v = 0;
            std::memcpy(&v,
                        s.data<std::uint8_t>() +
                            static_cast<std::size_t>(row) *
                                dataframe::byte_width(s.type()).value_or(0),
                        dataframe::byte_width(s.type()).value_or(0));
            return dataframe::i64(v);
        };
        const dstd::Function<Expr(int)> make = [&](int depth) -> Expr {
            const std::uint64_t kind = below(random, depth > 0 ? 7 : 4);
            const auto column =
                static_cast<std::int32_t>(below(random, types.size()));
            switch (kind) {
                case 3: {
                    const auto null = below(random, 2) != 0;
                    return expr_is_null(expr_col(column), null);
                }
                case 4:
                case 5:
                    return expr_logical(
                        kind == 4 ? LogicalOp::And : LogicalOp::Or,
                        make(depth - 1), make(depth - 1));
                case 6:
                    return expr_not(make(depth - 1));
                default:
                    break;
            }
            const auto op = static_cast<CmpOp>(below(random, 6));
            return below(random, 4) == 0
                       ? expr_cmp_f64(op, expr_col(column), literal(column))
                       : expr_cmp(op, expr_col(column), literal(column));
        };
        for (int n = 0; n < 40; ++n) {
            CAPTURE(round);
            CAPTURE(n);
            const Expr filter = make(3);
            const auto ask = [&](const dataframe::LazyFrame& plan) {
                const dataframe::LazyFrame kept_rows = plan.filter(filter);
                return collect(n % 8 == 0 ? kept_rows
                                          : kept_rows.select({"row"}));
            };
            const auto want = ask(frame.lazy());
            const auto quick = ask(*trusted);
            const auto slow = ask(*untrusted);
            REQUIRE(want.has_value() == slow.has_value());
            if (!want) continue;
            ++ran;
            kept += want->num_rows() != 0 ? 1 : 0;
            REQUIRE(quick.has_value());
            REQUIRE(same_frame(*slow, *want));
            REQUIRE(same_frame(*quick, *want));
        }
    }
    MESSAGE(ran, " filters ran, ", kept, " of them kept rows");
    CHECK(ran > 200);
    CHECK(kept > 50);
}

TEST_CASE("a compare in float64 finds integers that round to its value") {
    ScopedTestDir dir("artifact_wide_compare");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::int64_t OVER = 9'007'199'254'740'993;
    const std::int64_t values[] = {OVER, OVER};
    DataFrame frame;
    frame.names.emplace_back("c");
    frame.columns.push_back(Series::flat_i64(values, 2));
    save(path, "t", frame);
    for (const Scalar value :
         {dataframe::i64(OVER - 1), dataframe::f64(9007199254740992.0)}) {
        const Expr filter =
            dataframe::expr_cmp_f64(CmpOp::Eq, expr_col(0), value);
        for (const bool is_trusted : {false, true}) {
            CAPTURE(is_trusted);
            CHECK(rows_of(plan_of(path, "t", is_trusted)->filter(filter))
                      .num_rows() == 2);
        }
    }
}

TEST_CASE("bounds hide no row at the edges of the types") {
    ScopedTestDir dir("artifact_edges");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::int64_t NULLS = 3;
    Random random(23);
    int hidden = 0;
    // A column whose first part holds the first half of the values and whose
    // second part holds the others, then each compare with each value.
    const auto check = [&]<class T>(const DataType& type,
                                    dstd::Vector<T> values,
                                    dstd::Span<const Scalar> literals) {
        CAPTURE(static_cast<int>(type.id));
        dstd::Vector<T> cells;
        const std::size_t half = values.size() / 2;
        for (std::int64_t i = NULLS; i < 2 * PART; ++i)
            cells.push_back(values[(i < PART ? 0 : half) +
                                   static_cast<std::size_t>(i) % half]);
        Series column = Series::flat(type.id, cells.data(), 2 * PART - NULLS);
        column.handle()->params = type.params;
        const Series null = make_column(random, type, NULLS, 100, Shape::Few);
        const dstd::Vector<const Series*> pieces{&null, &column};
        auto joined = dataframe::concat_columns(pieces);
        REQUIRE(joined.has_value());
        DataFrame frame;
        frame.names.emplace_back("c");
        frame.columns.push_back(std::move(*joined));
        save(path, "t", frame);
        const auto trusted = plan_of(path, "t", true);
        REQUIRE(trusted.has_value());
        const auto same = [&](const Expr& filter) {
            const auto want = collect(frame.lazy().filter(filter));
            const std::uint64_t before =
                artifact::detail::io_counters().bytes_read;
            const auto got = collect(trusted->filter(filter));
            REQUIRE(want.has_value() == got.has_value());
            if (!want) return;
            CHECK(same_frame(*got, *want));
            hidden += artifact::detail::io_counters().bytes_read == before;
        };
        for (std::size_t i = 0; i < literals.size(); ++i) {
            CAPTURE(i);
            for (int op = 0; op < 6; ++op) {
                CAPTURE(op);
                const auto compare = static_cast<CmpOp>(op);
                same(expr_cmp(compare, expr_col(0), literals[i]));
                same(expr_cmp_f64(compare, expr_col(0), literals[i]));
            }
        }
        // Lists of the column's own type, one value alone, two and all, also
        // with a null.
        for (const std::size_t count : {std::size_t{1}, half, values.size()})
            for (const bool has_null : {false, true}) {
                CAPTURE(count);
                CAPTURE(has_null);
                Series list = Series::flat(type.id, values.data(),
                                           static_cast<std::int64_t>(count));
                list.handle()->params = type.params;
                if (has_null) {
                    const dstd::Vector<const Series*> both{&null, &list};
                    auto with = dataframe::concat_columns(both);
                    REQUIRE(with.has_value());
                    list = std::move(*with);
                }
                same(expr_is_in(expr_col(0), list.share()));
            }
        // Lists of other types that a query can give.
        const dstd::Vector<std::int64_t> ints{1, -1, 5, INT64_MAX};
        const dstd::Vector<double> floats{1.0, 1.5, -1.0, 9.3e18};
        same(expr_is_in(expr_col(0), Series::flat_i64(ints.data(), 4)));
        same(expr_is_in(expr_col(0),
                        Series::flat(TypeId::Float64, floats.data(), 4)));
    };
    const auto i64s = [](const auto& values) {
        dstd::Vector<Scalar> out;
        for (const auto v : values)
            out.push_back(dataframe::i64(static_cast<std::int64_t>(v)));
        out.push_back(dataframe::f64(1.5));
        out.push_back(dataframe::i64(1'000'000'000));
        return out;
    };

    const dstd::Vector<std::uint64_t> large{1,
                                            5,
                                            std::uint64_t{1} << 63,
                                            UINT64_MAX - 1,
                                            UINT64_MAX,
                                            (std::uint64_t{1} << 63) + 7};
    dstd::Vector<Scalar> large_literals = i64s(dstd::Vector<int>{1, 5, -1});
    for (const std::uint64_t v : large)
        large_literals.push_back(dataframe::u64(v));
    large_literals.push_back(dataframe::u64(UINT64_MAX - 7));
    large_literals.push_back(dataframe::f64(18446744073709551616.0));
    check(dataframe::scalar(TypeId::Uint64), large, large_literals);

    constexpr double INF = std::numeric_limits<double>::infinity();
    constexpr double NAN_VALUE = std::numeric_limits<double>::quiet_NaN();
    const dstd::Vector<Scalar> real_literals{
        dataframe::f64(0.0),  dataframe::f64(-0.0),      dataframe::f64(INF),
        dataframe::f64(-INF), dataframe::f64(NAN_VALUE), dataframe::f64(2.5),
        dataframe::i64(0),    dataframe::i64(3),         dataframe::f64(1e300)};
    for (const dstd::Vector<double>& values :
         {dstd::Vector<double>{-0.0, -0.0, 0.0, 0.0},
          dstd::Vector<double>{NAN_VALUE, NAN_VALUE, 1.0, 2.5},
          dstd::Vector<double>{NAN_VALUE, 3.0, 1.0, 2.5},
          dstd::Vector<double>{-INF, -5.0, 2.5, INF}}) {
        check(dataframe::scalar(TypeId::Float64), values, real_literals);
        dstd::Vector<float> small;
        for (const double v : values) small.push_back(static_cast<float>(v));
        check(dataframe::scalar(TypeId::Float32), small, real_literals);
    }

    const dstd::Vector<std::int32_t> days{-400, 1, 19'000, 20'000};
    const dstd::Vector<std::int64_t> stamps{-86'400'000, 1, 5,
                                            1'700'000'000'000'000};
    check(dataframe::scalar(TypeId::Date32), days, i64s(days));
    check(dataframe::scalar(TypeId::Date64), stamps, i64s(stamps));
    for (const TimeUnit unit : {TimeUnit::Second, TimeUnit::Milli})
        check(dataframe::scalar(TypeId::Time32).set_time_unit(unit), days,
              i64s(days));
    for (const TimeUnit unit : {TimeUnit::Micro, TimeUnit::Nano})
        for (const TypeId id :
             {TypeId::Time64, TypeId::Duration, TypeId::Timestamp})
            check(dataframe::scalar(id).set_time_unit(unit), stamps,
                  i64s(stamps));
    CHECK(hidden > 100);
}

TEST_CASE("an in list is pruned like the values one by one") {
    ScopedTestDir dir("artifact_in");
    const dstd::Path path = dir.file("a.dfa");
    const DataFrame frame = events(10 * PART);
    save(path, "t", frame);
    const auto plan = plan_of(path, "t", true);
    REQUIRE(plan.has_value());
    for (const std::int64_t count : {1, 2, 64, 65, 500}) {
        CAPTURE(count);
        dstd::Vector<dstd::String> ids;
        for (std::int64_t i = 0; i < count; ++i)
            ids.push_back(id_of(3 * PART + i));
        const Expr filter = expr_is_in(expr_col(0), Series::strings(ids));
        DataFrame got;
        const IoCounters io =
            reads_of([&] { got = rows_of(plan->filter(filter)); });
        CHECK(same_frame(got, frame.slice(3 * PART, count)));
        if (count <= 2) CHECK(io.bytes_read < read_bytes(path).size() / 5);
    }
}

namespace {

/// Four rows in two parts, with bounds and a filter that hide the value 2.
RawTable lying_table() {
    RawTable raw;
    raw.directory.add_node(Field{"c", dataframe::scalar(TypeId::Int32), true},
                           false);
    for (std::int32_t first : {1, 3}) {
        raw.directory.parts.push_back(2);
        Bytes values;
        dstd::append_u32_le(values, static_cast<std::uint32_t>(first));
        dstd::append_u32_le(values, static_cast<std::uint32_t>(first + 1));
        raw.piece(2, 0, 1, values);
    }
    return raw;
}

/// Adds a filter group of empty filters over both parts.
void add_empty_filters(RawTable& raw, std::uint32_t blocks) {
    artifact::detail::FilterGroup group;
    group.hash_version = 1;
    group.block_count = blocks;
    group.part_count = 2;
    group.offset = raw.item.size();
    raw.directory.groups.push_back(group);
    raw.directory.group_parts = {0, 1};
    Bytes row(64, 0);
    dstd::append_u32_le(row, store::engine::crc32(0, row.data(), 64));
    put(raw.item, raw.item.size(), row);
}

const Expr IS_TWO = expr_cmp(CmpOp::Eq, expr_col(0), dataframe::i64(2));

dstd::Result<DataFrame> twos(const dstd::Path& path, bool is_trusted) {
    DFTRACER_UTILS_TRY(const dataframe::LazyFrame plan,
                       plan_of(path, "t", is_trusted));
    return collect(plan.filter(IS_TWO));
}

}  // namespace

TEST_CASE("false bounds and filters hide rows only in a trusted file") {
    ScopedTestDir dir("artifact_lies");
    const dstd::Path path = dir.file("a.dfa");
    RawTable raw = lying_table();
    SUBCASE("a filter") { add_empty_filters(raw, 1); }
    SUBCASE("bounds") {
        raw.directory.statistics.push_back(
            {0, artifact::detail::StatisticForm::Int64, 100, 200});
    }
    write_bytes(path, raw.file());
    CHECK(twos(path, false)->num_rows() == 1);
    CHECK(twos(path, true)->num_rows() == 0);
}

TEST_CASE("bad filters and bounds are an error of a trusted file alone") {
    ScopedTestDir dir("artifact_bad_filters");
    const dstd::Path path = dir.file("a.dfa");
    RawTable raw = lying_table();
    SUBCASE("no blocks") { add_empty_filters(raw, 0); }
    SUBCASE("too many blocks") { add_empty_filters(raw, 0x80000000U); }
    SUBCASE("blocks past the end of the item") { add_empty_filters(raw, 1000); }
    SUBCASE("a part that is not there") {
        add_empty_filters(raw, 1);
        raw.directory.group_parts = {0, 2};
    }
    SUBCASE("a part twice") {
        add_empty_filters(raw, 1);
        raw.directory.group_parts = {1, 1};
    }
    SUBCASE("a part in two groups") {
        add_empty_filters(raw, 1);
        raw.directory.groups.push_back(raw.directory.groups[0]);
    }
    SUBCASE("a column that is not there") {
        add_empty_filters(raw, 1);
        raw.directory.groups[0].node = 1;
    }
    SUBCASE("an offset that overflows") {
        add_empty_filters(raw, 1);
        raw.directory.groups[0].offset = UINT64_MAX - 10;
    }
    SUBCASE("a wrong checksum") {
        add_empty_filters(raw, 1);
        raw.item.back() ^= 1;
    }
    SUBCASE("bounds of a piece that is not there") {
        raw.directory.statistics.push_back(
            {2, artifact::detail::StatisticForm::Int64, 1, 2});
    }
    SUBCASE("bounds of one piece twice") {
        raw.directory.statistics.push_back(
            {0, artifact::detail::StatisticForm::Int64, 1, 2});
        raw.directory.statistics.push_back(
            {0, artifact::detail::StatisticForm::Int64, 1, 2});
    }
    write_bytes(path, raw.file());
    CHECK(twos(path, false)->num_rows() == 1);
    const auto trusted = twos(path, true);
    REQUIRE(!trusted.has_value());
    CHECK(trusted.error().is(dstd::Condition::Parse));
}

TEST_CASE("the bounds that a filter needs count as memory") {
    ScopedTestDir dir("artifact_bounds_room");
    constexpr std::size_t PARTS = 50'000;
    artifact::detail::DirectoryBuilder builder;
    builder.add_node({"c", dataframe::scalar(TypeId::Int64), true}, false);
    builder.parts.assign(PARTS, 1);
    artifact::detail::PieceRecord nulls;
    nulls.values = nulls.nulls = 1;
    builder.pieces.assign(PARTS, nulls);
    for (std::size_t p = 0; p < PARTS; ++p)
        builder.statistics.push_back(
            {p, artifact::detail::StatisticForm::Int64, 0, 9});
    artifact::detail::FilterGroup group;
    group.hash_version = dstd::hash::VALUE_HASH_VERSION;
    group.block_count = group.part_count = 1;
    builder.groups.push_back(group);
    builder.group_parts.push_back(0);
    const Bytes bytes = builder.encode();
    auto view = artifact::detail::room_for(bytes.size(), "a test");
    require_ok(view, "room_for");
    std::memcpy(dataframe::writable(*view), bytes.data(), bytes.size());
    const Bytes row(group.row_bytes(), 0);
    const auto directory = artifact::detail::Directory::parse(
        std::move(*view), bytes.size(), row.size());
    require_ok(directory, "parse");
    write_bytes(dir.file("row"), row);
    const auto file = dstd::File::open(dir.file("row"), {});
    require_ok(file, "open");
    const std::size_t before = memory::root_pool().reserved();
    std::size_t held = 0;
    dstd::Function<void()> hook = [&] {
        held = memory::root_pool().reserved() - before;
    };
    artifact::detail::call_before_read(&hook);
    const std::uint32_t column = 0;
    const Expr filter = expr_cmp(CmpOp::Eq, expr_col(0), dataframe::i64(5));
    dstd::Vector<std::uint8_t> parts(PARTS, 1);
    artifact::detail::prune_parts(*directory, *file, 0, {&column, 1},
                                  {&filter, 1}, parts)
        .discard();
    artifact::detail::call_before_read(nullptr);
    CHECK(held >= PARTS * sizeof(artifact::detail::StatisticRecord));
    CHECK(memory::root_pool().reserved() == before);
}

TEST_CASE("a filter of another hash version is not asked") {
    ScopedTestDir dir("artifact_hash_version");
    const dstd::Path path = dir.file("a.dfa");
    RawTable raw = lying_table();
    add_empty_filters(raw, 1);
    raw.directory.groups[0].hash_version = 2;
    write_bytes(path, raw.file());
    CHECK(twos(path, true)->num_rows() == 1);
}

// Made with xxhash 3 of Python: xxh3_64(b"POSIX"), xxh3_64(b"i" + the int64)
// and xxh3_64(b"u" + the uint64).
TEST_CASE("the hash and the filter bits are those of the format") {
    CHECK(dstd::hash::value_hash_string("") == 0x2d06800538d394c2U);
    CHECK(dstd::hash::value_hash_string("POSIX") == 0x1386171eec842431U);
    CHECK(dstd::hash::value_hash_int64(42) == 0xd607bdb8dc617565U);
    CHECK(dstd::hash::value_hash_int64(-1) == 0x0211dfcb80ae4202U);
    CHECK(dstd::hash::value_hash_uint64(42) == 0xd607bdb8dc617565U);
    CHECK(dstd::hash::value_hash_uint64(UINT64_MAX) == 0xc4209676fceef744U);
    const std::uint64_t hash = 0x1386171eec842431U;
    const auto filter = artifact::detail::make_filter({&hash, 1});
    REQUIRE(filter.size() == 32);
    const std::uint32_t words[8] = {0x1000000U, 0x4U, 0x8000U, 0x40000U,
                                    0x4U,       0x2U, 0x10U,   0x40000U};
    for (std::size_t i = 0; i < 8; ++i)
        CHECK(dstd::read_u32_le(filter.data() + i * 4) == words[i]);
    CHECK(artifact::detail::filter_block_has(filter.data(), hash));
    CHECK(artifact::detail::filter_block_of(hash, 1000) == 76);
}
