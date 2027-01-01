// SPDX-License-Identifier: MIT
// A column joined a part at a time has the type and the cells that a concat of
// all parts gives it, or an error that names it.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/nested_cells.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstddef>
#include <cstdint>
#include <random>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;
using dftu_utils_test::ok;

namespace {

using Text = dstd::Vector<dstd::String>;
using Parts = dstd::Vector<Series>;

Series i8s(dstd::Vector<std::int8_t> v) {
    return make_fixed<std::int8_t>(TypeId::Int8, v);
}

Series u64s(dstd::Vector<std::uint64_t> v) {
    return make_fixed<std::uint64_t>(TypeId::Uint64, v);
}

Parts parts_of(const Series& a, const Series& b) {
    Parts out;
    out.push_back(a.share());
    out.push_back(b.share());
    return out;
}

Series json_cells(const Text& cells) {
    return Series::strings(cells).as_json();
}

Series list_of(dstd::Vector<std::int32_t> offsets, Series items) {
    return Series::list(offsets, std::move(items));
}

Series wide_list_of(dstd::Vector<std::int64_t> offsets, Series items) {
    return make_large_list(offsets, std::move(items));
}

Series pairs_of(Series items) {
    const auto rows = static_cast<std::int64_t>(items.length() / 2);
    auto* col = new_column(TypeId::FixedSizeList, rows);
    col->set_fixed_size(2);
    col->set_child(adopt_series(items.release()));
    return Series{col};
}

Parts flat_kinds() {
    constexpr std::uint8_t BITS = 0b01;
    Parts out;
    out.push_back(i8s({7}));
    out.push_back(i64s({7}));
    out.push_back(i64s({7, -1}));
    out.push_back(u64s({7}));
    out.push_back(u64s({7, ~std::uint64_t{0}}));
    out.push_back(f64s({0.5}));
    out.push_back(make_string({"7"}));
    out.push_back(make_large_utf8({"7"}));
    out.push_back(json_cells({"[7]"}));
    out.push_back(make_binary({"7"}));
    out.push_back(Series::flat(TypeId::Bool, &BITS, 1));
    out.push_back(make_timestamp({{7}}, TimeUnit::Second));
    out.push_back(make_timestamp({{7}}, TimeUnit::Milli));
    out.push_back(make_decimal128({{7}}, 5, 0));
    out.push_back(make_decimal128({{7}}, 5, 1));
    for (const std::size_t at : {1, 3, 5, 6, 7, 8, 11, 14}) {
        Series nulls = null_column_like(out[at], 1);
        out.push_back(out[at].is_json() ? nulls.as_json() : std::move(nulls));
    }
    return out;
}

Parts nested_kinds() {
    Parts out;
    out.push_back(one_field("a", i64s({7, -1})));
    out.push_back(one_field("a", with_nulls(i64s({7, 7}), 0b00)));
    out.push_back(with_nulls(one_field("a", i64s({7, 7})), 0b00));
    out.push_back(
        with_nulls(one_field("a", with_nulls(i64s({7, 7}), 0b10)), 1));
    // The value with the top bit is not the one shown.
    out.push_back(
        with_nulls(one_field("a", with_nulls(i64s({0, 7, -1}), 0b110)), 0b011));
    out.push_back(one_field("a", make_string({"7"})));
    out.push_back(one_field("a", json_cells({"[7]"})));
    out.push_back(one_field("a", make_binary({"7"})));
    out.push_back(one_field("b", f64s({0.5})));
    // Below two parents, with the value under a null of one or the other.
    out.push_back(one_field("a", one_field("c", i64s({7, 7}))));
    out.push_back(
        one_field("a", with_nulls(one_field("c", i64s({7, 7})), 0b00)));
    out.push_back(
        with_nulls(one_field("a", one_field("c", i64s({7, 7}))), 0b00));
    out.push_back(one_field("a", one_field("c", make_binary({"7"}))));
    out.push_back(list_of({0, 0, 1}, i64s({7})));
    out.push_back(list_of({0, 0}, i64s({})));
    out.push_back(list_of({1, 2}, i64s({-1, 7})));
    out.push_back(with_nulls(list_of({0, 1}, i64s({7})), 0));
    out.push_back(list_of({0, 1}, i8s({7})));
    out.push_back(list_of({0, 0}, i8s({})));
    out.push_back(list_of({0, 1}, make_string({"7"})));
    out.push_back(list_of({0, 1}, one_field("a", i64s({7}))));
    out.push_back(
        list_of({0, 1}, with_nulls(one_field("a", make_string({"7"})), 0b00)));
    out.push_back(wide_list_of({0, 0}, i64s({})));
    out.push_back(wide_list_of({0, 1}, i8s({7})));
    out.push_back(map_of({0, 0, 1}, i64s({7})));
    out.push_back(map_of({0, 0}, i8s({})));
    out.push_back(map_of({0, 1}, make_string({"7"})));
    out.push_back(pairs_of(i64s({7, 1})));
    out.push_back(pairs_of(with_nulls(i8s({7, 1}), 0b00)));
    out.push_back(with_nulls(pairs_of(make_string({"7", "1"})), 0b00));
    return out;
}

Parts pick(const Parts& kinds, dstd::Span<const std::size_t> at) {
    Parts out;
    for (const std::size_t i : at) out.push_back(kinds[i].share());
    return out;
}

dstd::Result<Series> as_one(const Parts& parts) {
    dstd::Vector<DataFrame> frames;
    for (const Series& p : parts) frames.push_back(frame({"k"}, p.share()));
    dstd::Vector<const DataFrame*> refs;
    for (const DataFrame& f : frames) refs.push_back(&f);
    auto out = concat(refs, ConcatHow::Diagonal);
    if (!out) return out.error();
    return out->columns.front().share();
}

void check_named(const dstd::Error& error) {
    CAPTURE(error.message());
    CHECK(error.is(dstd::Condition::InvalidArgument));
    CHECK(dstd::StringView(error.message()).starts_with("column 'k'"));
}

Series rows_of(const Series& c, std::int64_t first, std::int64_t count) {
    dstd::Vector<std::int64_t> rows;
    for (std::int64_t i = 0; i < count; ++i) rows.push_back(first + i);
    return c.take(rows);
}

// Joins `parts` one by one. Whether an error named the column where a concat
// has an answer, which only nested parts may do.
bool check_joins(const Parts& parts, bool has_cells, bool may_refuse) {
    const dstd::Result<Series> whole = as_one(parts);
    JoinedColumn joined("k");
    for (const Series& p : parts) ok(joined.add(p));
    if (const auto one = joined.check(); !one) {
        check_named(one.error());
        REQUIRE((may_refuse || !whole.has_value()));
        return whole.has_value();
    }
    std::int64_t row = 0;
    std::size_t refused = 0;
    for (const Series& p : parts) {
        const std::int64_t first = row;
        row += p.length();
        const dstd::Result<Series> cells = joined.cells(p);
        if (!cells) {
            check_named(cells.error());
            ++refused;
            continue;
        }
        if (!whole) continue;
        REQUIRE(cells->length() == p.length());
        if (refused > 0) continue;
        REQUIRE(cells->data_type() == whole->data_type());
        if (has_cells) {
            const Series want = rows_of(*whole, first, p.length());
            CHECK(nested_texts(*cells) == nested_texts(want));
        }
    }
    if (!whole) {
        REQUIRE(refused > 0);
        return false;
    }
    REQUIRE((may_refuse || refused == 0));
    if (refused == 0) REQUIRE(joined.like().data_type() == whole->data_type());
    return refused > 0;
}

// How many of the triples of `kinds` are refused though a concat joins them.
std::size_t check_triples(const Parts& kinds, bool may_refuse) {
    std::size_t refused = 0;
    for (std::size_t a = 0; a < kinds.size(); ++a)
        for (std::size_t b = 0; b < kinds.size(); ++b)
            for (std::size_t c = 0; c < kinds.size(); ++c) {
                CAPTURE(a);
                CAPTURE(b);
                CAPTURE(c);
                const std::size_t at[] = {a, b, c};
                refused += check_joins(pick(kinds, at), true, may_refuse);
            }
    return refused;
}

}  // namespace

TEST_CASE("each three flat parts join to the type of a concat") {
    CHECK(check_triples(flat_kinds(), false) == 0);
}

TEST_CASE("each three nested parts join as in a concat or are refused") {
    constexpr std::size_t MOST = 174;
    const std::size_t refused = check_triples(nested_kinds(), true);
    MESSAGE(refused, " triples refused");
    CHECK(refused <= MOST);
}

TEST_CASE("lists of two item types join as their items do") {
    const auto join = [](const Series& a, const Series& b) {
        const Series* const parts[] = {&a, &b};
        const Series whole = ok(join_parts(parts));
        JoinedColumn joined("k");
        for (const Series* p : parts) ok(joined.add(*p));
        CHECK(joined.check().has_value());
        std::int64_t row = 0;
        for (const Series* p : parts) {
            const Series cells = ok(joined.cells(*p));
            CHECK(cells.data_type() == whole.data_type());
            CHECK(nested_texts(cells) ==
                  nested_texts(rows_of(whole, row, p->length())));
            row += p->length();
        }
        return whole.materialize();
    };
    constexpr std::uint64_t BIG = ~std::uint64_t{0};
    const Series ints = list_of({1, 2, 2, 4}, i64s({-9, 7, 3, 5}));
    const Series large = join(ints, list_of({0, 1}, u64s({BIG})));
    REQUIRE(large.child(0).type() == TypeId::Uint64);
    CHECK(large.child(0).data<std::uint64_t>()[3] == BIG);
    CHECK(join(ints, list_of({0, 1}, f64s({0.5}))).child(0).type() ==
          TypeId::Float64);
    CHECK(join(ints, list_of({0, 1}, make_string({"7"}))).child(0).is_json());
    CHECK(join(ints, list_of({0, 0}, make_string({}))).child(0).type() ==
          TypeId::Int64);
    CHECK(join(list_of({0, 1}, list_of({0, 1}, u64s({BIG}))),
               list_of({0, 1}, list_of({0, 1}, i64s({7}))))
              .child(0)
              .child(0)
              .type() == TypeId::Uint64);
}

TEST_CASE("maps and fixed lists of two item types are refused by name") {
    const Parts kinds = nested_kinds();
    dstd::Vector<Series> lists;
    for (const Series& c : kinds)
        if ((c.type() == TypeId::Map || c.type() == TypeId::FixedSizeList) &&
            c.null_count() == 0)
            lists.push_back(c.share());
    REQUIRE(lists.size() > 4);
    for (const Series& a : lists)
        for (const Series& b : lists) {
            JoinedColumn joined("k");
            ok(joined.add(a));
            ok(joined.add(b));
            const auto one = joined.check();
            CHECK(one.has_value() == (a.data_type() == b.data_type()));
            if (!one) check_named(one.error());
        }
}

TEST_CASE("a part that has the joined type is not copied") {
    const dstd::Vector<std::int8_t> cells(100, 7);
    const Series part = Series::flat(TypeId::Int8, cells.data(), 100);
    const Series list = list_of({0, 1, 2}, i64s({1, 2}));
    const Series* two[] = {&list, &list};
    const Series chunked = ok(concat_columns(two));
    JoinedColumn numbers("k"), lists("k");
    ok(numbers.add(part));
    ok(numbers.add(Series::nulls(TypeId::Int64, 1)));
    CHECK(numbers.varies());
    CHECK(!numbers.meets());
    CHECK(ok(numbers.cells(part)).data<std::int8_t>() ==
          part.data<std::int8_t>());
    ok(lists.add(list));
    ok(lists.add(chunked));
    CHECK(!lists.varies());
}

TEST_CASE("many parts join to the type and the cells of a concat") {
    std::mt19937 random(7);
    const Parts all[] = {flat_kinds(), nested_kinds()};
    for (const Parts& kinds : all)
        for (int round = 0; round < 1000; ++round) {
            dstd::Vector<std::size_t> at;
            // Few kinds a round, so that most rounds have a joined type.
            const std::size_t first = random() % kinds.size();
            const std::size_t other = random() % kinds.size();
            const std::size_t third = random() % kinds.size();
            for (int i = 0; i < 6; ++i) {
                const std::size_t of[] = {first, other, third};
                at.push_back(of[random() % (round % 3 + 1)]);
            }
            CAPTURE(at);
            check_joins(pick(kinds, at), true, &kinds == &all[1]);
        }
}

TEST_CASE("a part of more rows and another layout says what its cells say") {
    const Series ints = i64s({7, 1, 0, -1});
    const Series text = make_string({"a", "7", "7", "a"});
    const Series half[] = {ints.share(), text.share()};
    for (const Series& other : half) {
        const Series flat = one_field("a", ints.slice(1, 2));
        const Series* two[] = {&flat, &flat};
        Parts parts;
        parts.push_back(ok(concat_columns(two)));
        parts.push_back(rows_of(one_field("a", other.share()), 1, 2));
        parts.push_back(one_field("a", null_column_like(other, 2)));
        check_joins(parts, true, false);
    }
    const Cells values{"a", dstd::nullopt, "7"};
    for (const TextLayout& layout : TEXT_LAYOUTS) {
        CAPTURE(layout.name);
        Parts parts;
        parts.push_back(layout.make(values));
        parts.push_back(make_string(values));
        parts.push_back(Series::nulls(TypeId::Int64, 1));
        parts.push_back(layout.make(values));
        check_joins(parts, true, false);
    }
}

TEST_CASE("a joined column keeps no cell of a wide part") {
    constexpr std::size_t FIELDS = 64;
    const dstd::String text(1000, 'x');
    dstd::Vector<dstd::String> names;
    Parts fields;
    for (std::size_t f = 0; f < FIELDS; ++f) {
        names.push_back(dstd::fmt<"f{}">(f));
        fields.push_back(make_string({text, text}));
    }
    JoinedColumn joined("k");
    const auto added = joined.add(Series::structs(
        dstd::Span<const dstd::String>(names), std::move(fields)));
    REQUIRE(added.has_value());
    const Series& kept = joined.like();
    CHECK(kept.length() == 0);
    CHECK(kept.num_children() == static_cast<std::int64_t>(FIELDS));
}

TEST_CASE("a part of one type in chunks is read in place") {
    constexpr std::int64_t ROWS = 1 << 20;
    constexpr std::size_t ROOM = std::size_t{4} << 20;
    const dstd::Vector<std::int64_t> ones(ROWS, 1);
    const Series cells = Series::flat_i64(ones.data(), ROWS);
    const Series chunked{make_chunked({adopt_series(cells.share().release()),
                                       adopt_series(cells.share().release())})};
    const Series picked = filter_gt(cells, std::int64_t{0});
    REQUIRE(!picked.is_flat());
    JoinedColumn numbers("k");
    const CapGuard guard(cap_with(ROOM));
    const std::size_t before = memory::detail::backed_total();
    for (const Series* part : {&cells, &chunked, &picked})
        ok(numbers.add(*part));
    CHECK(!numbers.varies());
    CHECK(memory::detail::backed_total() < before + ROOM / 4);
}

TEST_CASE("the fields of a struct in any layout are read in place") {
    constexpr std::int64_t ROWS = 1 << 14;
    constexpr std::size_t WIDTH = 1 << 16;
    constexpr std::size_t ROOM = std::size_t{4} << 20;
    const dstd::Vector<dstd::String> wide{dstd::String(WIDTH, 'a')};
    const Series one = one_field(
        "a", one_field("b", make_fixed_size_binary(
                                wide, static_cast<std::int32_t>(WIDTH))));
    const dstd::Vector<std::int64_t> rows(ROWS, 0);
    const dstd::Vector<std::int32_t> codes(ROWS, 0);
    const Series picked = selection_over(one, rows);
    Series entries = Series::flat(TypeId::Int32, codes.data(), ROWS);
    adopt_type_from(*entries.handle(), *one.handle());
    entries.handle()->encoding = Encoding::Dictionary;
    entries.handle()->set_child(adopt_series(one.share().release()));
    const Series chunked{
        make_chunked({adopt_series(picked.share().release()),
                      adopt_series(entries.share().release())})};
    JoinedColumn joined("k");
    const CapGuard guard(cap_with(ROOM));
    const std::size_t before = memory::detail::backed_total();
    const Series* const parts[] = {&one, &picked, &entries, &chunked};
    for (const Series* part : parts) ok(joined.add(*part));
    CHECK(memory::detail::backed_total() < before + ROOM / 4);
    CHECK(!joined.varies());
    CHECK(joined.like().data_type() == one.data_type());
}

TEST_CASE("a flat part of text beside a part of views leaves in views") {
    const Series flat = make_string({"a", "a text of more than twelve bytes"});
    const Series views = make_joined_views<TypeId::String>(
        Cells{"b", "another text of more than twelve bytes"});
    REQUIRE(views.encoding() == Encoding::View);
    for (const bool is_flat_first : {false, true}) {
        CAPTURE(is_flat_first);
        JoinedColumn joined("k");
        ok(joined.add(is_flat_first ? flat : views));
        CHECK_FALSE(joined.varies());
        ok(joined.add(is_flat_first ? views : flat));
        CHECK(joined.varies());
        const Series cells = ok(joined.cells(flat));
        CHECK(cells.encoding() == Encoding::View);
        CHECK(cells.string_at(1) == flat.string_at(1));
        CHECK(ok(joined.cells(views)).encoding() == Encoding::View);
    }
}

TEST_CASE("only the rows of a view say what a column holds") {
    // Row 1 is a null with no items, row 2 a null over one, which no row shows.
    const Series list = with_nulls(
        Series::list(dstd::Vector<std::int32_t>{0, 1, 1, 2}, i64s({7, 8})),
        0b001);
    const Series texts =
        Series::list(dstd::Vector<std::int32_t>{0, 1}, make_string({"a"}));
    for (const bool has_items : {false, true}) {
        CAPTURE(has_items);
        const dstd::Vector<std::int64_t> rows{-1, has_items ? 2 : 1};
        const Series parts[] = {selection_over(list, rows),
                                list.take(rows).materialize()};
        for (const Series& part : parts) {
            JoinedColumn joined("k");
            ok(joined.add(texts));
            ok(joined.add(part));
            CHECK(joined.check().has_value());
            CHECK(joined.like().data_type() == texts.data_type());
        }
    }
}

TEST_CASE("a null of a list of fixed size has items in any layout") {
    using Rows = dstd::Vector<dstd::Vector<std::int64_t>>;
    const Series pairs = make_fixed_size_list_i64(Rows{{7, 1}, {0, 7}});
    const dstd::Vector<std::int64_t> rows{-1, -1};
    for (const Rows& other : {Rows{{7, 1, 0}}, Rows{{}}}) {
        CAPTURE(other.front().size());
        const Series lists = make_fixed_size_list_i64(other);
        const Series parts[] = {selection_over(lists, rows),
                                lists.take(rows).materialize()};
        for (const Series& part : parts) {
            JoinedColumn joined("k");
            ok(joined.add(pairs));
            ok(joined.add(part));
            CHECK(!joined.check().has_value());
        }
    }
}

TEST_CASE("a code with no list or struct is a null in a join of two types") {
    const auto coded = [](Series entry, std::int32_t no_entry) {
        const std::int32_t codes[] = {0, no_entry};
        Series out = Series::flat(TypeId::Int32, codes, 2);
        out.handle()->type = entry.type();
        out.handle()->encoding = Encoding::Dictionary;
        out.handle()->set_child(adopt_series(entry.release()));
        return out;
    };
    for (const std::int32_t no_entry : {-1, 1}) {
        CAPTURE(no_entry);
        const Series lists = coded(list_of({0, 2}, i64s({5, 6})), no_entry);
        const Series doubles = list_of({0, 1}, f64s({0.5}));
        JoinedColumn joined;
        ok(joined.add(lists));
        ok(joined.add(doubles));
        const Series cells = ok(joined.cells(lists));
        REQUIRE(cells.length() == 2);
        CHECK(!cells.is_null(0));
        CHECK(cells.is_null(1));
        REQUIRE(cells.child(0).type() == TypeId::Float64);
        CHECK(cells.child(0).data<double>()[1] == 6.0);
    }
}

TEST_CASE("lists that give way are nulls beside a value and lists alone") {
    const auto lists = [](std::int64_t v) {
        return weak_lists(
            Series::list(dstd::Vector<std::int32_t>{0, 1}, i64s({v})));
    };
    const Series none = untyped_nulls(1);
    const Series values = make_string({"a"});
    for (const bool value_first : {false, true}) {
        CAPTURE(value_first);
        const Series list = lists(5);
        const Series* const parts[] = {value_first ? &values : &list, &none,
                                       value_first ? &list : &values};
        const Series out = ok(join_parts(parts));
        CHECK(out.type() == TypeId::String);
        CHECK(out.null_count() == 2);
        CHECK(out.string_at(value_first ? 0 : 2) == "a");
    }
    const Series first = lists(5), second = lists(6);
    const Series* const parts[] = {&none, &first, &second};
    const Series out = ok(join_parts(parts));
    CHECK(is_weak_list(out));
    CHECK(out.null_count() == 1);
    CHECK(out.child(0).length() == 2);
}

TEST_CASE("a typed part of the same type gives the joined column a type") {
    for (const bool has_value : {false, true}) {
        CAPTURE(has_value);
        const Series typed =
            has_value ? i64s({7}) : Series::nulls(TypeId::Int64, 1);
        const Series none = untyped_nulls(1);
        for (const bool is_first : {false, true}) {
            CAPTURE(is_first);
            JoinedColumn column("v");
            ok(column.add(is_first ? typed : none));
            ok(column.add(is_first ? none : typed));
            CHECK_FALSE(column.like().data_type().is_untyped());
            for (const Series& part : {untyped_nulls(0), untyped_nulls(1)})
                CHECK_FALSE(ok(column.cells(part)).data_type().is_untyped());
        }
    }
}

TEST_CASE("nulls with no type take the type of the column they are chunks of") {
    for (const bool is_first : {false, true}) {
        CAPTURE(is_first);
        dstd::Vector<Series> pair;
        pair.push_back(is_first ? untyped_nulls(2) : i64s({7}));
        pair.push_back(is_first ? i64s({7}) : untyped_nulls(2));
        dstd::Vector<Series> more;
        more.push_back(untyped_nulls(1));
        more.push_back(ok(chunked_column(std::move(pair))));
        const Series column = ok(chunked_column(std::move(more)));
        REQUIRE(column.length() == 4);
        CHECK_FALSE(column.data_type().is_untyped());
        for (std::int64_t i = 0; i < column.length(); ++i)
            CHECK_FALSE(column.slice(i, 1).data_type().is_untyped());
    }
    dstd::Vector<Series> nulls;
    for (int i = 0; i < 2; ++i) nulls.push_back(untyped_nulls(1));
    const Series held = nulls.front().share();
    const Series column = ok(chunked_column(std::move(nulls)));
    CHECK(column.data_type().is_untyped());
    dstd::Vector<Series> typed;
    typed.push_back(column.share());
    typed.push_back(i64s({7}));
    CHECK_FALSE(ok(chunked_column(std::move(typed)))
                    .slice(0, 1)
                    .data_type()
                    .is_untyped());
    // The column that gave its chunks keeps its own mark.
    CHECK(column.slice(0, 1).data_type().is_untyped());
    CHECK(held.data_type().is_untyped());
}

TEST_CASE("null lists with no mark take that of the lists beside them") {
    for (const bool has_rows : {true, false}) {
        for (const bool is_first : {false, true}) {
            CAPTURE(has_rows);
            CAPTURE(is_first);
            const Series lists = weak_lists(
                has_rows ? list_of({0, 1}, i64s({5})) : list_of({0}, i64s({})));
            const Series nulls = has_rows
                                     ? with_nulls(list_of({0, 0}, i64s({})), 0)
                                     : list_of({0}, i64s({}));
            const Series column = ok(chunked_column(
                is_first ? parts_of(nulls, lists) : parts_of(lists, nulls)));
            REQUIRE(column.length() == (has_rows ? 2 : 0));
            CHECK(is_weak_list(column));
            for (std::int32_t i = 0;
                 i < dftu_series_chunk_count(column.handle()); ++i)
                CHECK(is_weak_list(
                    Series{dftu_series_chunk(column.handle(), i)}));
            // The column that gave its chunk keeps its own mark.
            CHECK_FALSE(is_weak_list(nulls));
        }
    }
}
