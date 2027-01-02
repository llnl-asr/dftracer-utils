// SPDX-License-Identifier: MIT
// A column or frame slice is a view with the values of a gather: same values,
// nulls, null count, type and layout, sharing the value storage and valid after
// the base is released.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/expr_ok.h>
#include <dataframe/frame_values.h>
#include <dataframe/nested_cells.h>
#include <dataframe/selection_over.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

constexpr std::int64_t N = 40;

using Row = dstd::Optional<dstd::String>;
using Rows = dstd::Vector<Row>;
using Idx = dstd::Vector<std::int64_t>;

const char* const POOL[] = {"read",
                            "write",
                            "a name of exactly 16",
                            "",
                            "0123456789abcdef",
                            "a considerably longer name than the others",
                            "x"};

bool null_at(std::int64_t i, bool nulls) { return nulls && i % 5 == 2; }

Rows rows_for(bool nulls) {
    Rows r;
    for (std::int64_t i = 0; i < N; ++i)
        r.push_back(null_at(i, nulls) ? Row() : Row(POOL[(i * 3 + 1) % 7]));
    return r;
}

dstd::Vector<std::uint8_t> bitmap(bool nulls) {
    dstd::Vector<std::uint8_t> v((N + 7) / 8, 0);
    for (std::int64_t i = 0; i < N; ++i)
        if (!null_at(i, nulls))
            v[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    return v;
}

Series strings_of(const Rows& rows, TypeId type) {
    dstd::Vector<std::int32_t> off{0};
    dstd::String data;
    for (const Row& r : rows) {
        if (r) data += *r;
        off.push_back(static_cast<std::int32_t>(data.size()));
    }
    dstd::Vector<std::uint8_t> valid((rows.size() + 7) / 8, 0);
    bool any_null = false;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        if (rows[i])
            valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        else
            any_null = true;
    }
    return Series{dftu_series_new_string(static_cast<dftu_dtype>(type),
                                         off.data(), data.data(),
                                         static_cast<std::int64_t>(rows.size()),
                                         any_null ? valid.data() : nullptr)};
}

Series large_of(const Rows& rows) {
    Series s = strings_of(rows, TypeId::String);
    auto* o = new dftu_series(*s.handle());
    o->type = TypeId::LargeString;
    o->offsets = new_buffer(static_cast<std::size_t>(o->length + 1) *
                            sizeof(std::int64_t));
    const std::int32_t* src = s.offsets();
    auto* dst = reinterpret_cast<std::int64_t*>(writable(o->offsets));
    for (std::int64_t i = 0; i <= o->length; ++i) dst[i] = src[i];
    return Series{o};
}

Series int64_of(bool nulls) {
    dstd::Vector<std::int64_t> v;
    for (std::int64_t i = 0; i < N; ++i) v.push_back(i * 37 - 100);
    auto valid = bitmap(nulls);
    return Series::flat_i64(v.data(), N, nulls ? valid.data() : nullptr);
}

Series float64_of(bool nulls) {
    dstd::Vector<double> v;
    for (std::int64_t i = 0; i < N; ++i)
        v.push_back(static_cast<double>(i) * 1.5);
    auto valid = bitmap(nulls);
    return Series::flat_f64(v.data(), N, nulls ? valid.data() : nullptr);
}

Series bool_of(bool nulls) {
    dstd::Vector<std::uint8_t> bits((N + 7) / 8, 0);
    for (std::int64_t i = 0; i < N; ++i)
        if (i % 3 != 1)
            bits[static_cast<std::size_t>(i >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
    auto valid = bitmap(nulls);
    return Series::flat(TypeId::Bool, bits.data(), N,
                        nulls ? valid.data() : nullptr);
}

Series view_of(const Rows& rows) {
    Series flat = strings_of(rows, TypeId::String);
    ViewBuilder b;
    dftu_utils_test::ok(b.try_append_column(*flat.handle()));
    return b.finish(TypeId::String, false);
}

Idx scatter() {
    Idx idx;
    for (std::int64_t i = 0; i < N; ++i) idx.push_back((i * 7 + 3) % N);
    return idx;
}

struct Case {
    dstd::String name;
    Series col;
};

dstd::Vector<Case> cases() {
    dstd::Vector<Case> out;
    for (bool nulls : {false, true}) {
        const dstd::String suffix = nulls ? " nulls" : "";
        const Rows rows = rows_for(nulls);
        out.push_back({dstd::fmt<"int64{}">(suffix), int64_of(nulls)});
        out.push_back({dstd::fmt<"float64{}">(suffix), float64_of(nulls)});
        out.push_back({dstd::fmt<"bool{}">(suffix), bool_of(nulls)});
        out.push_back(
            {dstd::fmt<"string{}">(suffix), strings_of(rows, TypeId::String)});
        out.push_back({dstd::fmt<"large string{}">(suffix), large_of(rows)});
        out.push_back(
            {dstd::fmt<"binary{}">(suffix), strings_of(rows, TypeId::Binary)});
        out.push_back({dstd::fmt<"json{}">(suffix),
                       strings_of(rows, TypeId::String).as_json()});
        out.push_back({dstd::fmt<"view{}">(suffix), view_of(rows)});
        out.push_back({dstd::fmt<"dictionary{}">(suffix),
                       strings_of(rows, TypeId::String).dictionary_encode()});
        out.push_back(
            {dstd::fmt<"selection string{}">(suffix),
             selection_over(strings_of(rows, TypeId::String), scatter())});
        out.push_back({dstd::fmt<"selection int64{}">(suffix),
                       selection_over(int64_of(nulls), scatter())});
    }
    return out;
}

Idx range(std::int64_t offset, std::int64_t len) {
    Idx idx;
    for (std::int64_t i = 0; i < len; ++i) idx.push_back(offset + i);
    return idx;
}

void check_equal_to_gather(const Series& base, const Series& got,
                           std::int64_t offset, std::int64_t len) {
    REQUIRE(got.valid());
    CHECK(got.length() == len);
    Series want = base.take(range(offset, len));
    CHECK(got.type() == want.type());
    CHECK(dftu_series_is_json(got.handle()) ==
          dftu_series_is_json(want.handle()));
    CHECK(got.null_count() == want.null_count());
    CHECK(got.encoding() == base.encoding());
    CHECK(reprs(got) == reprs(want));
}

std::int64_t length_for(std::int64_t offset, int pick) {
    const std::int64_t lens[] = {0, 1, 7, 8, 9, N - offset};
    return lens[pick];
}

// Row `i` of a list of N rows has `i % 4` items, 60 in all.
constexpr std::int64_t ITEMS = 60;

template <class Off>
dstd::Vector<Off> list_offsets() {
    dstd::Vector<Off> off{0};
    for (std::int64_t i = 0; i < N; ++i)
        off.push_back(static_cast<Off>(off.back() + i % 4));
    return off;
}

// `n` rows of `of`, which starts again after its last one.
Series items_of(const Series& of, std::int64_t n) {
    Idx idx;
    for (std::int64_t i = 0; i < n; ++i) idx.push_back(i % N);
    return of.take(idx);
}

Series list_over(Series items, bool nulls) {
    Series out = Series::list(list_offsets<std::int32_t>(), std::move(items));
    return nulls ? test_types::with_valid(std::move(out), bitmap(true))
                 : std::move(out);
}

Series fixed_list_over(Series items, std::int32_t width, bool nulls) {
    auto* col = new dftu_series();
    col->type = TypeId::FixedSizeList;
    col->length = N;
    col->set_fixed_size(width);
    col->set_child(adopt_series(items.release()));
    Series out{col};
    return nulls ? test_types::with_valid(std::move(out), bitmap(true))
                 : std::move(out);
}

// A list, map or struct over items of each layout, with and without nulls at
// every level.
dstd::Vector<Case> nested_cases() {
    dstd::Vector<Case> out;
    for (const bool nulls : {false, true}) {
        const dstd::String suffix = nulls ? " nulls" : "";
        const Series text = strings_of(rows_for(nulls), TypeId::String);
        const auto add = [&](dstd::StringView name, Series col) {
            out.push_back({dstd::fmt<"{}{}">(name, suffix), std::move(col)});
        };
        add("list int64", list_over(items_of(int64_of(nulls), ITEMS), nulls));
        add("list bool", list_over(items_of(bool_of(nulls), ITEMS), nulls));
        add("list string", list_over(items_of(text, ITEMS), nulls));
        add("list dictionary",
            list_over(items_of(text, ITEMS).dictionary_encode(), nulls));
        add("large list string", [&] {
            Series s = test_types::make_large_list(list_offsets<std::int64_t>(),
                                                   items_of(text, ITEMS));
            return nulls ? test_types::with_valid(std::move(s), bitmap(true))
                         : std::move(s);
        }());
        add("list list string",
            list_over(items_of(list_over(items_of(text, ITEMS), nulls), ITEMS),
                      nulls));
        add("map", test_types::map_of(list_offsets<std::int32_t>(),
                                      items_of(float64_of(nulls), ITEMS)));
        add("fixed list bool",
            fixed_list_over(items_of(bool_of(nulls), 3 * N), 3, nulls));
        add("fixed list of none",
            fixed_list_over(items_of(int64_of(nulls), 0), 0, nulls));
        dstd::Vector<Series> fields;
        fields.push_back(int64_of(nulls));
        fields.push_back(bool_of(nulls));
        fields.push_back(text.dictionary_encode());
        fields.push_back(list_over(items_of(text, ITEMS), nulls));
        Series row = Series::structs({"i", "b", "d", "l"}, std::move(fields));
        add("struct", nulls
                          ? test_types::with_valid(std::move(row), bitmap(true))
                          : std::move(row));
        auto* none = new dftu_series();
        none->type = TypeId::Struct;
        none->length = N;
        add("struct of none", Series{none});
    }
    return out;
}

// The rows [first, first + count) of a frame of `c` by a take of them.
Series run_of(const Series& c, std::int64_t first, std::int64_t count) {
    const Idx rows = range(first, count);
    return std::move(take_all({&c, 1}, rows.data(), count).front());
}

// Items of each layout, `rows` in all.
dstd::Vector<Case> many_items(std::int64_t rows) {
    const auto count = static_cast<std::size_t>(rows);
    const dstd::Vector<std::int64_t> numbers(count, 7);
    const dstd::Vector<std::uint8_t> bits(count, 0x55);
    const Series ints = Series::flat_i64(numbers.data(), rows);
    const Series text =
        Series::strings(dstd::Vector<dstd::String>(count, "a text of 16 by."));
    dstd::Vector<std::int32_t> each(count + 1);
    for (std::size_t i = 0; i <= count; ++i)
        each[i] = static_cast<std::int32_t>(i);
    dstd::Vector<Series> fields;
    fields.push_back(ints.share());
    fields.push_back(text.share());
    dstd::Vector<Case> out;
    out.push_back({"int64", ints.share()});
    out.push_back(
        {"bool", Series::flat(TypeId::Bool, bits.data(), rows, bits.data())});
    out.push_back({"string", text.share()});
    out.push_back({"dictionary", text.dictionary_encode()});
    out.push_back({"selection",
                   selection_over(text, Idx(numbers.begin(), numbers.end()))});
    out.push_back({"list", Series::list(each, text.share())});
    out.push_back({"struct", Series::structs({"i", "t"}, std::move(fields))});
    return out;
}

// Each list below `c` starts at the first item of its child and ends at the
// last one, as an Arrow export of its chunks needs.
void check_whole_children(const dftu_series& c) {
    if (c.encoding != Encoding::Flat || !is_nested(c.type)) return;
    if (c.type == TypeId::FixedSizeList) {
        CHECK(c.child()->length == c.length * c.fixed_size());
    } else if (c.type == TypeId::LargeList) {
        const auto* off = dftu_series_offsets64(&c);
        CHECK(off[0] == 0);
        CHECK(off[c.length] == c.child()->length);
    } else if (c.type != TypeId::Struct) {
        const auto* off = dftu_series_offsets(&c);
        CHECK(off[0] == 0);
        CHECK(off[c.length] == c.child()->length);
    }
    for (const dftu_nested& n : c.nested) {
        if (c.type == TypeId::Struct) CHECK(n.series->length == c.length);
        check_whole_children(*n.series);
    }
}

}  // namespace

TEST_SUITE("slice views") {
    TEST_CASE("a slice equals a gather of the same rows for every layout") {
        for (const Case& c : cases()) {
            CAPTURE(c.name);
            for (std::int64_t offset = 0; offset <= 17; ++offset)
                for (int pick = 0; pick < 6; ++pick) {
                    const std::int64_t len = length_for(offset, pick);
                    CAPTURE(offset);
                    CAPTURE(len);
                    Series got{dftu_series_slice(c.col.handle(), offset, len)};
                    check_equal_to_gather(c.col, got, offset, len);
                }
        }
    }

    TEST_CASE("a slice of a slice reads the same as one slice") {
        for (const Case& c : cases()) {
            CAPTURE(c.name);
            Series outer{dftu_series_slice(c.col.handle(), 5, 25)};
            Series inner{dftu_series_slice(outer.handle(), 3, 11)};
            check_equal_to_gather(c.col, inner, 8, 11);
        }
    }

    TEST_CASE("a slice reads after its base is freed") {
        for (const Case& c : cases()) {
            CAPTURE(c.name);
            auto base = dstd::make_unique<Series>(c.col.share());
            dstd::Vector<dstd::String> want = reprs(c.col.take(range(9, 17)));
            Series got{dftu_series_slice(base->handle(), 9, 17)};
            base.reset();
            dstd::Vector<dstd::String> before = reprs(got);
            CHECK(before == want);
        }
        dstd::Vector<Case> all = cases();
        dstd::Vector<dstd::Vector<dstd::String>> want;
        dstd::Vector<Series> slices;
        for (Case& c : all) {
            want.push_back(reprs(c.col.take(range(9, 17))));
            slices.emplace_back(dftu_series_slice(c.col.handle(), 9, 17));
        }
        all.clear();
        for (std::size_t i = 0; i < slices.size(); ++i)
            CHECK(reprs(slices[i]) == want[i]);
    }

    TEST_CASE("a string slice points into the base bytes") {
        for (TypeId type : {TypeId::String, TypeId::Binary}) {
            Series base = strings_of(rows_for(true), type);
            Series got{dftu_series_slice(base.handle(), 3, 7)};
            const char* lo = base.data<char>();
            const char* p = got.data<char>();
            CHECK(p == lo);
            CHECK(got.offsets() == base.offsets() + 3);
        }
    }

    TEST_CASE("view, dictionary and selection slices share their storage") {
        const Rows rows = rows_for(true);
        Series view = view_of(rows);
        Series v{dftu_series_slice(view.handle(), 4, 12)};
        CHECK(v.handle()->blobs.get() == view.handle()->blobs.get());

        Series dict = strings_of(rows, TypeId::String).dictionary_encode();
        Series d{dftu_series_slice(dict.handle(), 4, 12)};
        CHECK(d.handle()->child().get() == dict.handle()->child().get());

        Series sel =
            selection_over(strings_of(rows, TypeId::String), scatter());
        Series s{dftu_series_slice(sel.handle(), 4, 12)};
        CHECK(s.handle()->child().get() == sel.handle()->child().get());
    }

    TEST_CASE("a bool slice sums like the gathered column") {
        for (bool nulls : {false, true}) {
            Series base = bool_of(nulls);
            for (std::int64_t offset = 0; offset <= 17; ++offset)
                for (int pick = 0; pick < 6; ++pick) {
                    const std::int64_t len = length_for(offset, pick);
                    CAPTURE(offset);
                    CAPTURE(len);
                    Series got{dftu_series_slice(base.handle(), offset, len)};
                    Series want = base.take(range(offset, len));
                    CHECK(dftu_utils_test::ok(got.sum()).i64() ==
                          dftu_utils_test::ok(want.sum()).i64());
                }
        }
    }

    TEST_CASE("a nested slice equals a gather of the same rows") {
        for (const Case& c : nested_cases()) {
            CAPTURE(c.name);
            for (std::int64_t offset = 0; offset <= 17; ++offset)
                for (int pick = 0; pick < 6; ++pick) {
                    const std::int64_t len = length_for(offset, pick);
                    CAPTURE(offset);
                    CAPTURE(len);
                    const Series got{
                        dftu_series_slice(c.col.handle(), offset, len)};
                    const Series want = c.col.take(range(offset, len));
                    REQUIRE(got.valid());
                    CHECK(got.length() == len);
                    CHECK(got.encoding() == Encoding::Flat);
                    CHECK(got.data_type() == want.data_type());
                    CHECK(got.null_count() == want.null_count());
                    CHECK(test_types::nested_texts(got) ==
                          test_types::nested_texts(want));
                    check_whole_children(*got.handle());
                }
        }
    }

    TEST_CASE("a nested slice of a slice outlives both") {
        for (Case& c : nested_cases()) {
            CAPTURE(c.name);
            const auto want =
                test_types::nested_texts(c.col.take(range(8, 11)));
            Series outer{dftu_series_slice(c.col.handle(), 5, 25)};
            c.col = Series{};
            REQUIRE(outer.valid());
            const Series inner{dftu_series_slice(outer.handle(), 3, 11)};
            outer = Series{};
            REQUIRE(inner.valid());
            CHECK(test_types::nested_texts(inner) == want);
            check_whole_children(*inner.handle());
        }
    }

    TEST_CASE("a nested slice shares the values of its children") {
        const auto off = list_offsets<std::int32_t>();
        const Series list = list_over(items_of(int64_of(false), ITEMS), false);
        const Series got{dftu_series_slice(list.handle(), 9, 17)};
        REQUIRE(got.valid());
        CHECK(got.child(0).data<std::int64_t>() ==
              list.child(0).data<std::int64_t>() + off[9]);
        const Series head{dftu_series_slice(list.handle(), 0, 17)};
        REQUIRE(head.valid());
        CHECK(head.offsets() == list.offsets());

        const Series fixed =
            fixed_list_over(items_of(int64_of(false), 2 * N), 2, false);
        const Series pairs{dftu_series_slice(fixed.handle(), 9, 17)};
        REQUIRE(pairs.valid());
        CHECK(pairs.child(0).data<std::int64_t>() ==
              fixed.child(0).data<std::int64_t>() + 18);

        dstd::Vector<Series> fields;
        fields.push_back(int64_of(false));
        const Series row = Series::structs({"i"}, std::move(fields));
        const Series rows{dftu_series_slice(row.handle(), 9, 17)};
        REQUIRE(rows.valid());
        CHECK(rows.child(0).data<std::int64_t>() ==
              row.child(0).data<std::int64_t>() + 9);
    }

    TEST_CASE("rows with no items keep none of the other rows") {
        constexpr std::int64_t ITEMS_A_ROW = 1024;
        constexpr std::size_t SMALL = 256;
        dstd::Vector<std::int32_t> off{0, 0};
        for (std::int32_t i = 1; i < 8; ++i)
            off.push_back(i * static_cast<std::int32_t>(ITEMS_A_ROW));
        for (const Case& c : many_items(7 * ITEMS_A_ROW)) {
            CAPTURE(c.name);
            const Series list = Series::list(off, c.col.share());
            REQUIRE(test_types::kept_block_bytes(*list.handle()) > 4 * SMALL);
            dstd::Vector<Series> parts;
            for (int i = 0; i < 2; ++i) parts.push_back(list.share());
            const Series chunks =
                dftu_utils_test::ok(chunked_column(std::move(parts)));
            dstd::Vector<Series> fields;
            fields.push_back(list.share());
            const Series row = Series::structs({"l"}, std::move(fields));
            const Series deep =
                Series::list(dstd::Vector<std::int32_t>{0, 1, 8}, list.share());
            for (const Series* base : {&list, &chunks, &row, &deep}) {
                const Series want = base->take(Idx{0}).materialize();
                for (const Series& got :
                     {base->slice(0, 1), run_of(*base, 0, 1)}) {
                    REQUIRE(got.valid());
                    CHECK(got.length() == 1);
                    CHECK(got.data_type() == base->data_type());
                    CHECK(test_types::nested_texts(got) ==
                          test_types::nested_texts(want));
                    CHECK(test_types::kept_block_bytes(*got.handle()) < SMALL);
                }
                const Series none = base->slice(3, 0);
                REQUIRE(none.valid());
                CHECK(none.length() == 0);
                CHECK(none.data_type() == base->data_type());
                CHECK(test_types::kept_block_bytes(*none.handle()) < SMALL);
                CHECK(none.slice(0, 0).valid());
            }
        }
    }

    TEST_CASE("a take shares the items of a run only when they are many") {
        // The first two rows of nine have 901 of 7901 items.
        constexpr std::int64_t ITEMS_IN_ALL = 7901;
        dstd::Vector<std::int32_t> off{0, 1};
        for (std::int32_t i = 0; i < 8; ++i) off.push_back(901 + i * 1000);
        for (const Case& c : many_items(ITEMS_IN_ALL)) {
            CAPTURE(c.name);
            const Series list = Series::list(off, c.col.share());
            const Series few = run_of(list, 0, 2);
            CHECK(test_types::kept_block_bytes(*few.handle()) <
                  test_types::kept_block_bytes(*list.handle()) / 4);
            CHECK(test_types::nested_texts(few) ==
                  test_types::nested_texts(list.slice(0, 2)));
        }
        const Series ints = many_items(ITEMS_IN_ALL).front().col.share();
        const Series list = Series::list(off, ints.share());
        // Two rows of nine, with a quarter of the items.
        const Series many = run_of(list, 1, 2);
        CHECK(many.child(0).data<std::int64_t>() ==
              ints.data<std::int64_t>() + 1);
        dstd::Vector<Series> parts;
        for (int i = 0; i < 2; ++i) parts.push_back(list.share());
        const Series chunks =
            dftu_utils_test::ok(chunked_column(std::move(parts)));
        const Series some = run_of(chunks, 1, 3);
        CHECK(some.child(0).data<std::int64_t>() ==
              ints.data<std::int64_t>() + 1);
    }

    TEST_CASE("a slice cuts a child that is shown whole and starts late") {
        // One outer row over the one inner row, which shows the last of two
        // items.
        const Series items = Series::flat_i64(Idx{10, 20}.data(), 2);
        const Series inner =
            Series::list(dstd::Vector<std::int32_t>{1, 2}, items.share());
        const Series outer =
            Series::list(dstd::Vector<std::int32_t>{0, 1, 1}, inner.share());
        dstd::Vector<Series> fields;
        fields.push_back(inner.share());
        const Series row = Series::structs({"l"}, std::move(fields));
        const dstd::Vector<dstd::String> want = test_types::nested_texts(outer);
        for (const std::int64_t len : {1, 2}) {
            const Series got = outer.slice(0, len);
            REQUIRE(got.valid());
            check_whole_children(*got.handle());
            CHECK(test_types::nested_texts(got) ==
                  dstd::Vector<dstd::String>(want.begin(), want.begin() + len));
        }
        check_whole_children(*row.slice(0, 1).handle());
        // A child that needs no cut is the same one.
        const Series whole =
            Series::list(dstd::Vector<std::int32_t>{0, 2, 2}, items.share());
        CHECK(whole.slice(0, 2).handle()->child() == whole.handle()->child());
    }

    TEST_CASE("a slice of no rows needs no offsets") {
        for (const TypeId type : {TypeId::List, TypeId::LargeList}) {
            auto* col = new dftu_series();
            col->type = type;
            col->set_child(
                adopt_series(strings_of({}, TypeId::String).release()));
            const Series none{col};
            const Series got{dftu_series_slice(none.handle(), 0, 0)};
            REQUIRE(got.valid());
            CHECK(got.length() == 0);
            CHECK(got.data_type() == none.data_type());
            check_whole_children(*got.handle());
        }
    }

    TEST_CASE("a column with a constant one below it has no slice") {
        Series one = strings_of({Row("a")}, TypeId::String);
        one.handle()->encoding = Encoding::Constant;
        one.handle()->length = 4;
        CHECK(dftu_series_slice(one.handle(), 0, 2) == nullptr);
        dstd::Vector<Series> fields;
        fields.push_back(std::move(one));
        const Series row = Series::structs({"a"}, std::move(fields));
        for (const std::int64_t len : {0, 2, 4})
            CHECK(dftu_series_slice(row.handle(), 0, len) == nullptr);
        CHECK(dftu_series_slice(nullptr, 0, 2) == nullptr);
    }

    TEST_CASE("frame slice, head and tail equal take for every layout") {
        DataFrame df;
        for (const Case& c : cases()) {
            df.names.push_back(dstd::SharedString{c.name});
            df.columns.push_back(c.col.share());
        }
        dstd::Vector<std::int32_t> off{0};
        dstd::Vector<std::int64_t> vals;
        for (std::int64_t i = 0; i < N; ++i) {
            for (std::int64_t k = 0; k < i % 4; ++k) vals.push_back(i * 10 + k);
            off.push_back(static_cast<std::int32_t>(vals.size()));
        }
        df.names.push_back(dstd::SharedString{"list"});
        df.columns.push_back(Series::list(
            off, Series::flat_i64(vals.data(),
                                  static_cast<std::int64_t>(vals.size()))));

        auto same = [&](const DataFrame& got, std::int64_t offset,
                        std::int64_t len) {
            DataFrame want = df.take(range(offset, len));
            REQUIRE(got.num_columns() == want.num_columns());
            CHECK(got.names == want.names);
            CHECK(got.num_rows() == len);
            for (std::size_t c = 0; c < got.num_columns(); ++c) {
                CAPTURE(got.names[c]);
                if (got.columns[c].type() == TypeId::List) {
                    CHECK(got.columns[c].length() == want.columns[c].length());
                    const std::int32_t* go = got.columns[c].offsets();
                    const std::int32_t* wo = want.columns[c].offsets();
                    for (std::int64_t i = 0; i <= len; ++i)
                        CHECK(go[i] - go[0] == wo[i] - wo[0]);
                    Series gv = got.columns[c].child(0);
                    Series wv = want.columns[c].child(0);
                    for (std::int64_t i = 0; i < go[len] - go[0]; ++i)
                        CHECK(gv.data<std::int64_t>()[go[0] + i] ==
                              wv.data<std::int64_t>()[wo[0] + i]);
                } else {
                    CHECK(reprs(got.columns[c]) == reprs(want.columns[c]));
                    CHECK(got.columns[c].null_count() ==
                          want.columns[c].null_count());
                }
            }
        };
        same(df.slice(6, 19), 6, 19);
        same(df.head(9), 0, 9);
        same(df.tail(11), N - 11, 11);
        same(df.slice(5, 0), 5, 0);
    }

    TEST_CASE("lazy filter and with_column over string layouts match eager") {
        const Rows rows = rows_for(true);
        DataFrame df = test_types::frame(
            {"i", "flat", "view", "dict"}, int64_of(false),
            strings_of(rows, TypeId::String), view_of(rows),
            strings_of(rows, TypeId::String).dictionary_encode());

        DataFrame lazy = dftu_utils_test::ok(
            dftracer::utils::default_runtime()
                .submit(df.lazy()
                            .filter(col(0) > std::int64_t{10})
                            .with_column("j", col(0) + col(0))
                            .collect(7))
                .get());

        dstd::Vector<const Series*> in;
        for (const Series& c : df.columns) in.push_back(&c);
        DataFrame kept =
            df.filter(dftu_utils_test::eval_ok(col(0) > std::int64_t{10}, in));
        dstd::Vector<const Series*> kin;
        for (const Series& c : kept.columns) kin.push_back(&c);
        DataFrame want = kept.with_column("j", dftu_utils_test::eval_ok(
                                                   col(0) + col(0), kin))
                             .value();

        REQUIRE(lazy.num_columns() == want.num_columns());
        CHECK(lazy.names == want.names);
        for (std::size_t c = 0; c < lazy.num_columns(); ++c) {
            CAPTURE(lazy.names[c]);
            CHECK(reprs(lazy.columns[c]) == reprs(want.columns[c]));
        }
    }

    TEST_CASE("eval of a string expression past one chunk equals the kernel") {
        constexpr std::int64_t M = 70001;
        Rows rows;
        for (std::int64_t i = 0; i < M; ++i)
            rows.push_back(i % 11 == 4 ? Row() : Row(POOL[(i * 5) % 7]));
        for (int layout = 0; layout < 3; ++layout) {
            Series s = strings_of(rows, TypeId::String);
            if (layout == 1) s = view_of(rows);
            if (layout == 2) s = s.dictionary_encode();
            dstd::Vector<const Series*> in{&s};
            Series got = dftu_utils_test::eval_ok(
                expr_str_pred(StrPredOp::Contains, expr_col(0), "name"), in);
            Series want = s.str_contains("name");
            REQUIRE(got.length() == want.length());
            CHECK(got.null_count() == want.null_count());
            for (std::int64_t i = 0; i < M; ++i) {
                REQUIRE(got.is_null(i) == want.is_null(i));
                if (!got.is_null(i)) REQUIRE(repr(got, i) == repr(want, i));
            }
        }
    }
}
