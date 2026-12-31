// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dftracer/utils/arrow/arrow.h>
#include <dftracer/utils/arrow/schema_reconcile.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <nanoarrow/nanoarrow.h>
#include <span_list.h>
#include <task_result.h>

#include <limits>
#include <nanoarrow/nanoarrow.hpp>

using namespace dftracer::utils;
using namespace dftracer::utils::arrow;
using namespace dftracer::utils::dataframe;

namespace {

/// A one-row, one-column frame named "x": the batch a Python consumer would
/// hand the reconciler.
arrow::Batch one_row(dstd::StringView type, std::int64_t i64, double f64) {
    Series column =
        type == "int64" ? Series::flat_i64(&i64, 1) : Series::flat_f64(&f64, 1);
    DataFrame frame;
    frame.names.push_back(dstd::SharedString{"x"});
    frame.columns.push_back(std::move(column));
    return dftu_utils_test::ok(arrow::to_arrow(frame));
}

struct View {
    ArrowArrayView view;
    View(ArrowType type, const ArrowArray* array) {
        ArrowArrayViewInitFromType(&view, type);
        REQUIRE(ArrowArrayViewSetArray(&view, array, nullptr) == NANOARROW_OK);
    }
    ~View() { ArrowArrayViewReset(&view); }
};

}  // namespace

TEST_CASE("a column whose type differs from the locked one goes to _extra") {
    auto first = one_row("int64", 7, 0.0);
    auto second = one_row("float64", 0, 1.5);

    SchemaReconciler reconciler;
    reconciler.merge(first.schema());
    reconciler.merge(second.schema());
    REQUIRE(reconciler.finalize() == 0);

    ArrowArray same{};
    REQUIRE(reconciler.reconcile(first.schema(),
                                 const_cast<ArrowArray*>(first.array()),
                                 &same) == 0);
    {
        View x(NANOARROW_TYPE_INT64, same.children[0]);
        CHECK(ArrowArrayViewGetIntUnsafe(&x.view, 0) == 7);
        View extra(NANOARROW_TYPE_STRING, same.children[1]);
        CHECK(ArrowArrayViewIsNull(&extra.view, 0));
    }
    same.release(&same);

    ArrowArray other{};
    REQUIRE(reconciler.reconcile(second.schema(),
                                 const_cast<ArrowArray*>(second.array()),
                                 &other) == 0);
    {
        View x(NANOARROW_TYPE_INT64, other.children[0]);
        CHECK(ArrowArrayViewIsNull(&x.view, 0));
        View extra(NANOARROW_TYPE_STRING, other.children[1]);
        REQUIRE_FALSE(ArrowArrayViewIsNull(&extra.view, 0));
        const ArrowStringView text =
            ArrowArrayViewGetStringUnsafe(&extra.view, 0);
        CHECK(dstd::StringView(text.data,
                               static_cast<std::size_t>(text.size_bytes)) ==
              "{\"x\":1.5}");
    }
    other.release(&other);
}

TEST_CASE("_extra keeps every digit of a double and stays JSON") {
    const double inf = std::numeric_limits<double>::infinity();
    const auto text_of = [](double value) {
        const auto first = one_row("int64", 7, 0.0);
        const auto second = one_row("float64", 0, value);
        SchemaReconciler reconciler;
        reconciler.merge(first.schema());
        REQUIRE(reconciler.finalize() == 0);
        ArrowArray out{};
        REQUIRE(reconciler.reconcile(second.schema(),
                                     const_cast<ArrowArray*>(second.array()),
                                     &out) == 0);
        dstd::String text;
        {
            View extra(NANOARROW_TYPE_STRING, out.children[1]);
            const ArrowStringView v =
                ArrowArrayViewGetStringUnsafe(&extra.view, 0);
            text = dstd::String(dstd::StringView(
                v.data, static_cast<std::size_t>(v.size_bytes)));
        }
        out.release(&out);
        return text;
    };
    CHECK(text_of(0.1234567890123) == "{\"x\":0.1234567890123}");
    CHECK(text_of(9007199254740991.0) == "{\"x\":9007199254740991}");
    CHECK(text_of(inf) == "{\"x\":9e999}");
    CHECK(text_of(-inf) == "{\"x\":-9e999}");
    CHECK(text_of(std::numeric_limits<double>::quiet_NaN()) == "{\"x\":null}");
}

namespace {

/// `other` reconciled under `reconciler`, which is finalized: the result's
/// schema and array, and a validated view of them.
struct Reconciled {
    Reconciled(SchemaReconciler& reconciler, const arrow::Batch& other) {
        REQUIRE(reconciler.copy_schema(schema.get()) == 0);
        REQUIRE(reconciler.reconcile(other.schema(),
                                     const_cast<ArrowArray*>(other.array()),
                                     &out) == 0);
        ArrowError error{};
        REQUIRE(ArrowArrayViewInitFromSchema(&view, schema.get(), &error) ==
                NANOARROW_OK);
        REQUIRE(ArrowArrayViewSetArray(&view, &out, &error) == NANOARROW_OK);
        CHECK(ArrowArrayViewValidate(&view, NANOARROW_VALIDATION_LEVEL_FULL,
                                     &error) == NANOARROW_OK);
    }
    Reconciled(const Reconciled&) = delete;
    Reconciled& operator=(const Reconciled&) = delete;
    ~Reconciled() {
        ArrowArrayViewReset(&view);
        if (out.release != nullptr) out.release(&out);
    }

    nanoarrow::UniqueSchema schema;
    ArrowArray out{};
    ArrowArrayView view{};
};

/// A struct frame with one list column "l" over `child`.
arrow::Batch list_batch(Series child) {
    const dstd::Vector<std::int32_t> off{0, 2};
    DataFrame frame;
    frame.names.push_back(dstd::SharedString{"l"});
    frame.columns.push_back(Series::list(off, std::move(child)));
    return dftu_utils_test::ok(arrow::to_arrow(frame));
}

Series two_strings() {
    dstd::Vector<dstd::String> values;
    values.push_back(dstd::String("p"));
    values.push_back(dstd::String("q"));
    return Series::strings(values);
}

/// Merges `locked` and reconciles `other` under it; true when the column "l"
/// of the result is `other`'s, moved in.
bool moves_under(arrow::Batch locked, arrow::Batch other) {
    SchemaReconciler reconciler;
    reconciler.merge(locked.schema());
    REQUIRE(reconciler.finalize() == 0);
    const Reconciled result(reconciler, other);
    return !ArrowArrayViewIsNull(result.view.children[0], 0);
}

}  // namespace

TEST_CASE("a list column whose child layout differs goes to _extra") {
    auto dictionary = [] { return two_strings().dictionary_encode(); };
    CHECK_FALSE(
        moves_under(list_batch(dictionary()), list_batch(two_strings())));
    CHECK_FALSE(
        moves_under(list_batch(two_strings()), list_batch(dictionary())));
    CHECK(moves_under(list_batch(dictionary()), list_batch(dictionary())));
    CHECK(moves_under(list_batch(two_strings()), list_batch(two_strings())));
}

namespace {

/// A dictionary<int32, utf8> schema named `name`.
void dictionary_child(ArrowSchema* s, dstd::CStringView name) {
    // A fixed size list already made its child; free it before the new one.
    if (s->release != nullptr) s->release(s);
    REQUIRE(ArrowSchemaInitFromType(s, NANOARROW_TYPE_INT32) == NANOARROW_OK);
    REQUIRE(ArrowSchemaSetName(s, name.c_str()) == NANOARROW_OK);
    REQUIRE(ArrowSchemaAllocateDictionary(s) == NANOARROW_OK);
    REQUIRE(ArrowSchemaInitFromType(s->dictionary, NANOARROW_TYPE_STRING) ==
            NANOARROW_OK);
}

}  // namespace

TEST_CASE("a missing struct or fixed size list of dictionaries fills valid") {
    // Locked: x int64, s struct<a: dict>, f fixed_size_list[2]<dict>.
    nanoarrow::UniqueSchema locked;
    ArrowSchemaInit(locked.get());
    REQUIRE(ArrowSchemaSetTypeStruct(locked.get(), 3) == NANOARROW_OK);
    REQUIRE(ArrowSchemaInitFromType(locked->children[0],
                                    NANOARROW_TYPE_INT64) == NANOARROW_OK);
    REQUIRE(ArrowSchemaSetName(locked->children[0], "x") == NANOARROW_OK);
    ArrowSchema* s = locked->children[1];
    ArrowSchemaInit(s);
    REQUIRE(ArrowSchemaSetTypeStruct(s, 1) == NANOARROW_OK);
    REQUIRE(ArrowSchemaSetName(s, "s") == NANOARROW_OK);
    dictionary_child(s->children[0], "a");
    ArrowSchema* f = locked->children[2];
    ArrowSchemaInit(f);
    REQUIRE(ArrowSchemaSetTypeFixedSize(f, NANOARROW_TYPE_FIXED_SIZE_LIST, 2) ==
            NANOARROW_OK);
    REQUIRE(ArrowSchemaSetName(f, "f") == NANOARROW_OK);
    dictionary_child(f->children[0], "item");

    SchemaReconciler reconciler;
    reconciler.merge(locked.get());
    REQUIRE(reconciler.finalize() == 0);

    const arrow::Batch other = one_row("int64", 7, 0.0);
    const Reconciled r(reconciler, other);
    const ArrowSchema* out_schema = r.schema.get();
    CHECK(ArrowArrayViewGetIntUnsafe(r.view.children[0], 0) == 7);
    CHECK(ArrowArrayViewIsNull(r.view.children[1], 0));
    CHECK(ArrowArrayViewIsNull(r.view.children[2], 0));
    CHECK(dstd::StringView(out_schema->children[1]->name) == "s");
    CHECK(dstd::StringView(out_schema->children[1]->children[0]->name) == "a");
    CHECK(dstd::StringView(out_schema->children[2]->name) == "f");
    // Each code under a null parent is in range of its dictionary.
    const ArrowArray* a = r.out.children[1]->children[0];
    const ArrowArray* item = r.out.children[2]->children[0];
    CHECK(a->length == 1);
    CHECK(a->dictionary->length >= 1);
    CHECK(item->length == 2);
    CHECK(item->dictionary->length >= 1);
}

namespace {

/// `rows` as a column "v" that comes after the schema is locked: the text that
/// _extra has for each row, or the error of the first value with none.
dstd::Result<dstd::Vector<dstd::String>> late_texts(const Series& rows) {
    const auto first = one_row("int64", 7, 0.0);
    SchemaReconciler reconciler;
    reconciler.merge(first.schema());
    REQUIRE(reconciler.finalize() == 0);
    DataFrame frame;
    frame.names.push_back(dstd::SharedString{"v"});
    frame.columns.push_back(rows.share());
    const auto late = dftu_utils_test::ok(arrow::to_arrow(frame));
    ArrowArray out{};
    if (reconciler.reconcile(
            late.schema(), const_cast<ArrowArray*>(late.array()), &out) != 0) {
        if (out.release != nullptr) out.release(&out);
        return dstd::Unexpected(
            dstd::Error(dstd::Condition::InvalidArgument,
                        dstd::String(reconciler.last_error())));
    }
    dstd::Vector<dstd::String> texts;
    {
        View extra(NANOARROW_TYPE_STRING, out.children[1]);
        for (std::int64_t i = 0; i < out.length; ++i) {
            const auto text = ArrowArrayViewGetStringUnsafe(&extra.view, i);
            texts.emplace_back(dstd::StringView(
                text.data, static_cast<std::size_t>(text.size_bytes)));
        }
    }
    out.release(&out);
    return texts;
}

/// A late column of `type` and the text of its last value.
struct LateCase {
    dstd::StringView name;
    Series rows;
    dstd::StringView last;
};

dstd::Vector<LateCase> late_cases() {
    using namespace test_types;
    using dftu_utils_test::span_of;
    dstd::Vector<LateCase> out;
    const auto add = [&](dstd::StringView name, Series rows,
                         dstd::StringView last) {
        out.push_back(LateCase{name, std::move(rows), last});
    };
    const auto ints = [](dstd::Span<const std::int64_t> values) {
        return make_fixed<std::int64_t>(TypeId::Int64, values);
    };
    const Series numbers = ints(span_of<std::int64_t>({1, 7}));
    for (const TypeId t :
         {TypeId::Int8, TypeId::Int16, TypeId::Int32, TypeId::Int64,
          TypeId::Uint8, TypeId::Uint16, TypeId::Uint32, TypeId::Uint64,
          TypeId::Float16, TypeId::Float32, TypeId::Float64})
        add(type_name(t), numbers.cast(t), "7");
    add("bool", numbers.cast(TypeId::Bool), "true");
    add("half", make_float16(span_of<float>({1.0F, 0.5F})), "0.5");

    const Cells words{dstd::String("a"),
                      dstd::String("a \"text\" longer than a view")};
    const dstd::StringView quoted = "\"a \\\"text\\\" longer than a view\"";
    add("string", make_string(words), quoted);
    add("large string", make_large_utf8(words), quoted);
    add("string view", make_joined_views<TypeId::String>(words), quoted);
    add("dictionary", make_string(words).dictionary_encode(), quoted);
    add("dictionary of int64 codes", make_few_used_by_int64(words), quoted);
    add("json",
        make_string({dstd::String("5"), dstd::String("[\"x\"]")}).as_json(),
        "[\"x\"]");

    add("date32",
        make_fixed<std::int32_t>(TypeId::Date32,
                                 span_of<std::int32_t>({1, 19000})),
        "19000");
    add("date64",
        make_fixed<std::int64_t>(TypeId::Date64,
                                 span_of<std::int64_t>({1, 86400000})),
        "86400000");
    add("time32",
        make_temporal<std::int32_t>(
            TypeId::Time32, span_of<std::int32_t>({1, 9}), TimeUnit::Milli),
        "9");
    add("time64",
        make_temporal<std::int64_t>(
            TypeId::Time64, span_of<std::int64_t>({1, 9}), TimeUnit::Nano),
        "9");
    add("duration",
        make_temporal<std::int64_t>(
            TypeId::Duration, span_of<std::int64_t>({1, -9}), TimeUnit::Micro),
        "-9");
    add("timestamp",
        make_timestamp(span_of<std::int64_t>({1, 1700000000000000})),
        "1700000000000000");

    add("decimal128", make_decimal128(span_of<std::int64_t>({1, -1234}), 38, 2),
        "\"-12.34\"");
    add("decimal256", make_decimal256(span_of<std::int64_t>({1, 5}), 40, 3),
        "\"0.005\"");
    add("decimal of a negative scale",
        make_decimal128(span_of<std::int64_t>({1, 12}), 38, -2), "\"1200\"");

    const dstd::Vector<std::int32_t> offsets{0, 1, 3};
    add("list", Series::list(offsets, ints(span_of<std::int64_t>({1, 2, 3}))),
        "[2,3]");
    add("list of dictionaries",
        Series::list(offsets, make_string({dstd::String("p"), dstd::nullopt,
                                           dstd::String("q")})
                                  .dictionary_encode()),
        "[null,\"q\"]");
    add("large list",
        make_large_list_i64(span_of<dstd::Vector<std::int64_t>>({{1}, {2, 3}})),
        "[2,3]");
    add("fixed size list",
        make_fixed_size_list_i64(
            span_of<dstd::Vector<std::int64_t>>({{1, 2}, {3, 4}})),
        "[3,4]");
    dstd::Vector<Series> fields;
    fields.push_back(numbers.share());
    fields.push_back(make_string(words));
    add("struct", Series::structs({"n", "a \"b\""}, std::move(fields)),
        "{\"n\":7,\"a \\\"b\\\"\":\"a \\\"text\\\" longer than a view\"}");
    add("map",
        make_map_string_i64(
            span_of<dstd::Vector<dstd::Pair<dstd::String, std::int64_t>>>(
                {{{"a", 1}}, {{"b", 2}, {"c", 3}}})),
        "[{\"key\":\"b\",\"value\":2},{\"key\":\"c\",\"value\":3}]");
    return out;
}

}  // namespace

TEST_CASE("a late column of each type keeps its values in _extra") {
    for (const LateCase& late : late_cases()) {
        CAPTURE(late.name);
        const auto want = dstd::fmt<"{}{}{}">("{\"v\":", late.last, "}");
        const auto whole = late_texts(late.rows);
        REQUIRE(whole.has_value());
        REQUIRE(whole->size() == 2);
        CHECK((*whole)[1] == want);
        // A batch that starts at a later row of the same buffers.
        Series rest = late.rows.slice(1, 1);
        // Nested columns have no slice.
        const std::int64_t second[] = {1};
        if (!rest.valid()) rest = late.rows.take(second);
        const auto part = late_texts(rest);
        REQUIRE(part.has_value());
        REQUIRE(part->size() == 1);
        CHECK((*part)[0] == want);
    }
}

TEST_CASE("a late value with no JSON form is an error, and a null is null") {
    using namespace test_types;
    const Cells bytes{dstd::nullopt, dstd::String("\xff")};
    const dstd::String fixed[] = {dstd::String("\xff\xfe")};
    for (const auto& rows :
         {make_binary(bytes), make_large_binary(bytes),
          make_joined_views<TypeId::Binary>(bytes),
          make_fixed_size_binary(fixed, 2),
          Series::list(dstd::Vector<std::int32_t>{0, 2}, make_binary(bytes))}) {
        CAPTURE(type_name(rows.type()));
        const auto texts = late_texts(rows);
        REQUIRE_FALSE(texts.has_value());
        CHECK(texts.error().message().find("column 'v'") !=
              dstd::StringView::npos);
        CHECK(texts.error().message().find("no JSON form") !=
              dstd::StringView::npos);
    }
    const auto nulls = late_texts(Series::nulls(TypeId::Binary, 1));
    REQUIRE(nulls.has_value());
    CHECK((*nulls)[0] == "{\"v\":null}");
}
