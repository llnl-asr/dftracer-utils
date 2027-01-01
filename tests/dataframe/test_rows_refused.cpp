// SPDX-License-Identifier: MIT
// An operation that keeps some rows of a column hears each refusal of the heap:
// it gives an OutOfMemory error with its own name, never wrong rows, and the
// same call works right after.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/cap_guard.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/native_sample.h>
#include <dataframe/op_inputs.h>
#include <dataframe/plain_blocks_list.h>
#include <dataframe/plan_inputs.h>
#include <dataframe/refuse_steps.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dataframe/lazy/hash_arena.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <span_list.h>
#include <sys/mman.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <numeric>
#include <type_traits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::op_inputs;

namespace {

class FourThreads {
   public:
    FourThreads() {
        ::setenv("DFTRACER_UTILS_THREADS", "4", 1);
        install_runtime_parallel_backend();
    }
    ~FourThreads() { set_parallel_backend(nullptr, nullptr); }
    FourThreads(const FourThreads&) = delete;
    FourThreads& operator=(const FourThreads&) = delete;
};

#if defined(__EMSCRIPTEN__)
constexpr bool IS_WASM = true;
#else
constexpr bool IS_WASM = false;
#endif

/// The step of the cases that take too long only in WebAssembly.
constexpr int wasm_step(int step) { return IS_WASM ? step : 1; }

/// Whether a run takes long: the debug heap reads each block that it ever held
/// whenever it drains, so the calls of a case cost their square there.
bool is_slow() { return IS_WASM || memory::detail::debug_enabled(); }

/// The other runs refuse each request of a case, and the slow ones each
/// `step`-th.
int slow_step(int step) { return is_slow() ? step : 1; }

/// An operation over one input. `name` starts the text of its error.
struct Rows {
    dstd::StringView name;
    dstd::Result<Series> (*series)(const Input& in);
    dstd::Result<DataFrame> (*frame)(const Input& in);
};

/// A table with a column of each layout.
DataFrame every_kind(std::int64_t rows) {
    DataFrame out;
    for (const Kind& kind : KINDS) {
        const Series column = kind.make(rows);
        out.names.emplace_back(kind.name);
        out.columns.push_back(column.has_index() ? column.without_index()
                                                 : column.share());
    }
    return out;
}

std::int64_t some(const Input& in) { return in.x.length() * 3 / 4; }

constexpr Rows ROWS[] = {
    {"take", [](const Input& in) { return try_take(in.x, in.rows); },
     [](const Input& in) { return try_take("take", in.table, in.rows); }},
    {"filter", [](const Input& in) { return try_filter(in.x, in.mask); },
     [](const Input& in) {
         Series positions;
         return try_filter("filter", in.table, in.table_mask, positions, 0);
     }},
    {"slice",
     [](const Input& in) {
         return named("slice", try_slice(*in.x.handle(), 3, some(in)));
     },
     [](const Input& in) { return try_slice("slice", in.table, 3, some(in)); }},
    {"head", [](const Input& in) { return try_head(in.x, some(in)); }, nullptr},
    {"tail", [](const Input& in) { return try_tail(in.x, some(in)); }, nullptr},
    {"reverse", [](const Input& in) { return try_reverse(in.x); }, nullptr},
    {"sample", [](const Input& in) { return try_sample(in.x, some(in), 7); },
     nullptr},
    {"drop_nulls", [](const Input& in) { return try_drop_nulls(in.x); },
     nullptr},
    {"drop_nans", [](const Input& in) { return try_drop_nans(in.x); }, nullptr},
};

struct Seen {
    int calls = 0;
    int refused = 0;
    /// Calls that gave the right rows without the memory they were refused.
    int went_on = 0;
};

/// Runs `op` with the request `nth` refused. False when it made fewer.
template <class T>
bool refuse(dstd::StringView name, dstd::Result<T> (*op)(const Input&),
            const Input& in, dstd::StringView want, int nth, Seen& seen) {
    CAPTURE(nth);
    bool was_refused = false;
    {
        const dstd::Result<T> got = [&] {
            const RefuseNth hook(nth);
            dstd::Result<T> out = op(in);
            was_refused = hook.was_refused();
            return out;
        }();
        ++seen.calls;
        if (got) {
            dstd::String rows;
            append_rows(rows, *got);
            REQUIRE((rows == want));
            if (was_refused) ++seen.went_on;
        } else {
            ++seen.refused;
            REQUIRE(was_refused);
            REQUIRE(got.error().is(dstd::Condition::OutOfMemory));
            REQUIRE(got.error().message().starts_with(
                dstd::fmt<"{}: no memory for ">(name)));
        }
    }
    if (!was_refused) return false;
    dstd::String again;
    append_rows(again, dftu_utils_test::ok(op(in)));
    REQUIRE((again == want));
    return true;
}

/// Every request of `op` over `in` in turn, or only each `step`th.
template <class T>
void refuse_each(dstd::StringView name, dstd::Result<T> (*op)(const Input&),
                 const Input& in, int step, Seen& seen) {
    CAPTURE(name);
    const auto made = op(in);
    REQUIRE(made);
    if constexpr (std::is_same_v<T, Series>)
        if (!made->valid()) return;  // the kind has no slice
    dstd::String want;
    append_rows(want, *made);
    for (int nth = 0; refuse(name, op, in, want, nth, seen); nth += step) {
    }
}

void refuse_all(std::int64_t rows, int step, Seen& seen) {
    for (const Kind& kind : KINDS) {
        const Input in(kind, rows);
        CAPTURE(kind.name);
        for (const Rows& op : ROWS) {
            refuse_each(op.name, op.series, in, step, seen);
            if (op.frame) refuse_each(op.name, op.frame, in, step, seen);
        }
    }
}

}  // namespace

TEST_CASE("a refused request ends a row operation with its name") {
    Seen seen;
    refuse_all(3000, 1, seen);
    MESSAGE("calls ", seen.calls, " refused ", seen.refused, " went on ",
            seen.went_on);
    CHECK(seen.refused > 500);
}

TEST_CASE("a refusal on one of four threads ends the whole operation") {
    const FourThreads threads;
    Seen seen;
    refuse_all(70'000, 4, seen);
    MESSAGE("calls ", seen.calls, " refused ", seen.refused, " went on ",
            seen.went_on);
    CHECK(seen.refused > 200);
}

namespace {

/// What one call of an operation gave.
struct Outcome {
    bool was_run = false;
    dstd::String rows;
    dstd::Optional<dstd::Error> error;
};

Outcome outcome_of(const OpCall& call) {
    Outcome out;
    RefusalScope refusals;
    out.was_run = call.run([&out](const auto& made) {
        using Made = std::remove_cvref_t<decltype(made)>;
        // The requests of the reader are not the operation's to refuse.
        const memory::detail::EndingScope reading;
        if constexpr (std::is_same_v<Made, dftu_series*>) {
            append_rows(out.rows, Series{dftu_series_share(made)});
        } else if constexpr (std::is_same_v<Made, dftu_dataframe*>) {
            append_rows(out.rows, dataframe_handle_view(made));
        } else if (made.kind == DFTU_SCALAR_TAG_ERR) {
            out.error = reduction_result(made).error();
        } else {
            dstd::fmt_append<"{} {}">(out.rows, made.kind, made.value.u);
        }
    });
    auto left = refusals.take();
    if (!out.error) out.error = std::move(left);
    return out;
}

/// Whether an error may call the operation `leaf` by `name`: `add_scalar` is
/// `add` to its caller, and an operation made of others names the one it runs.
bool is_name_of(dstd::StringView name, dstd::StringView leaf) {
    struct Made {
        dstd::StringView leaf;
        dstd::StringView part;
    };
    constexpr Made MADE[] = {{"union", "concat"},
                             {"union", "unique"},
                             {"drop_duplicates", "unique"},
                             {"column_op", "reverse"},
                             {"reduce", "max"},
                             {"reduce", "group_by"},
                             {"format64", "hex64_format"},
                             {"parse64", "hex64_parse"}};
    for (const Made& m : MADE)
        if (leaf == m.leaf && name == m.part) return true;
    return !name.empty() && leaf.starts_with(name);
}

/// Refuses each request of `op` in turn, or only each `step`th. Gives the
/// number of refused calls.
int refuse_op(const dftu_op_desc* op, const Input& in, int step) {
    const OpCall call(op, in);
    const Outcome whole = outcome_of(call);
    if (!whole.was_run) return 0;
    const dstd::StringView name = op->name;
    const dstd::StringView leaf = name.substr(name.rfind('.') + 1);
    int refused = 0;
    for (int nth = 0;; nth += step) {
        CAPTURE(nth);
        bool was_refused = false;
        const Outcome got = [&] {
            const RefuseNth hook(nth);
            Outcome out = outcome_of(call);
            was_refused = hook.was_refused();
            return out;
        }();
        if (got.was_run) {
            CHECK((got.rows == whole.rows));
        } else {
            ++refused;
            CHECK(was_refused);
            CHECK(got.error.has_value());
            if (!got.error) continue;
            CHECK(got.error->is(dstd::Condition::OutOfMemory));
            const dstd::StringView text = got.error->message();
            CHECK_MESSAGE(
                (text.find(": no memory for ") != dstd::StringView::npos &&
                 is_name_of(text.substr(0, text.find(':')), leaf)),
                text);
            CHECK((outcome_of(call).rows == whole.rows));
        }
        if (!was_refused) return refused;
    }
}

/// Runs @ref refuse_op for each operation that data/plain_blocks.txt knows to
/// have no plain place on the layout `kind`.
int refuse_clean(const Kind& kind, std::int64_t rows, int step) {
    const auto places = known_places();
    CAPTURE(kind.name);
    const Input in(kind, rows);
    int refused = 0;
    for (std::uint32_t i = 0; i < dftu_op_count(); ++i) {
        const dftu_op_desc* const op = dftu_op_at(i);
        if (dftu_op_find(op->name) != op) continue;
        const auto known = places.find(dstd::fmt<"{} {}">(op->name, kind.name));
        if (known == places.end() || known->second != 0) continue;
        CAPTURE(op->name);
        refused += refuse_op(op, in, step);
    }
    return refused;
}

}  // namespace

TEST_CASE("a refused request of any clean operation gives its error") {
    constexpr int STEP = wasm_step(4);
    int refused = 0;
    for (const Kind& kind : KINDS) refused += refuse_clean(kind, 300, STEP);
    MESSAGE("refused calls ", refused);
    CHECK(refused > 5000 / STEP);
}

TEST_CASE("a refusal on one of four threads gives the error of the operation") {
    const FourThreads threads;
    constexpr int STEP = wasm_step(4);
    int refused = 0;
    for (const Kind& kind : KINDS)
        if (kind.name == "float_nulls" || kind.name == "few_texts")
            refused += refuse_clean(kind, 70'000, 17 * STEP);
    MESSAGE("refused calls ", refused);
    CHECK(refused > 100 / STEP);
}

TEST_CASE("a refusal that nobody asked for is not seen by a later scope") {
    const Input in(KINDS[0], 2000);
    {
        const RefuseNth hook(0);
        CHECK(dftu_series_reverse(in.x.handle()) == nullptr);
        CHECK(hook.was_refused());
    }
    RefusalScope outer;
    CHECK_FALSE(outer.take());
    {
        RefusalScope inner;
        const RefuseNth hook(0);
        CHECK(dftu_series_reverse(in.x.handle()) == nullptr);
        CHECK(inner.take());
    }
    CHECK_FALSE(outer.take());
}

TEST_CASE("a take past the end gives no table with a missing column") {
    const DataFrame one = test_types::frame({"v"}, test_types::i64s({7}));
    dftu_dataframe* const table = dataframe_handle_wrap(one.share());
    const std::int64_t past = 1;
    CHECK(dftu_dataframe_take(table, &past, 1) == nullptr);
    dftu_dataframe_free(table);
}

TEST_CASE("a take of more list items than the offsets address is refused") {
    constexpr std::int64_t ITEMS = std::int64_t{1} << 16;
    constexpr std::int64_t ROWS_TAKEN = std::int64_t{1} << 15;
    const dstd::Vector<std::int32_t> offsets{0,
                                             static_cast<std::int32_t>(ITEMS)};
    const Series lists = Series::list(
        offsets, test_types::i64s(dstd::Vector<std::int64_t>(ITEMS, 1)));
    const dstd::Vector<std::int64_t> rows(ROWS_TAKEN, 0);
    // The first request it makes is refused, so no case holds these items.
    const RefuseNth hook(0);
    const dstd::Result<Series> taken = try_take(lists, rows);
    REQUIRE_FALSE(taken);
    CHECK_FALSE(taken.error().is(dstd::Condition::OutOfMemory));
}

TEST_CASE("the first or last rows of a column need no list of rows") {
    const Input in(KINDS[0], 2000);
    const RefuseNth hook(0);
    for (const bool is_tail : {false, true}) {
        const dstd::Result<Series> run =
            is_tail ? try_tail(in.x, 1500) : try_head(in.x, 1500);
        REQUIRE(run);
        CHECK(run->length() == 1500);
    }
    CHECK_FALSE(hook.was_refused());
}

TEST_CASE("unique with no way to give an error reads no refused result") {
    const Series x = few_ints(2000);
    for (const bool keeps_order : {true, false})
        for (int nth = 0; nth < 40; ++nth) {
            const RefuseNth hook(nth);
            const Series values = unique(x, keeps_order);
            REQUIRE(values.valid());
            CHECK(values.length() == 7);
            CHECK(nunique(x) == 7);
        }
}

TEST_CASE("a sort with no room gives no view of memory a caller may write") {
    constexpr std::int64_t N = 2000;
    const dstd::Vector<std::int64_t> cells = backwards(N);
    const DataFrame lent = test_types::frame(
        {"v"}, flat_over(TypeId::Int64,
                         borrow_buffer(cells.data(),
                                       cells.size() * sizeof(std::int64_t),
                                       nullptr, memory::Block::Kind::Lent),
                         N));
    int refused = 0;
    for (int nth = 0;; ++nth) {
        CAPTURE(nth);
        const RefuseNth hook(nth);
        const auto sorted = lent.sort_by("v");
        if (!hook.was_refused()) break;
        if (sorted) {
            CHECK(sorted->columns[0].is_flat());
            continue;
        }
        ++refused;
        CHECK(sorted.error().is(dstd::Condition::OutOfMemory));
    }
    CHECK(refused > 0);
}

TEST_CASE("a C entry of a column refuses a null operand") {
    const Series x = test_types::i64s({1, 2, 3});
    const std::int64_t row = 0;
    CHECK(dftu_series_materialize(nullptr) == nullptr);
    CHECK(dftu_series_take(nullptr, &row, 1) == nullptr);
    CHECK(dftu_series_take(x.handle(), nullptr, 1) == nullptr);
    CHECK(dftu_series_take(x.handle(), &row, -1) == nullptr);
    CHECK(dftu_series_filter(nullptr, x.handle()) == nullptr);
    CHECK(dftu_series_filter(x.handle(), nullptr) == nullptr);
    CHECK(dftu_series_filter_gt(nullptr, i64_scalar(1)) == nullptr);
    dftu_dataframe* const table =
        dataframe_handle_wrap(test_types::frame({"v"}, x.share()));
    CHECK(dftu_dataframe_take(nullptr, &row, 1) == nullptr);
    CHECK(dftu_dataframe_take(table, nullptr, 1) == nullptr);
    CHECK(dftu_dataframe_take(table, &row, -1) == nullptr);
    dftu_dataframe_free(table);
}

TEST_CASE("a refused materialize gives NULL and the error") {
    const Series view = views(2000);
    RefusalScope refusals;
    const RefuseNth hook(0);
    CHECK(dftu_series_materialize(view.handle()) == nullptr);
    CHECK(refusals.take());
}

TEST_CASE("drop_nans of a table drops the NaN of a float16 column") {
    const double nan = std::nan("");
    const Series half = test_types::f64s({1, nan, 3, 4}).cast(TypeId::Float16);
    REQUIRE(half.type() == TypeId::Float16);
    const DataFrame t = test_types::frame({"h", "d"}, half.share(),
                                          test_types::f64s({1, 2, nan, 4}));
    CHECK(half.drop_nans().length() == 3);
    const auto kept = dftu_utils_test::ok(t.drop_nans());
    CHECK(kept.num_rows() == 2);
    CHECK(cell_to_string(kept.columns[1], 1) ==
          cell_to_string(test_types::f64s({4}), 0));
    CHECK(half.is_nan().arg_true().length() == 1);
    CHECK(half.fill_nan(2.0).drop_nans().length() == 4);
    CHECK(half.na_mask().arg_true().length() == 1);
    CHECK(half.is_finite().arg_true().length() == 3);
}

TEST_CASE("a refused request of an expression gives its error") {
    const Series text = chunked_text_nulls(300);
    const Series other = texts(300);
    const Series number = few_ints(300);
    const Series list = lists(300);
    const Series* const inputs[] = {&text, &other, &number, &list};
    const Expr t = expr_col(0), o = expr_col(1), n = expr_col(2),
               l = expr_col(3);
    const Expr shown = expr_convert(ConvertOp::String, n);
    const Expr texts_of[] = {t, o, shown};
    const Expr numbers_of[] = {n, expr_str_size(o, true)};
    struct Case {
        const char* name;
        Expr root;
    };
    const Case cases[] = {
        {"index", expr_str_fn(StrFn::Index, o, nullptr, "-")},
        {"rindex", expr_str_fn(StrFn::Rindex, o, nullptr, "-")},
        {"get", expr_str_fn(StrFn::Get, t, nullptr, {}, {}, -2)},
        {"slice_replace",
         expr_str_fn(StrFn::SliceReplace, t, nullptr, "zz", {}, 2, 5)},
        {"cat", expr_str_fn(StrFn::Cat, t, &o, "+", "?")},
        {"wrap", expr_str_fn(StrFn::Wrap, t, nullptr, {}, {}, 9)},
        {"normalize", expr_str_fn(StrFn::Normalize, t)},
        {"title", expr_str_map(StrMapOp::Title, t)},
        {"replace", expr_str_replace(t, "text", "word", false)},
        {"replace_col", expr_str_replace_col(t, shown, o)},
        {"substr_col", expr_str_substr_col(t, n, &n)},
        {"concat", expr_concat(texts_of)},
        {"coalesce", expr_coalesce(texts_of)},
        {"least text", expr_extreme(texts_of, true)},
        {"least number", expr_extreme(numbers_of, true)},
        {"select", expr_select(expr_is_null(t), o, t)},
        {"is_in", expr_is_in(o, texts(20))},
        {"to text", expr_convert(ConvertOp::Json, t)},
        {"power", expr_pow(n, n)},
        {"compare", expr_cmp_expr(CmpOp::Lt, t, o)},
        {"list_get", expr_list_get(l, 1)},
        {"list_sum", expr_list_sum(l)},
    };
    for (const Case& c : cases) {
        CAPTURE(c.name);
        // A window refused once runs again.
        CHECK(refuse_steps([&] { return eval(c.root, inputs); },
                           RefuseNth::Which::AndLater) > 0);
    }
}

TEST_CASE("index with no room to look for a missing text gives no -1") {
    const Series text = Series::strings(dstd::Vector<dstd::String>{"a-", "b"});
    const Series* const inputs[] = {&text};
    for (const StrFn fn : {StrFn::Index, StrFn::Rindex}) {
        const Expr root = expr_str_fn(fn, expr_col(0), nullptr, "-");
        REQUIRE_FALSE(eval(root, inputs));
        for (int nth = 0;; ++nth) {
            CAPTURE(nth);
            const RefuseNth hook(nth, RefuseNth::Which::AndLater);
            CHECK_FALSE(eval(root, inputs));
            if (!hook.was_refused()) break;
        }
    }
}

TEST_CASE("a refused label or value step gives its error") {
    constexpr std::int64_t N = 500;
    const auto labelled = [](Series values, std::int64_t from) {
        return test_types::labelled(
            std::move(values),
            test_types::i64s(each_row<std::int64_t>(
                N, [&](std::int64_t i) { return i + from; })));
    };
    const Series a = labelled(ints(N), 0);
    const Series b = labelled(few_ints(N), 0);
    const Series moved = labelled(few_ints(N), 7);
    const Series mixed_labels = test_types::labelled(ints(N), ints(N));
    const Series named = test_types::labelled(ints(N), texts(N));
    const Series named_back = test_types::labelled(ints(N), texts(N).reverse());
    CHECK(refuse_steps([&] { return a.add(b); }) > 0);
    CHECK(refuse_steps([&] { return a.add(moved); }) > 0);
    CHECK(refuse_steps([&] { return a.sub(mixed_labels); }) > 0);
    CHECK(refuse_steps([&] { return named.mul(named_back); }) > 0);
    CHECK(refuse_steps([&] { return a.where(most_rows(N), b); }) > 0);
    const Series x = labelled(texts(N), 0);
    const Series y = labelled(long_texts(N), 0);
    CHECK(refuse_steps([&] { return x.str_cat(y); }) > 0);
    const Series keys[] = {moved.index_level(0)};
    CHECK(refuse_steps([&] { return x.reindex(keys, {}, Series{}); }) > 0);
}

TEST_CASE("a refused request of a join of any kind gives its error") {
    constexpr std::int64_t N = 400;
    const DataFrame left = table_of(texts(N));
    const DataFrame right = left.slice(N / 4, N / 2);
    DataFrame other_types = right.share();
    other_types.columns[0] = right.columns[0].cast(TypeId::Float64);
    other_types.columns[1] = right.columns[1].cast(TypeId::Uint64);
    const auto refuse = [&](const DataFrame& to, dstd::StringView key,
                            JoinHow how) {
        CAPTURE(key);
        CAPTURE(static_cast<int>(how));
        const dstd::String on[] = {dstd::String(key)};
        CHECK(refuse_steps([&] { return left.join(to, on, how); },
                           RefuseNth::Which::One, "join") > 0);
    };
    for (const JoinHow how :
         {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer,
          JoinHow::Semi, JoinHow::Anti, JoinHow::Nest}) {
        for (const char* key : {"id", "k", "x"}) refuse(right, key, how);
        for (const char* key : {"id", "k"}) refuse(other_types, key, how);
    }
    const auto looked_up = [](const DataFrame& from, dstd::StringView key) {
        const std::size_t at = key == "id" ? 0 : 5;
        return test_types::frame({dstd::String(key), "more"},
                                 from.columns[at].share(),
                                 from.columns[2].share());
    };
    for (const char* key : {"id", "x"})
        refuse(looked_up(right, key), key, JoinHow::Lookup);
    refuse(looked_up(other_types, "id"), "id", JoinHow::Lookup);
    const dstd::Vector<dstd::String> none;
    CHECK(
        refuse_steps(
            [&] { return left.join(right.slice(0, 3), none, JoinHow::Cross); },
            RefuseNth::Which::One, "join") > 0);
}

TEST_CASE("a refused request of a lookup that spills gives its error") {
    constexpr std::int64_t N = 400;
    const DataFrame left = table_of(texts(N));
    const DataFrame right = test_types::frame(
        {"id", "more"}, left.columns[0].slice(0, N / 2), texts(N / 2));
    const dstd::String on[] = {dstd::String("id")};
    // The index fits and the rows do not.
    const ConfigGuard guard(CapGuard::with(0, 24 << 10));
    const std::uint64_t written = common::spill_bytes().written;
    CHECK(refuse_steps([&] { return left.join(right, on, JoinHow::Lookup); },
                       RefuseNth::Which::One, "join") > 0);
    CHECK(common::spill_bytes().written > written);
}

TEST_CASE("a refused copy of a side with unknown types gives its error") {
    constexpr std::int64_t N = 40;
    const DataFrame base = test_types::frame({"id", "v"}, ints(N), few_ints(N));
    const auto side = [](const DataFrame& rows) {
        return LazyFrame::scan(dstd::make_shared<test_types::UntypedSource>(
            dstd::Span<const DataFrame>(&rows, 1), 2));
    };
    for (const Kind& kind : KINDS) {
        CAPTURE(kind.name);
        const Series v = kind.make(N);
        // A FLAT column is kept as it is.
        if (v.is_flat()) continue;
        const DataFrame variant =
            test_types::frame({"id", "v"}, ints(N), v.share());
        const LazyFrame plan =
            side(base).compare_agg(side(variant), 1).memory_budget(1 << 30);
        const auto run = [&] {
            auto out = default_runtime().submit(plan.collect(N)).get();
            default_runtime().wait_all();
            return out;
        };
        // What a first run keeps for the later ones is not of the plan.
        dftu_utils_test::ok(run());
        check_no_ending([&] { dftu_utils_test::ok(run()); });
        CHECK(refuse_steps(run) > 0);
    }
}

TEST_CASE("a build side goes on after it had no room for another key type") {
    constexpr std::int64_t N = 400;
    const DataFrame ids = test_types::frame({"id"}, ints(N));
    const DataFrame reals =
        test_types::frame({"id"}, ints(N).cast(TypeId::Float64));
    const auto rows_of = [](const DataFrame& frame) {
        dstd::String out;
        append_rows(out, frame);
        return out;
    };
    const auto make = [&] {
        return dftu_utils_test::ok(
            HashJoin::make(ids.share(), {"id"}, {"id"}, JoinHow::Inner, "_r"));
    };
    const dstd::String want = rows_of(dftu_utils_test::ok(make().probe(ids)));
    const dstd::String want_reals =
        rows_of(dftu_utils_test::ok(make().probe(reals)));
    int refused = 0;
    for (int nth = 0;; ++nth) {
        CAPTURE(nth);
        HashJoin join = make();
        bool was_refused = false;
        {
            const RefuseNth hook(nth);
            const auto got = join.probe(reals);
            was_refused = hook.was_refused();
            refused += !got;
        }
        CHECK(rows_of(dftu_utils_test::ok(join.probe(ids))) == want);
        CHECK(rows_of(dftu_utils_test::ok(join.probe(reals))) == want_reals);
        if (!was_refused) break;
    }
    CHECK(refused > 0);
}

TEST_CASE("a right join that was refused gives its error again") {
    constexpr std::int64_t N = 400;
    const DataFrame left = test_types::frame({"id", "l"}, ints(N), texts(N));
    const DataFrame right =
        test_types::frame({"id", "r"}, ints(N / 2), bools(N / 2));
    for (const JoinHow how : {JoinHow::Right, JoinHow::Outer}) {
        CAPTURE(static_cast<int>(how));
        int refused = 0;
        for (int nth = 0;; ++nth) {
            CAPTURE(nth);
            HashJoin join = dftu_utils_test::ok(
                HashJoin::make(right.share(), {"id"}, {"id"}, how, "_r"));
            bool was_refused = false;
            dstd::Optional<dstd::Error> error;
            {
                const RefuseNth hook(nth);
                const auto probed = join.probe(left);
                if (!probed) error = probed.error();
                was_refused = hook.was_refused();
            }
            const auto rest = join.flush(left.names, left.columns);
            CHECK(rest.has_value() == !error.has_value());
            if (error) {
                ++refused;
                const auto again = join.probe(left);
                REQUIRE_FALSE(again.has_value());
                CHECK(again.error().message() == error->message());
                if (!rest) CHECK(rest.error().message() == error->message());
            }
            if (!was_refused) break;
        }
        CHECK(refused > 0);
    }
}

TEST_CASE("a slice in a join by value can be refused") {
    constexpr std::int64_t N = 400;
    const DataFrame left = test_types::frame({"id", "l", "v"}, ints(N),
                                             bools(N), floats_with_nulls(N));
    const DataFrame right = test_types::frame({"id", "r"}, ints(N), ints(N));
    for (const JoinHow how : {JoinHow::Lookup, JoinHow::Nest}) {
        CAPTURE(static_cast<int>(how));
        CHECK(refuse_steps(
                  [&]() -> dstd::Result<DataFrame> {
                      DFTRACER_UTILS_TRY(HashJoin join,
                                         HashJoin::make(right.share(), {"id"},
                                                        {"id"}, how, "m"));
                      ProbePlace at;
                      dstd::Vector<DataFrame> parts;
                      while (at.left < N) {
                          DFTRACER_UTILS_TRY(DataFrame part,
                                             join.probe_some(left, at, 4096));
                          parts.push_back(std::move(part));
                      }
                      CHECK(parts.size() > 1);
                      return std::move(parts.back());
                  },
                  RefuseNth::Which::One, "join") > 0);
        HashJoin join = dftu_utils_test::ok(
            HashJoin::make(right.share(), {"id"}, {"id"}, how, "m"));
        ProbePlace at;
        check_no_ending([&] {
            while (at.left < N)
                dftu_utils_test::ok(join.probe_some(left, at, 4096));
        });
    }
}

TEST_CASE("no slice of a plan ends the process") {
    constexpr std::int64_t N = 1000;
    // Not a multiple of 8, so that a slice of nulls or of bools is a copy.
    constexpr std::int64_t MORSEL = 101;
    constexpr std::uint64_t SMALL = 4096;
    DataFrame table = table_of(floats_with_nulls(N));
    table.names.push_back(dstd::SharedString{"flag"});
    table.columns.push_back(bools(N));
    const LazyFrame plan = table.lazy();
    const dstd::Vector<dstd::String> names = dstd::to_strings(table.names);
    const auto stream = [](const LazyFrame& lazy) {
        CHECK(!test_types::morsels(lazy, MORSEL).empty());
    };
    const auto check = [&](dstd::StringView name, const LazyFrame& lazy) {
        for (const std::uint64_t budget : {memory::NO_SPILL_BUDGET, SMALL}) {
            CAPTURE(name);
            CAPTURE(budget);
            const LazyFrame bounded = lazy.memory_budget(budget);
            // What a first run keeps for the later ones is not of the plan.
            stream(bounded);
            check_no_ending([&] { stream(bounded); }, "5slice");
        }
    };
    const dstd::Vector<GroupAgg> aggs{{Agg::Sum, "x", "sx"},
                                      {Agg::Count, "flag", "n"}};
    check("scan", plan);
    check("sort", plan.sort_by("id"));
    check("sort by floats", plan.sort_by("x"));
    check("group_by", plan.group_by({"k"}).agg(aggs));
    check("group_by_dynamic", plan.group_by_dynamic("ts", 70, 70, aggs));
    check("transform", dftu_utils_test::ok(plan.group_by({"few"}).cumsum()));
    check("unpivot", plan.unpivot({"id", "flag"}, {"x", "y"}));
    check("cross join",
          plan.join(table.slice(0, 7).lazy(), dstd::Vector<dstd::String>{},
                    JoinHow::Cross));
    check("nest join", plan.join(table.lazy(), {"k"}, JoinHow::Nest, "m"));
    check("outer join", plan.join(table.lazy(), {"k"}, JoinHow::Outer));

    const auto column_op = [&](dstd::StringView op, std::int64_t option) {
        OpArgs args;
        args.str(1, "x").str(2, op).str(3, "");
        args.scalar(4, to_scalar(option)).scalar(5, to_scalar(std::int64_t{0}));
        args.str(6, "");
        return plan.frame_op("dftu.frame.column_op", args, {}, names);
    };
    check("cumsum", column_op("dftu.series.cumsum", 0));
    check("shift", column_op("dftu.series.shift", 5));
    const dftu_series* const column = table.columns.back().handle();
    OpArgs with;
    with.str(1, "flag").series(2, column);
    check("with_column",
          plan.frame_op("dftu.frame.with_column", with, {}, names));

    const char* const part[] = {"few"};
    const char* const order[] = {"ts"};
    dftu_window_spec lag{};
    lag.func = static_cast<int>(WindowFunc::Lag);
    lag.value = "x";
    lag.out = "w";
    lag.param.offset = 2;
    OpArgs window_args;
    window_args.strlist(1, {}).strlist(2, order).winlist(3, {&lag, 1});
    dstd::Vector<dstd::String> with_w = names;
    with_w.emplace_back("w");
    check("window", plan.sort_by("ts").frame_op("dftu.frame.window",
                                                window_args, {}, with_w));
    window_args.strlist(1, part);
    check("window by key",
          plan.frame_op("dftu.frame.window", window_args, {}, with_w));
}

namespace {

coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> parts_of(
    LazyFrame plan, std::int64_t max_rows) {
    dstd::Vector<DataFrame> out;
    auto parts = plan.stream(max_rows);
    while (true) {
        auto part = co_await parts.next();
        if (!part) break;
        if (!*part) co_return (*part).error();
        out.push_back(std::move(**part));
    }
    co_return out;
}

/// Refuses one request of a run of each plan, for each request in turn; with a
/// `spread` above 0 the later ones are ever further apart. The run gives the
/// rows of one with room, or the refusal with the name of a step. Gives the
/// number of refused runs.
int refuse_plans(const Kind& kind, std::uint64_t budget, int spread) {
    constexpr std::int64_t TABLE_ROWS = 600;
    constexpr std::int64_t MORSEL = 101;
    const Input in(kind, TABLE_ROWS);
    int refused = 0;
    for (const PlanCase& each : PLANS) {
        CAPTURE(each.name);
        const LazyFrame plan = each.make(in.table).memory_budget(budget);
        const auto run = [&] {
            auto out = default_runtime().submit(parts_of(plan, MORSEL)).get();
            default_runtime().wait_all();
            return out;
        };
        const auto want = sorted_rows(dftu_utils_test::ok(run()));
        bool was_refused = true;
        for (int nth = 0; was_refused;
             nth += 1 + (spread == 0 ? 0 : nth / spread)) {
            CAPTURE(nth);
            const auto got = [&] {
                const RefuseNth hook(nth);
                auto out = run();
                was_refused = hook.was_refused();
                return out;
            }();
            if (got) {
                CHECK(sorted_rows(*got) == want);
                continue;
            }
            ++refused;
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
            const dstd::StringView text = got.error().message();
            CHECK_MESSAGE(
                text.find(": no memory for ") != dstd::StringView::npos, text);
        }
    }
    return refused;
}

}  // namespace

TEST_CASE("a refused request of a plan gives its rows or a named error") {
    const int spread = is_slow() ? 16 : 0;
    const int refused = refuse_plans(KINDS[2], memory::NO_SPILL_BUDGET, spread);
    MESSAGE("refused runs ", refused);
    CHECK(refused > 1000);
}

TEST_CASE("a refused request of a plan with many small files is heard") {
    const int spread = (is_slow() ? 4 : 8) / wasm_step(2);
    const int refused = refuse_plans(KINDS[3], 4096, spread);
    MESSAGE("refused runs ", refused);
    CHECK(refused > 500 / wasm_step(2));
}

TEST_CASE("a refused request of a plan with a few files is heard") {
    const int spread = (is_slow() ? 4 : 8) / wasm_step(2);
    const int refused = refuse_plans(KINDS[2], 16384, spread);
    MESSAGE("refused runs ", refused);
    CHECK(refused > 500 / wasm_step(2));
}

TEST_CASE("a refused request of any window function gives its error") {
    constexpr std::int64_t N = 400;
    constexpr std::int64_t BEFORE = 3;
    const DataFrame table = table_of(floats_with_nulls(N));
    const dstd::String part[] = {"few"};
    const dstd::String order[] = {"ts"};
    for (const char* value : {"id", "x"}) {
        CAPTURE(value);
        for (int f = 0; f < static_cast<int>(WindowFunc::FrameUdaf); ++f) {
            CAPTURE(f);
            WindowColumn w;
            w.func = static_cast<WindowFunc>(f);
            w.out = "w";
            w.set_value(value);
            w.set_time("ts");
            w.set_end("end");
            w.set_by("k");
            if (is_offset_func(w.func)) w.params.offset = BEFORE;
            if (is_frame_func(w.func))
                w.params.frame = {0, BEFORE, 0, WindowFrameMode::Rows, 0.5};
            if (w.func == WindowFunc::Rate) w.params.rate = {false};
            if (w.func == WindowFunc::Sessionize) w.params.session = {15, 0};
            CHECK(refuse_steps(
                      [&] {
                          return window(table, part, order,
                                        dstd::Span<const WindowColumn>(&w, 1));
                      },
                      RefuseNth::Which::One, "window") > 0);
        }
    }
}

namespace {

/// The keys and the folds of dftu_series_group_by, or the refusal it left.
dstd::Result<DataFrame> grouped(const Series& keys, const Series& values) {
    constexpr std::int32_t FOLDS = 5;
    RefusalScope refusals;
    dftu_series* key = nullptr;
    dftu_series* folds[FOLDS] = {};
    const std::int32_t count = dftu_series_group_by(
        keys.handle(), values.handle(),
        DFTU_REDUCE_SUM | DFTU_REDUCE_MIN | DFTU_REDUCE_MAX |
            DFTU_REDUCE_COUNT | DFTU_REDUCE_MEAN,
        &key, folds, FOLDS);
    if (auto refused = refusals.take()) {
        CHECK(key == nullptr);
        CHECK(count == 0);
        return *refused;
    }
    REQUIRE(count == FOLDS);
    DataFrame out = test_types::frame({"key"}, Series{key});
    for (dftu_series* const fold : folds) {
        out.names.push_back(dstd::SharedString{"fold"});
        out.columns.push_back(Series{fold});
    }
    return out;
}

/// The largest block of `run()` whose refusal ends the process.
template <class Run>
std::size_t largest_plain_block(Run run) {
    memory::detail::PlainBlocks blocks;
    REQUIRE(run());
    default_runtime().wait_all();
    blocks.stop();
    return blocks.largest();
}

constexpr std::size_t SMALL_BLOCK = std::size_t{32} << 10;

/// A transform in groups by `keys` of a stream of parts, whose columns "v" and
/// "x" get results. The key "n" is an int in the first part and then a float.
LazyFrame transform_plan(dstd::Vector<dstd::String> keys, GroupwiseOp op,
                         std::int64_t rows, std::uint64_t budget) {
    constexpr std::int64_t MANY = 20'000;
    dstd::Vector<std::int64_t> many;
    for (std::int64_t i = 0; i < rows; ++i) many.push_back(i % MANY);
    dstd::Vector<DataFrame> parts;
    for (const TypeId type : {TypeId::Int64, TypeId::Float64})
        parts.push_back(test_types::frame(
            {"n", "few", "text", "id", "many", "v", "x"},
            few_ints(rows).cast(type), few_ints(rows), few_texts(rows),
            ints(rows), Series::flat_i64(many.data(), rows), ints(rows),
            floats_with_nulls(rows)));
    dstd::Vector<dstd::String> names = keys;
    names.emplace_back("v");
    names.emplace_back("x");
    const LazyFrame plan =
        LazyFrame::scan(dstd::make_shared<test_types::PartsSource>(parts, 7));
    return dftu_utils_test::ok(plan.select(names)
                                   .memory_budget(budget)
                                   .group_by(std::move(keys))
                                   .transform(op, 2));
}

dstd::Result<DataFrame> collected(const LazyFrame& plan) {
    auto out = default_runtime().submit(plan.collect()).get();
    default_runtime().wait_all();
    return out;
}

coro::CoroTask<std::int64_t> count_rows(LazyFrame plan) {
    std::int64_t rows = 0;
    auto parts = plan.stream();
    while (true) {
        auto part = co_await parts.next();
        if (!part) break;
        rows += dftu_utils_test::ok(std::move(*part)).num_rows();
    }
    co_return rows;
}

/// The rows of `plan`, whose parts are dropped as they come.
std::int64_t drained(const LazyFrame& plan) {
    const auto rows =
        dftu_utils_test::ok(default_runtime().submit(count_rows(plan)).get());
    default_runtime().wait_all();
    return rows;
}

}  // namespace

TEST_CASE("a refused group by of a column gives its error and no keys") {
    for (const Kind& kind : KINDS) {
        const Series keys = kind.make(300);
        if (!is_orderable_type(keys.type())) continue;
        CAPTURE(kind.name);
        for (const Series& values :
             {few_ints(300), floats_with_nulls(300), chunked_ints(300)})
            CHECK(refuse_steps([&] { return grouped(keys, values); },
                               RefuseNth::Which::One, "group_by") > 0);
    }
    const FourThreads threads;
    constexpr std::int64_t N = 150'000;
    const Series values = chunked_ints(N);
    for (const Series& keys : {few_ints(N), few_texts(N), ints(N)})
        CHECK(refuse_steps([&] { return grouped(keys, values); },
                           RefuseNth::Which::AndLater, "group_by") > 0);
}

TEST_CASE("the groups of a column are in no plain block") {
    constexpr std::int64_t N = 100'000;
    const Series values = ints(N);
    for (const Series& keys : {few_ints(N), ints(N), texts(N)})
        CHECK(largest_plain_block([&] {
                  return grouped(keys, values).has_value();
              }) < SMALL_BLOCK);
}

TEST_CASE("a refused request of a pivot gives its error") {
    const DataFrame table =
        test_types::frame({"text", "n", "v", "word"}, few_texts(300),
                          few_ints(300), ints(300), chunked_text_nulls(300));
    for (const char* agg : {"first", "last", "sum", "mean"}) {
        CAPTURE(agg);
        CHECK(refuse_steps([&] { return pivot(table, "text", "n", "v", agg); },
                           RefuseNth::Which::One, "pivot") > 0);
    }
    CHECK(
        refuse_steps([&] { return pivot(table, "n", "text", "word", "first"); },
                     RefuseNth::Which::AndLater, "pivot") > 0);
}

TEST_CASE("the rows of a pivot are in no plain block") {
    constexpr std::int64_t N = 100'000;
    const DataFrame table =
        test_types::frame({"id", "n", "v"}, ints(N), few_ints(N), ints(N));
    for (const char* agg : {"first", "last"})
        CHECK(largest_plain_block([&] {
                  return pivot(table, "id", "n", "v", agg).has_value();
              }) < SMALL_BLOCK);
}

TEST_CASE("a refused request of a group transform gives its error") {
    const dstd::Vector<dstd::String> keys[] = {
        {"few"}, {"text"}, {"few", "id"}, {"n"}, {"n", "few"}, {"n", "text"}};
    // The slow runs refuse each request of one operation over all keys, and
    // of all operations over one key.
    int at = 0;
    for (const GroupwiseOp op :
         {GroupwiseOp::CumSum, GroupwiseOp::CumMax, GroupwiseOp::CumCount,
          GroupwiseOp::Shift, GroupwiseOp::Diff, GroupwiseOp::FFill})
        for (const auto& by : keys)
            for (const std::uint64_t budget :
                 {memory::NO_SPILL_BUDGET, std::uint64_t{4096}}) {
                CAPTURE(static_cast<int>(op));
                CAPTURE(by.front());
                CAPTURE(by.size());
                CAPTURE(budget);
                const bool is_whole =
                    op == GroupwiseOp::CumSum ||
                    (&by == keys && budget == memory::NO_SPILL_BUDGET);
                const int step = is_whole ? 1 : slow_step(5);
                const LazyFrame plan = transform_plan(by, op, 60, budget);
                CHECK(refuse_steps([&] { return collected(plan); },
                                   RefuseNth::Which::One, {}, step,
                                   at++ % step) > 0);
            }
}

TEST_CASE("a refusal on one of four threads ends a group transform") {
    const FourThreads threads;
    // Each part has the rows of a pass over chunks.
    constexpr std::int64_t N = 140'000;
    int at = 0;
    for (const GroupwiseOp op : {GroupwiseOp::CumSum, GroupwiseOp::CumMax})
        for (const char* key : {"few", "many"}) {
            CAPTURE(static_cast<int>(op));
            CAPTURE(key);
            const int step = op == GroupwiseOp::CumSum ? 1 : slow_step(4);
            const LazyFrame plan =
                transform_plan({key}, op, N, memory::NO_SPILL_BUDGET);
            CHECK(refuse_steps([&] { return collected(plan); },
                               RefuseNth::Which::One, {}, step,
                               at++ % step) > 0);
            CHECK(largest_plain_block([&] {
                      return collected(plan).has_value();
                  }) < SMALL_BLOCK);
        }
}

TEST_CASE("a refused insert of a key leaves no record behind") {
    using lazy_internal::HashArena;
    constexpr std::uint64_t KEYS = 20'000;
    const auto insert = [](HashArena& to, std::uint64_t k) {
        return to.insert(k, dstd::fmt<"a key with the number {}">(k));
    };
    HashArena whole;
    for (std::uint64_t k = 0; k < KEYS; ++k)
        CHECK(insert(whole, k) == HashArena::NEW);
    int refused = 0;
    for (bool was_refused = true; was_refused; refused += was_refused) {
        CAPTURE(refused);
        const RefuseNth hook(refused);
        HashArena keys;
        for (std::uint64_t k = 0; k < KEYS; ++k)
            if (insert(keys, k) == HashArena::REFUSED) {
                CHECK(keys.size() == k);
                CHECK(insert(keys, k) == HashArena::NEW);
            }
        CHECK(keys.bytes() == whole.bytes());
        was_refused = hook.was_refused();
    }
    CHECK(refused > 10);
}

TEST_CASE("the rings of a shift are in no plain block that the parts grow") {
    // Each part has one row, of a new group.
    constexpr std::int64_t PARTS = 4000;
    dstd::Vector<DataFrame> parts;
    for (std::int64_t i = 0; i < PARTS; ++i)
        parts.push_back(test_types::frame({"id", "v"}, Series::flat_i64(&i, 1),
                                          Series::flat_i64(&i, 1)));
    const LazyFrame plan = dftu_utils_test::ok(
        LazyFrame::scan(dstd::make_shared<test_types::PartsSource>(parts, 2))
            .memory_budget(memory::NO_SPILL_BUDGET)
            .group_by({"id"})
            .transform(GroupwiseOp::Shift, 2));
    CHECK(largest_plain_block([&] { return drained(plan) == PARTS; }) <
          SMALL_BLOCK);
}

TEST_CASE("the groups of a transform are in no plain block") {
    constexpr std::int64_t N = 50'000;
    const dstd::Vector<dstd::String> keys[] = {
        {"id"}, {"id", "few"}, {"id", "text"}, {"n", "id"}};
    for (const GroupwiseOp op :
         {GroupwiseOp::CumSum, GroupwiseOp::CumCount, GroupwiseOp::Shift})
        for (const auto& by : keys) {
            CAPTURE(static_cast<int>(op));
            CAPTURE(by.front());
            CAPTURE(by.back());
            const LazyFrame plan =
                transform_plan(by, op, N, memory::NO_SPILL_BUDGET);
            CHECK(largest_plain_block([&] {
                      return collected(plan).has_value();
                  }) < SMALL_BLOCK);
        }
}

TEST_CASE("the extreme of a long frame asks for no plain block a row") {
    const dstd::String order[] = {"ts"};
    const auto plain_bytes = [&](WindowFunc func, std::int64_t rows) {
        // Each row stays a candidate, as every later value is worse.
        dstd::Vector<std::int64_t> values(static_cast<std::size_t>(rows));
        std::iota(values.begin(), values.end(), std::int64_t{0});
        const Series up = Series::flat_i64(values.data(), rows);
        const DataFrame table =
            test_types::frame({"ts", "x"}, up.share(), up.share());
        WindowColumn w;
        w.func = func;
        w.out = "w";
        w.set_value("x");
        w.set_by("x");
        w.params.frame = {0, WINDOW_UNBOUNDED, 0, WindowFrameMode::Rows, 0.5};
        memory::detail::PlainBlocks blocks;
        auto out = window(table, {}, order, {&w, 1});
        blocks.stop();
        const Series least =
            dftu_utils_test::ok(std::move(out)).columns.back().materialize();
        CHECK(least.data<std::int64_t>()[rows - 1] == 0);
        return blocks.total();
    };
    for (const WindowFunc func :
         {WindowFunc::FrameMin, WindowFunc::FrameArgMin}) {
        CAPTURE(static_cast<int>(func));
        plain_bytes(func, 1000);
        CHECK(plain_bytes(func, 80'000) < plain_bytes(func, 10'000) + 10'000);
    }
}

TEST_CASE("a lookup join asks for no block for each equal right row") {
    constexpr std::int64_t KEYS = 1000;
    const auto plain_bytes = [&](std::int64_t rows) {
        dstd::Vector<std::int64_t> keys;
        for (std::int64_t i = 0; i < rows; ++i) keys.push_back(i % KEYS);
        const Series k = Series::flat_i64(keys.data(), rows);
        const DataFrame right =
            test_types::frame({"k", "v"}, k.share(), k.share());
        const DataFrame left =
            test_types::frame({"k"}, Series::flat_i64(keys.data(), KEYS));
        const dstd::String on[] = {"k"};
        memory::detail::PlainBlocks blocks;
        auto out = left.join(right, on, JoinHow::Lookup);
        blocks.stop();
        CHECK(dftu_utils_test::ok(std::move(out)).num_rows() == KEYS);
        return blocks.total();
    };
    plain_bytes(KEYS);
    CHECK(plain_bytes(20 * KEYS) < plain_bytes(2 * KEYS) + 10'000);
}

TEST_CASE("a refused step of a fill or a join by order gives its error") {
    constexpr std::int64_t N = 400;
    const DataFrame table = table_of(floats_with_nulls(N));
    const dstd::String part[] = {"few"};
    const dstd::String values[] = {"id", "x"};
    for (const GapFillMode mode :
         {GapFillMode::None, GapFillMode::Locf, GapFillMode::Linear}) {
        CAPTURE(static_cast<int>(mode));
        CHECK(refuse_steps(
                  [&] {
                      return gap_fill(table, part, "ts", 10, values, mode, {});
                  },
                  RefuseNth::Which::One, "gap_fill") > 0);
    }
    for (const AsofDirection direction :
         {AsofDirection::Backward, AsofDirection::Forward,
          AsofDirection::Nearest}) {
        CAPTURE(static_cast<int>(direction));
        CHECK(
            refuse_steps(
                [&] { return asof(table, table, "ts", part, direction, 5.0); },
                RefuseNth::Which::One, "asof") > 0);
    }
    for (const bool outer : {false, true}) {
        CAPTURE(outer);
        CHECK(refuse_steps(
                  [&] {
                      return interval(table, table, "id", "ts", "end", part,
                                      outer);
                  },
                  RefuseNth::Which::One, "interval") > 0);
    }
}

TEST_CASE("a refused lookup by label gives its error and the next one works") {
    constexpr std::int64_t N = 400;
    const DataFrame table = table_of(ints(N));
    const Series& starts = table.columns[3];
    const Series& ends = table.columns[4];
    const auto check = [&](const Series& level, const Series& wanted,
                           const ReindexOptions& options) {
        const Series keys[] = {wanted.share()};
        // One column for all the calls, so a refused index is built again.
        const Series x = test_types::labelled(ints(N), level.share());
        CHECK(refuse_steps([&] { return x.reindex(keys, options, Series{}); },
                           RefuseNth::Which::One, "reindex") > 0);
    };
    check(ints(N), few_ints(N), {});
    check(texts(N), long_texts(N), {});
    check(chunked_texts(N), texts(N), {});
    check(texts(N), chunked_texts(N), {});
    for (const FillMethod method :
         {FillMethod::Pad, FillMethod::Backfill, FillMethod::Nearest}) {
        CAPTURE(static_cast<int>(method));
        ReindexOptions fill;
        fill.method = method;
        check(starts, ends, fill);
        fill.limit = 1;
        fill.tolerance = 6;
        check(starts, ends, fill);
    }
    int refused = 0;
    for (int nth = 0;; ++nth) {
        CAPTURE(nth);
        const Series x = test_types::labelled(ints(N), texts(N));
        const Series keys[] = {texts(N).reverse()};
        bool was_refused = false;
        const auto found = [&] {
            const RefuseNth hook(nth);
            auto out = x.locate(keys);
            was_refused = hook.was_refused();
            return out;
        }();
        if (!found) {
            ++refused;
            CHECK(found.error().is(dstd::Condition::OutOfMemory));
            CHECK(found.error().message().starts_with("locate: no memory"));
        }
        const auto again = x.locate(keys);
        REQUIRE(again);
        CHECK(dftu_utils_test::listed(again->positions) == backwards(N));
        if (!was_refused) break;
    }
    CHECK(refused > 0);
}

TEST_CASE("a refused join of parts gives its error") {
    constexpr std::int64_t N = 300;
    const auto join = [](std::initializer_list<const Series*> parts) {
        return refuse_steps([&] {
            return concat_columns(
                dstd::Span<const Series* const>(parts.begin(), parts.size()));
        });
    };
    const Series words = texts(N).dictionary_encode();
    const Series others = long_texts(N).dictionary_encode();
    CHECK(join({&words, &others}) > 0);
    // A part whose child starts past its first row, and rows of a view.
    const Series list = lists(N);
    const Series tail = list.tail(N / 2);
    CHECK(join({&tail, &list}) > 0);
    const Series fixed = fixed_lists(N);
    const Series fixed_tail = fixed.tail(N / 2);
    CHECK(join({&fixed_tail, &fixed}) > 0);
    const Series record = structs(N);
    CHECK(join({&record, &record}) > 0);
    const Series whole = ints(N);
    const Series part = floats_with_nulls(N);
    CHECK(join({&whole, &part}) > 0);
}

TEST_CASE("a text past the reach of a view has no room for its copy") {
    constexpr std::int64_t GIB = std::int64_t{1} << 30;
    constexpr std::int64_t TAIL = 20;
    constexpr auto BYTES = static_cast<std::size_t>(2 * GIB + 2 * TAIL);
    // Pages that nobody writes take no memory.
    void* const pages = ::mmap(nullptr, BYTES, PROT_READ,
                               MAP_PRIVATE | MAP_ANON | MAP_NORESERVE, -1, 0);
    REQUIRE(pages != MAP_FAILED);
    {
        const std::int64_t ends[] = {0, GIB, 2 * GIB, 2 * GIB + TAIL,
                                     2 * GIB + 2 * TAIL};
        Series text = flat_over(
            TypeId::LargeString,
            borrow_buffer(pages, BYTES, nullptr, memory::Block::Kind::Lent), 4);
        text.handle()->offsets =
            dftu_utils_test::ok(try_copy_buffer(ends, sizeof(ends)));
        const auto join = [&]() -> dstd::Result<Series> {
            ViewBuilder rows;
            for (int part = 0; part < 2; ++part)
                DFTRACER_UTILS_TRY_VOID(rows.try_append_column(*text.handle()));
            return rows.finish(TypeId::LargeString, false);
        };
        int refused = 0;
        for (int nth = 0;; ++nth) {
            CAPTURE(nth);
            const RefuseNth hook(nth);
            const dstd::Result<Series> joined = join();
            if (!hook.was_refused()) {
                REQUIRE(joined);
                CHECK(joined->string_at(7) ==
                      dstd::String(static_cast<std::size_t>(TAIL), '\0'));
                break;
            }
            REQUIRE(!joined);
            ++refused;
            CHECK(joined.error().is(dstd::Condition::OutOfMemory));
        }
        // The views, and the copies of the four texts at the end.
        CHECK(refused >= 5);
    }
    ::munmap(pages, BYTES);
}

TEST_CASE("a refused write or read of a spilled morsel can be called again") {
    constexpr std::int64_t N = 40;
    const DataFrame table = every_kind(N);
    const dstd::Span<const Series> columns = table.columns;
    const auto next = [](spill::Reader& reader) {
        return dftu_utils_test::run_here(reader.next(0));
    };
    const auto rows_of = [](const dstd::Optional<Morsel>& morsel) {
        REQUIRE(morsel);
        dstd::String rows;
        for (const Series& c : morsel->columns) append_rows(rows, c);
        return rows;
    };
    dstd::String want;
    append_rows(want, table);
    for (const char* const compress : {"off", "on"}) {
        CAPTURE(compress);
        const dftu_utils_test::ScopedEnv env(
            common::constants::SPILL_COMPRESS_ENV, compress);
        int refused_writes = 0;
        int refused_reads = 0;
        bool was_refused = true;
        for (int nth = 0; was_refused; ++nth) {
            CAPTURE(nth);
            spill::Writer writer = dftu_utils_test::ok(spill::Writer::create());
            REQUIRE(writer.write(columns, N));
            const auto second = [&] {
                const RefuseNth hook(nth);
                auto wrote = writer.write(columns, N);
                was_refused = hook.was_refused();
                return wrote;
            }();
            if (!second) {
                ++refused_writes;
                CHECK(second.error().is(dstd::Condition::OutOfMemory));
                REQUIRE(writer.write(columns, N));
            }
            REQUIRE(writer.close());
            const auto reader =
                dftu_utils_test::ok(spill::Reader::open(writer.file()));
            const auto first = [&] {
                const RefuseNth hook(nth);
                auto read = next(*reader);
                was_refused |= hook.was_refused();
                return read;
            }();
            if (first) {
                CHECK(rows_of(*first) == want);
            } else {
                ++refused_reads;
                CHECK(first.error().is(dstd::Condition::OutOfMemory));
                CHECK(rows_of(dftu_utils_test::ok(next(*reader))) == want);
            }
            CHECK(rows_of(dftu_utils_test::ok(next(*reader))) == want);
            CHECK_FALSE(dftu_utils_test::ok(next(*reader)));
        }
        CHECK(refused_writes > 0);
        CHECK(refused_reads > 0);
    }
}

TEST_CASE("a refused step of the bytes of a table gives its error") {
    for (const DataFrame& table :
         {every_kind(40), test_types::native_sample()}) {
        CHECK(refuse_steps([&]() -> dstd::Result<DataFrame> {
                  DFTRACER_UTILS_TRY(const auto bytes, frame_to_native(table));
                  return frame_from_native({bytes.data(), bytes.size()});
              }) > 0);
    }
}

TEST_CASE("a refused pass of a sort by many keys gives its error") {
    constexpr std::int64_t N = 3000;
    // Two keys of 64 bits do not fit in one packed word.
    const auto wide = [](std::int64_t step) {
        return test_types::i64s(each_row<std::int64_t>(N, [&](std::int64_t i) {
            return (i * step % N - N / 2) * (INT64_MAX / N);
        }));
    };
    DataFrame table;
    for (const char* name : {"x", "few", "k"}) table.names.emplace_back(name);
    table.columns.push_back(few_texts(N));
    table.columns.push_back(wide(7));
    table.columns.push_back(wide(11));
    const dstd::String by[] = {"x", "few", "k"};
    CHECK(refuse_steps([&]() -> dstd::Result<DataFrame> {
              RefusalScope refusals;
              auto sorted = table.sort_by_multi(by);
              auto refused = refusals.take();
              if (sorted && refused) return dstd::Unexpected(*refused);
              return sorted;
          }) > 0);
}

TEST_CASE("a refused step of a regex that met its work limit gives its error") {
    // A row that meets the limit takes as long as 1000 others.
    dstd::Vector<dstd::String> rows;
    for (int i = 0; i < 200; ++i)
        rows.push_back(i % 20 == 0 ? dstd::String(60 + i % 9, 'a') + "!"
                                   : dstd::String("aa"));
    const Series text = Series::strings(rows);
    const Series coded = text.dictionary_encode();
    for (const Series* s : {&text, &coded}) {
        CHECK(s->str_findall("^(a|aa)+$").null_count() == 10);
        CHECK(refuse_steps([&] { return s->str_findall("^(a|aa)+$"); },
                           RefuseNth::Which::One, {}, wasm_step(4)) > 0);
    }
}

TEST_CASE("a column that grows gives up its spare room or keeps it") {
    const memory::detail::EndingScope ending;
    int refused = 0;
    for (int nth = 0;; ++nth) {
        CAPTURE(nth);
        const RefuseNth hook(nth);
        GrowingText rows(2, 4096);
        rows.add("one");
        rows.add("two");
        const Series made = std::move(rows).finish();
        if (!hook.was_refused()) break;
        ++refused;
        REQUIRE(made.length() == 2);
        CHECK(made.string_at(1) == "two");
    }
    // The smaller copy is the one request that may be refused here.
    CHECK(refused > 0);
}

TEST_CASE("a number is not made of an operand that has no room") {
    const Series sorted = Series::strings(each_row<dstd::String>(
        2000, [](std::int64_t i) { return dstd::fmt<"{:08}">(i); }));
    const Series view = selection_over(sorted, backwards(2000));
    {
        const RefuseNth hook(0, RefuseNth::Which::AndLater);
        CHECK(dftu_series_is_sorted(view.handle(), 1) == 1);
    }
    RefusalScope refusals;
    const RefuseNth hook(0, RefuseNth::Which::AndLater);
    dftu_series_is_sorted(view.handle(), 1);
    CHECK(refusals.take());
}

TEST_CASE("the error of a refused reduction has one name") {
    int refused = 0;
    for (const Kind& kind : KINDS) {
        CAPTURE(kind.name);
        const Series x = kind.make(2000);
        for (int nth = 0;; ++nth) {
            CAPTURE(nth);
            const RefuseNth hook(nth);
            const dstd::Result<Scalar> least = x.min();
            const bool is_out =
                !least && least.error().is(dstd::Condition::OutOfMemory);
            if (!hook.was_refused()) break;
            if (!is_out) continue;
            ++refused;
            CHECK(least.error().message().starts_with("min: no memory for "));
        }
    }
    CHECK(refused > 0);
}
