// SPDX-License-Identifier: MIT
// A column whose type changes between two parts of the input. A pivot, dummies,
// duplicates and a running count give what they give on the parts as one frame,
// with and without a budget, or an error that names the column.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/nested_cells.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <random>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;
using dftu_utils_test::ok;
using dftu_utils_test::SLOW_BUILD;

namespace {

constexpr std::int64_t BIG = std::int64_t{1} << 53;
constexpr double NOT_A_NUMBER = std::numeric_limits<double>::quiet_NaN();
constexpr std::uint64_t SPILLS = 1;
constexpr std::uint64_t BUDGETS[] = {memory::NO_SPILL_BUDGET,
                                     std::uint64_t{1} << 34, SPILLS};

using Frames = dstd::Vector<DataFrame>;

class FrameParts : public Source {
   public:
    explicit FrameParts(Frames parts)
        : parts_(dstd::make_shared<const Frames>(std::move(parts))) {}

    // A running op runs as a stream where the schema has the types.
    Schema schema() const override {
        Schema s;
        const DataFrame& first = parts_->front();
        for (std::size_t c = 0; c < first.names.size(); ++c)
            s.fields.push_back(Field{dstd::String(first.names[c].view()),
                                     first.columns[c].data_type(), true});
        return s;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<FramePartsCursor>(parts_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    dstd::SharedPtr<const Frames> parts_;
};

// Frames of the key `k`, the group `g`, the number `x` and `more` other keys,
// one a part. `x` is 1, 2, 4, ... over all rows, so a sum shows its rows.
Frames frames(dstd::Span<const Series> keys, std::size_t more = 0) {
    Frames out;
    std::int64_t row = 0;
    for (const Series& key : keys) {
        dstd::Vector<std::int64_t> g, x, same;
        for (std::int64_t i = 0; i < key.length(); ++i, ++row) {
            g.push_back(row % 2);
            x.push_back(std::int64_t{1} << row % 60);
            same.push_back(3);
        }
        DataFrame f;
        const auto put = [&](dstd::StringView name, Series c) {
            f.names.push_back(dstd::SharedString{name});
            f.columns.push_back(std::move(c));
        };
        put("k", key.share());
        put("g", Series::flat_i64(g.data(), key.length()));
        put("x", Series::flat_i64(x.data(), key.length()));
        for (std::size_t m = 0; m < more; ++m)
            put(dstd::fmt<"m{}">(m),
                m == 0
                    ? Series::strings(dstd::Vector<dstd::String>(g.size(), "s"))
                    : Series::flat_i64(same.data(), key.length()));
        out.push_back(std::move(f));
    }
    return out;
}

dstd::Result<DataFrame> as_one(const Frames& parts) {
    dstd::Vector<const DataFrame*> refs;
    for (const DataFrame& p : parts) refs.push_back(&p);
    return concat(refs, ConcatHow::Diagonal);
}

Frames copy_of(const Frames& parts) {
    Frames out;
    for (const DataFrame& p : parts) out.push_back(p.share());
    return out;
}

dstd::Result<DataFrame> run(const LazyFrame& plan) {
    return default_runtime().submit(plan.collect()).get();
}

// An op that holds its input: a pivot of these columns, or one with no index.
struct Op {
    dstd::StringView name;
    dstd::StringView index, on, values;
};

constexpr Op HELD_OPS[] = {
    {"is_duplicated", "", "", ""}, {"to_dummies", "", "", ""},
    {"sum", "k", "g", "x"},        {"last", "k", "g", "x"},
    {"sum", "g", "k", "x"},        {"first", "g", "k", "x"},
    {"first", "g", "m0", "k"},     {"max", "g", "m0", "k"},
    {"sum", "g", "m0", "k"}};

const dstd::Vector<dstd::String>& only_k() {
    static const dstd::Vector<dstd::String> NAMES{"k"};
    return NAMES;
}

dstd::Result<DataFrame> run_lazy(const Op& op, Frames parts,
                                 std::uint64_t budget) {
    const LazyFrame f =
        LazyFrame::scan(dstd::make_shared<FrameParts>(std::move(parts)))
            .memory_budget(budget);
    if (op.name == "is_duplicated")
        return run(f.select(only_k()).is_duplicated());
    if (op.name == "to_dummies") return run(f.to_dummies("k"));
    return run(f.pivot(dstd::String(op.index), dstd::String(op.on),
                       dstd::String(op.values), dstd::String(op.name)));
}

dstd::Result<DataFrame> run_eager(const Op& op, const DataFrame& f) {
    if (op.name == "to_dummies") return f.to_dummies("k");
    if (op.name != "is_duplicated")
        return f.pivot(op.index, op.on, op.values, op.name);
    auto flags = ok(f.select(only_k())).is_duplicated();
    if (!flags) return flags.error();
    DataFrame out;
    out.names.push_back(dstd::SharedString{op.name});
    out.columns.push_back(std::move(*flags));
    return out;
}

// Each row by the exact bytes of its cells.
dstd::Vector<dstd::String> rows_of(const DataFrame& f) {
    dstd::Vector<Series> cols;
    for (const Series& c : f.columns) cols.push_back(c.materialize());
    dstd::Vector<dstd::String> out;
    KeyRefusal refusal;
    for (std::int64_t r = 0; r < f.num_rows(); ++r)
        out.push_back(row_key(cols, r, refusal));
    REQUIRE(!refusal.refused());
    return out;
}

// Rounds a float sum past 2^53, which has other low bits when its rows are
// added in another order.
DataFrame rounded_sums(const DataFrame& f) {
    DataFrame out = f.share();
    for (std::size_t c = 1; c < out.columns.size(); ++c) {
        if (out.columns[c].type() != TypeId::Float64) continue;
        const Series cells = out.columns[c].materialize();
        dstd::Vector<dstd::String> texts;
        for (std::int64_t r = 0; r < cells.length(); ++r)
            texts.push_back(cells.is_null(r) ? dstd::String("null")
                                             : dstd::fmt<"{:.4f}">(
                                                   read_f64(cells, r) / BIG));
        out.columns[c] = Series::strings(texts);
    }
    return out;
}

void check_types(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.columns.size() == want.columns.size());
    for (std::size_t c = 0; c < got.columns.size(); ++c) {
        CAPTURE(c);
        CHECK(got.names[c].view() == want.names[c].view());
        CHECK(got.columns[c].data_type() == want.columns[c].data_type());
        CHECK(got.columns[c].is_json() == want.columns[c].is_json());
    }
}

void check_nested_cells(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 0; c < got.columns.size(); ++c)
        CHECK(nested_texts(got.columns[c]) == nested_texts(want.columns[c]));
}

bool names_k(const dstd::Error& error) {
    return error.is(dstd::Condition::InvalidArgument) &&
           dstd::StringView(error.message()).find("column 'k'") !=
               dstd::StringView::npos;
}

void check_named(const dstd::Error& error) {
    CAPTURE(error.message());
    CHECK(names_k(error));
}

void check_refused(const dstd::Result<DataFrame>& got) {
    REQUIRE(!got.has_value());
    check_named(got.error());
}

constexpr std::size_t MORE_KEYS[] = {0, 1, 4};
constexpr std::size_t SWEPT_OPS = std::size(HELD_OPS) + std::size(MORE_KEYS);
constexpr std::size_t ALL_SPILL = SWEPT_OPS;

// Whether op `at` runs with `budget`. A spilling run makes files, so on the
// input `turn` of a sweep over many only one op spills, each in its turn. A
// slow build runs only that op, with each budget.
bool has_run(std::uint64_t budget, std::size_t at, std::size_t turn) {
    if (turn == ALL_SPILL || turn == at) return true;
    return !SLOW_BUILD && budget != SPILLS;
}

// Runs the ops that hold their input on `keys`, a part each. Whether one gave
// an error that names the column where the collected frame has an answer.
bool check_held(dstd::Span<const Series> keys, std::size_t turn = ALL_SPILL,
                dstd::Span<const Op> ops = HELD_OPS, bool may_refuse = false) {
    bool is_refused = false;
    const Frames parts = frames(keys, 1);
    const dstd::Result<DataFrame> whole = as_one(parts);
    for (std::size_t at = 0; at < ops.size(); ++at)
        for (const std::uint64_t budget : BUDGETS) {
            if (!has_run(budget, at, turn)) continue;
            const Op& op = ops[at];
            CAPTURE(op.name);
            CAPTURE(op.index);
            CAPTURE(op.values);
            CAPTURE(budget);
            const auto got = run_lazy(op, copy_of(parts), budget);
            if (!whole) {
                REQUIRE(!got.has_value());
                check_named(got.error());
                continue;
            }
            const auto want = run_eager(op, *whole);
            if (!got && want && op.name == "sum" && op.index == "k") {
                // A group-by does not give the width of a key back.
                const TypeId t = whole->columns[0].type();
                CHECK(
                    (t == TypeId::FixedSizeBinary || t == TypeId::Decimal128));
                CHECK(names_k(got.error()));
                continue;
            }
            if (!got && want && may_refuse) {
                check_named(got.error());
                is_refused = true;
                continue;
            }
            if (!got && want) check_named(got.error());
            REQUIRE(got.has_value() == want.has_value());
            if (!want) continue;
            check_types(*got, *want);
            if (op.name == "sum" && op.values == "k")
                CHECK(rows_of(rounded_sums(*got)) ==
                      rows_of(rounded_sums(*want)));
            else if (op.values == "k")
                check_nested_cells(*got, *want);
            else
                CHECK(rows_of(*got) == rows_of(*want));
        }
    return is_refused;
}

dstd::Vector<dstd::String> key_names(std::size_t more) {
    dstd::Vector<dstd::String> names{"k"};
    for (std::size_t m = 0; m < more; ++m) names.push_back(dstd::fmt<"m{}">(m));
    return names;
}

dstd::Result<DataFrame> counted(Frames parts, std::size_t more,
                                std::uint64_t budget) {
    return run(
        ok(LazyFrame::scan(dstd::make_shared<FrameParts>(std::move(parts)))
               .memory_budget(budget)
               .group_by(key_names(more))
               .transform(GroupwiseOp::CumCount)));
}

// The running count over `k` and `more` other keys that never change. Whether a
// stream gave an error that names the column where the collected frame has an
// answer. An op that holds its rows gives the answer.
bool check_counted(dstd::Span<const Series> keys,
                   std::size_t turn = ALL_SPILL) {
    bool is_refused = false;
    for (std::size_t at = 0; at < std::size(MORE_KEYS); ++at) {
        const std::size_t more = MORE_KEYS[at];
        CAPTURE(more);
        const Frames parts = frames(keys, more);
        const dstd::Result<DataFrame> whole = as_one(parts);
        for (const std::uint64_t budget : BUDGETS) {
            if (!has_run(budget, std::size(HELD_OPS) + at, turn)) continue;
            CAPTURE(budget);
            const auto got = counted(copy_of(parts), more, budget);
            if (!whole) {
                REQUIRE(!got.has_value());
                check_named(got.error());
                continue;
            }
            Frames one;
            one.push_back(whole->share());
            const auto want =
                ok(counted(std::move(one), more, memory::NO_SPILL_BUDGET));
            if (!got) {
                // A sort on disk cannot order a struct.
                const bool can_sort =
                    whole->columns[0].type() != TypeId::Struct;
                if (can_sort || budget != SPILLS) {
                    CHECK(budget == memory::NO_SPILL_BUDGET);
                    is_refused = true;
                }
                check_named(got.error());
                continue;
            }
            CHECK(ints(got->columns.back().materialize()) ==
                  ints(want.columns.back().materialize()));
        }
    }
    return is_refused;
}

// The inputs that a stream refuses, though the collected frame has an answer.
class Refused {
   public:
    explicit Refused(std::size_t most) : most_(most) {}
    ~Refused() {
        MESSAGE(count_, " refused:", names_);
        CHECK(count_ <= most_);
    }

    void note(bool is_refused, dstd::StringView a, dstd::StringView b) {
        if (!is_refused) return;
        ++count_;
        names_ += dstd::fmt<" [{}, {}]">(a, b);
    }

   private:
    std::size_t most_;
    std::size_t count_ = 0;
    dstd::String names_;
};

struct Block {
    dstd::StringView name;
    Series cells;
};

template <class T>
Series fixed(TypeId t, dstd::Vector<T> v) {
    return make_fixed<T>(t, v);
}

dstd::Vector<Block> blocks() {
    using Text = dstd::Vector<dstd::String>;
    dstd::Vector<Block> out;
    out.push_back({"int8", fixed<std::int8_t>(TypeId::Int8, {7, -1, 7})});
    out.push_back({"int32", fixed<std::int32_t>(TypeId::Int32, {7, 1, 0})});
    out.push_back({"int64", i64s({7, -1, 0})});
    out.push_back({"far int64", i64s({BIG, BIG + 1, 7})});
    out.push_back({"uint8", fixed<std::uint8_t>(TypeId::Uint8, {7, 1, 0})});
    out.push_back(
        {"far uint64", fixed<std::uint64_t>(TypeId::Uint64,
                                            {~std::uint64_t{0}, 7, BIG + 1})});
    out.push_back({"float16", make_float16({{0.5F, 7.0F, 1.0F}})});
    out.push_back({"float32", fixed<float>(TypeId::Float32, {0.5F, 7.0F, 1})});
    out.push_back({"float64", f64s({0.5, 7.0, 1.0})});
    out.push_back({"far float64", f64s({static_cast<double>(BIG), 7.0, 0.25})});
    out.push_back({"nan", f64s({NOT_A_NUMBER, 7.0, NOT_A_NUMBER})});
    out.push_back({"zeros", f64s({-0.0, 0.0, -0.0})});
    out.push_back({"short zeros", make_float16({{0.0F, -0.0F, 0.0F}})});
    const dstd::Vector<std::uint8_t> bits{0b101};
    out.push_back({"bool", Series::flat(TypeId::Bool, bits.data(), 3)});
    out.push_back({"text", make_string({"7", "a", "7"})});
    out.push_back({"wide text", make_large_utf8({"a", "b", "7"})});
    out.push_back(
        {"json", Series::strings(Text{"7", "\"a\"", "true"}).as_json()});
    out.push_back(
        {"zero json", Series::strings(Text{"-0", "0", "[1]"}).as_json()});
    out.push_back({"binary", make_binary({"a", "7", "a"})});
    out.push_back({"wide binary", make_large_binary({"a", "b", "a"})});
    out.push_back(
        {"fixed binary", make_fixed_size_binary(Text{"aa", "bb", "aa"}, 2)});
    out.push_back({"decimal", make_decimal128({{7, 10, 7}}, 5, 0)});
    out.push_back({"fine decimal", make_decimal128({{70, 10, 7}}, 5, 1)});
    out.push_back({"date", make_date32({{7, 1, 7}})});
    out.push_back({"seconds", make_timestamp({{7, 1, 7}}, TimeUnit::Second)});
    out.push_back({"millis", make_timestamp({{7000, 7, 1}}, TimeUnit::Milli)});
    return out;
}

Series null_like(const Series& c, std::int64_t rows) {
    Series out = null_column_like(c, rows);
    return c.is_json() ? out.as_json() : std::move(out);
}

Series in_chunks(const Series& a, const Series& b) {
    const Series* parts[] = {&a, &b};
    return ok(concat_columns(parts));
}

// Parts that hold their cells in another way than a plain column.
dstd::Vector<Block> layouts() {
    const Cells words{"7", dstd::nullopt, "a", "7"};
    dstd::Vector<Block> out;
    out.push_back({"sliced integers", i64s({5, 7, -1, 0, 5}).slice(1, 3)});
    out.push_back({"sliced zeros", f64s({5, -0.0, 0.0, 7, 5}).slice(1, 3)});
    out.push_back(
        {"sliced text", make_string({"b", "7", "a", "b"}).slice(1, 2)});
    out.push_back(
        {"chunked zeros", in_chunks(f64s({7, -0.0}), f64s({0.0, 0.5}))});
    out.push_back({"text in few entries", make_few_used_entries(words)});
    out.push_back({"text by codes", make_few_used_by_int64(words)});
    out.push_back(
        {"zeros by codes", f64s({-0.0, 0.0, 7}).take({{2, 0, 1, 0}})});
    return out;
}

// How the rows of a column are held.
enum class Layout : std::uint8_t {
    Flat,
    Chunked,
    Selection,
    Dictionary,
    Constant,
    Views,
    // A flat struct on fields in other layouts.
    Fields
};
constexpr std::size_t LAYOUT_COUNT = 7;

using Rng = std::mt19937_64;

std::int64_t below(Rng& rng, std::size_t n) {
    return static_cast<std::int64_t>(rng() % n);
}

// A dictionary of the rows `codes` of `entries`, null where a code is -1.
Series by_codes(const Series& entries, dstd::Span<const std::int64_t> codes) {
    dstd::Vector<std::int32_t> narrow;
    dstd::Vector<std::uint8_t> valid((codes.size() + 7) / 8, 0);
    std::int64_t nulls = 0;
    for (std::size_t i = 0; i < codes.size(); ++i) {
        narrow.push_back(
            static_cast<std::int32_t>(std::max<std::int64_t>(codes[i], 0)));
        if (codes[i] < 0)
            ++nulls;
        else
            valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
    }
    Series out = Series::flat(TypeId::Int32, narrow.data(),
                              static_cast<std::int64_t>(codes.size()));
    dftu_series& h = *out.handle();
    adopt_type_from(h, *entries.handle());
    h.encoding = Encoding::Dictionary;
    h.set_child(adopt_series(entries.share().release()));
    if (nulls > 0) h.validity = copy_bitmap(valid.data(), h.length);
    h.null_count = nulls;
    return out;
}

// The rows `pick` of the flat `cells` held as `layout`, or flat where the type
// has no such layout. JSON text gets its mark at the end.
Series held_as(Layout layout, const Series& cells,
               dstd::Span<const std::int64_t> pick, Rng& rng) {
    if (cells.is_json()) {
        Series text = cells.share();
        text.handle()->set_json(false);
        return held_as(layout, text, pick, rng).as_json();
    }
    const Series flat = cells.take(pick).materialize();
    const std::int64_t n = flat.length();
    switch (layout) {
        case Layout::Chunked: {
            if (n < 2) return flat.share();
            const auto cut = static_cast<std::size_t>(
                1 + below(rng, static_cast<std::size_t>(n - 1)));
            const auto part = [&](dstd::Span<const std::int64_t> rows) {
                return adopt_series(
                    held_as(rng() % 2 == 0 ? Layout::Flat : Layout::Selection,
                            cells, rows, rng)
                        .release());
            };
            return Series{
                make_chunked({part(pick.first(cut)), part(pick.subspan(cut))})};
        }
        case Layout::Selection:
        case Layout::Dictionary: {
            // The base has its rows in another order, and one that no row uses.
            dstd::Vector<std::int64_t> base, at;
            for (std::int64_t i = cells.length(); i-- > 0;) base.push_back(i);
            base.push_back(0);
            for (const std::int64_t row : pick)
                at.push_back(row < 0 ? row : cells.length() - 1 - row);
            const Series entries = cells.take(base).materialize();
            return layout == Layout::Selection ? selection_over(entries, at)
                                               : by_codes(entries, at);
        }
        case Layout::Constant: {
            const auto is_first = [&](std::int64_t row) {
                return row == pick.front();
            };
            const bool has_layout =
                !is_nested(flat.type()) &&
                value_domain(flat.type()) != ValueDomain::Bytes;
            if (!has_layout || flat.null_count() > 0 ||
                !std::ranges::all_of(pick, is_first))
                return flat.share();
            Series out = cells.take(pick.first(1)).materialize();
            out.handle()->encoding = Encoding::Constant;
            out.handle()->length = n;
            return out;
        }
        case Layout::Views: {
            if (value_domain(flat.type()) != ValueDomain::Bytes)
                return flat.share();
            Cells texts;
            for (std::int64_t i = 0; i < n; ++i)
                if (flat.is_null(i))
                    texts.push_back(dstd::nullopt);
                else
                    texts.push_back(dstd::String(flat.string_at(i)));
            switch (flat.type()) {
                case TypeId::String:
                    return make_joined_views<TypeId::String>(texts);
                case TypeId::LargeString:
                    return make_joined_views<TypeId::LargeString>(texts);
                case TypeId::Binary:
                    return make_joined_views<TypeId::Binary>(texts);
                case TypeId::LargeBinary:
                    return make_joined_views<TypeId::LargeBinary>(texts);
                default:
                    return flat.share();
            }
        }
        case Layout::Fields: {
            if (flat.type() != TypeId::Struct || flat.null_count() > 0)
                return flat.share();
            const auto field = static_cast<Layout>(1 + below(rng, 3));
            return one_field(cells.field_name(0),
                             held_as(field, cells.child(0), pick, rng));
        }
        default:
            return flat.share();
    }
}

// One to three parts of any types, flat and in another layout.
struct Held {
    dstd::Vector<Series> flat, other;
    dstd::String name;
};

Held any_parts(dstd::Span<const Block> kinds, Rng& rng) {
    Held out;
    for (std::int64_t left = 1 + below(rng, 3); left > 0; --left) {
        const Block& kind =
            kinds[static_cast<std::size_t>(below(rng, kinds.size()))];
        const auto layout = static_cast<Layout>(below(rng, LAYOUT_COUNT));
        std::int64_t one = below(rng, 3);
        if (rng() % 8 == 0) one = -1;
        dstd::Vector<std::int64_t> pick;
        for (std::int64_t n = 1 + below(rng, 4); n > 0; --n)
            pick.push_back(layout == Layout::Constant || rng() % 4 == 0
                               ? one
                               : below(rng, 4) - 1);
        out.flat.push_back(kind.cells.take(pick).materialize());
        if (kind.cells.is_json()) out.flat.back() = out.flat.back().as_json();
        out.other.push_back(held_as(layout, kind.cells, pick, rng));
        out.name +=
            dstd::fmt<" {} as {}:">(kind.name, static_cast<int>(layout));
        for (const std::int64_t row : pick) out.name += dstd::fmt<" {}">(row);
    }
    return out;
}

dstd::Vector<Block> any_kinds() {
    dstd::Vector<Block> out = blocks();
    const auto put = [&](dstd::StringView name, Series cells) {
        out.push_back({name, std::move(cells)});
    };
    const auto list = [](Series items) {
        return Series::list(dstd::Vector<std::int32_t>{0, 1, 1, 3},
                            std::move(items));
    };
    const auto json =
        Series::strings(dstd::Vector<dstd::String>{"7", "0", "1"});
    put("struct of int64", one_field("a", i64s({7, -1, 7})));
    put("struct of float64", one_field("a", f64s({7.0, 0.5, -0.0})));
    put("struct of text", one_field("a", make_string({"7", "a", "7"})));
    put("struct of json", one_field("a", json.as_json()));
    put("struct of nulls", one_field("a", Series::nulls(TypeId::Int64, 3)));
    put("other struct", one_field("b", i64s({7, 1, 7})));
    put("null structs", with_nulls(one_field("a", i64s({7, 1, 7})), 0b010));
    put("deep struct", one_field("a", one_field("c", i64s({7, 1, 7}))));
    put("list", list(i64s({7, 1, 7})));
    put("text list", list(make_string({"7", "a", "7"})));
    put("null lists", with_nulls(list(i64s({7, 1, 7})), 0b000));
    using Rows = dstd::Vector<dstd::Vector<std::int64_t>>;
    put("pairs", make_fixed_size_list_i64(Rows{{7, 1}, {0, 7}, {7, 1}}));
    put("triples",
        make_fixed_size_list_i64(Rows{{7, 1, 0}, {0, 7, 1}, {7, 1, 0}}));
    put("null text lists", with_nulls(list(make_string({"a", "b", "c"})), 0));
    return out;
}

// The text of each column and row, its types too, or what the error is.
dstd::String outcome(const dstd::Result<DataFrame>& got) {
    if (!got)
        return got.error().is(dstd::Condition::InvalidArgument) ? "refused"
                                                                : "failed";
    dstd::String out;
    for (std::size_t c = 0; c < got->columns.size(); ++c) {
        const Series& cells = got->columns[c];
        out +=
            dstd::fmt<"{} {}{}:">(got->names[c].view(), type_name(cells.type()),
                                  cells.is_json() ? " json" : "");
        for (const dstd::String& text : nested_texts(cells)) {
            out += text;
            out += ';';
        }
    }
    return out;
}

constexpr std::size_t ANY_OPS = 4 + std::size(HELD_OPS);

// What op `op` gives on `keys`, a part each.
dstd::String outcome_of(std::size_t op, dstd::Span<const Series> keys,
                        std::uint64_t budget) {
    if (op < 2) return outcome(counted(frames(keys, op), op, budget));
    if (op < 4) {
        const LazyFrame f =
            LazyFrame::scan(dstd::make_shared<FrameParts>(frames(keys, 1)))
                .memory_budget(budget);
        return outcome(
            run(op == 2 ? f.unique(only_k()) : f.head_by(only_k(), 1)));
    }
    return outcome(run_lazy(HELD_OPS[op - 4], frames(keys, 1), budget));
}

// The op that spills on pair `i` of `n` types. Over all pairs each type meets
// each op in each of its two places.
std::size_t turn_of(std::size_t i, std::size_t n) {
    return (i / n + i % n) % SWEPT_OPS;
}

// A change that makes a stream refuse more inputs fails.
constexpr std::size_t MOST_PAIRS = 15, MOST_LAYOUTS = 9, MOST_STRUCTS = 39;

}  // namespace

TEST_CASE("each two types of one column meet as in one frame") {
    const dstd::Vector<Block> all = blocks();
    Refused refused(MOST_PAIRS);
    for (std::size_t i = 0; i < all.size() * all.size(); ++i) {
        const Block &a = all[i / all.size()], &b = all[i % all.size()];
        CAPTURE(a.name);
        CAPTURE(b.name);
        const Series keys[] = {a.cells.share(), b.cells.share(),
                               a.cells.share()};
        const std::size_t turn = turn_of(i, all.size());
        check_held(keys, turn);
        refused.note(check_counted(keys, turn), a.name, b.name);
    }
}

TEST_CASE("a part of any layout meets one of another type") {
    const dstd::Vector<Block> others = blocks();
    Refused refused(MOST_LAYOUTS);
    std::size_t inputs = 0;
    for (const Block& a : layouts())
        for (const Block& b : others) {
            const bool is_plain = b.name == "int64" || b.name == "float64" ||
                                  b.name == "zeros" || b.name == "text" ||
                                  b.name == "zero json";
            if (!is_plain) continue;
            CAPTURE(a.name);
            CAPTURE(b.name);
            const Series first[] = {a.cells.share(), b.cells.share()};
            const std::size_t turn = inputs++ % SWEPT_OPS;
            check_held(first, turn);
            refused.note(check_counted(first, turn), a.name, b.name);
            const Series last[] = {b.cells.share(), a.cells.share(),
                                   b.cells.share()};
            check_held(last, turn);
            refused.note(check_counted(last, turn), b.name, a.name);
        }
}

TEST_CASE("nulls of two types with no value beside them meet") {
    const dstd::Vector<Block> all = blocks();
    for (std::size_t at = 0; at < all.size(); ++at)
        for (const std::size_t step : {1, 5, 11}) {
            const Block& a = all[at];
            const Block& b = all[(at + step) % all.size()];
            CAPTURE(a.name);
            CAPTURE(b.name);
            const Series keys[] = {null_like(a.cells, 2), null_like(b.cells, 1),
                                   null_like(a.cells, 1)};
            const std::size_t turn = (at + step) % SWEPT_OPS;
            check_held(keys, turn);
            CHECK(!check_counted(keys, turn));
        }
}

TEST_CASE("two types of one field of a struct meet as in one frame") {
    const auto one = one_field;
    const Series kinds[] = {
        one("a", make_fixed<std::int8_t>(TypeId::Int8, {{7, 0, 7}})),
        one("a", i64s({BIG, BIG + 1, 0})),
        one("a", f64s({0.5, 7.0, static_cast<double>(BIG)})),
        one("a", make_string({"7", "a", "7"})),
        one("a", Series::nulls(TypeId::Int64, 2)),
        one("a", Series::strings(dstd::Vector<dstd::String>{"-0", "0", "7"})
                     .as_json()),
        one("b", i64s({7, 1, 7})),
        one("a", f64s({-0.0, 0.0, 7.0})),
        with_nulls(one("a", i64s({7, 7, -1})), 0b011),
        with_nulls(one("a", f64s({7.0, -0.0, 0.5})), 0b001),
        with_nulls(one("a", make_string({"7", "a"})), 0b00),
        one("a", with_nulls(one("c", i64s({7, 1})), 0b01)),
        with_nulls(one("a", one("c", f64s({-0.0, 7.0}))), 0b01)};
    Refused refused(MOST_STRUCTS);
    for (std::size_t a = 0; a < std::size(kinds); ++a)
        for (std::size_t b = 0; b < std::size(kinds); ++b) {
            CAPTURE(a);
            CAPTURE(b);
            const Series keys[] = {kinds[a].share(), kinds[b].share(),
                                   kinds[a].share()};
            const std::size_t turn = (a + b) % SWEPT_OPS;
            check_held(keys, turn);
            refused.note(check_counted(keys, turn), dstd::to_string(a),
                         dstd::to_string(b));
        }
}

TEST_CASE("lists and maps of two item types are refused by name") {
    const auto list = [](dstd::Vector<std::int32_t> offsets, Series items) {
        return Series::list(offsets, std::move(items));
    };
    const auto small = [](dstd::Vector<std::int8_t> v) {
        return make_fixed<std::int8_t>(TypeId::Int8, v);
    };
    const std::int64_t wide[] = {0, 0, 1};
    const Series kinds[] = {list({0, 0, 1}, i64s({1})),
                            list({0, 1, 1}, small({2})),
                            list({0, 0, 0}, make_string({})),
                            list({0, 0, 1}, make_string({"7"})),
                            with_nulls(list({0, 1, 2}, i64s({7, 7})), 0b00),
                            list({0, 0, 1}, one_field("a", i64s({1}))),
                            list({0, 0, 1}, one_field("a", f64s({0.5}))),
                            make_large_list(wide, i64s({1})),
                            make_large_list(wide, small({1})),
                            map_of({0, 0, 1}, i64s({1})),
                            map_of({0, 1, 1}, small({2})),
                            map_of({0, 0, 0}, make_string({})),
                            one_field("a", list({0, 0, 1}, i64s({1}))),
                            one_field("a", list({0, 1, 1}, small({2})))};
    dstd::Vector<Op> ops;
    for (const Op& op : HELD_OPS)
        if (op.values == "k" && op.name == "first") ops.push_back(op);
    for (std::size_t a = 0; a < std::size(kinds); ++a)
        for (std::size_t b = 0; b < std::size(kinds); ++b) {
            CAPTURE(a);
            CAPTURE(b);
            const Series keys[] = {kinds[a].share(), kinds[b].share(),
                                   kinds[a].share()};
            const bool is_one = kinds[a].data_type() == kinds[b].data_type();
            check_held(keys, ALL_SPILL, ops, !is_one);
        }
}

TEST_CASE("a part of nulls says nothing about the type of a column") {
    const dstd::Vector<Block> all = blocks();
    for (std::size_t i = 0; i < all.size() * all.size(); ++i) {
        const Block &a = all[i / all.size()], &b = all[i % all.size()];
        CAPTURE(a.name);
        CAPTURE(b.name);
        const std::size_t turn = turn_of(i, all.size());
        const Series nulls = null_column_like(b.cells, 2);
        const Series between[] = {a.cells.share(), nulls.share(),
                                  a.cells.share()};
        check_held(between, turn);
        CHECK(!check_counted(between, turn));
        const Series first[] = {nulls.share(), a.cells.share(),
                                a.cells.share()};
        check_held(first, turn);
        CHECK(!check_counted(first, turn));
    }
}

namespace {

Series json_cells(dstd::Vector<dstd::String> cells) {
    return Series::strings(cells).as_json();
}

// The running count over `k` and `more` other keys, with no budget.
dstd::Result<DataFrame> streamed(dstd::Span<const Series> keys,
                                 std::size_t more = 0) {
    return counted(frames(keys, more), more, memory::NO_SPILL_BUDGET);
}

using Ints = dstd::Vector<std::int64_t>;

Ints counts(dstd::Result<DataFrame> f) {
    return ints(ok(std::move(f)).columns.back().materialize());
}

}  // namespace

TEST_CASE("bytes and text of the same letters are two keys") {
    const Series wider[] = {make_binary({"a"}), make_large_binary({"a"})};
    CHECK(counts(streamed(wider)) == Ints{0, 1});
    const Series text[] = {make_binary({"abc"}), make_string({"abc"})};
    check_refused(streamed(text));
}

TEST_CASE("two integers counted apart are refused beside floats") {
    const double real = static_cast<double>(BIG);
    for (const std::size_t more : MORE_KEYS) {
        CAPTURE(more);
        const Series rounds[] = {i64s({BIG + 1}), f64s({real})};
        CHECK(counts(streamed(rounds, more)) == Ints{0, 1});
        const Series later[] = {f64s({real}), i64s({BIG + 1, BIG})};
        CHECK(counts(streamed(later, more)) == Ints{0, 1, 2});
        const Series exact[] = {i64s({BIG}), f64s({real})};
        CHECK(counts(streamed(exact, more)) == Ints{0, 1});
        // The stream gave both a count of 0, and one frame has one key.
        const Series apart[] = {i64s({BIG, BIG + 1}), f64s({0.5})};
        const auto got = streamed(apart, more);
        REQUIRE(!got.has_value());
        check_named(got.error());
    }
}

TEST_CASE("a zero of a float is one key of floats and two of JSON") {
    for (const std::size_t more : MORE_KEYS) {
        CAPTURE(more);
        const Series plain[] = {f64s({0.0}), f64s({0.0}), make_string({"x"}),
                                i64s({0})};
        CHECK(counts(streamed(plain, more)) == Ints{0, 1, 0, 2});
        const Series numbers[] = {f64s({0.0}), f64s({-0.0}), i64s({0})};
        CHECK(counts(streamed(numbers, more)) == Ints{0, 1, 2});
        const Series json[] = {make_string({"x"}), f64s({-0.0}),
                               f64s({0.0, -0.0})};
        CHECK(counts(streamed(json, more)) == Ints{0, 0, 0, 1});
        // The stream had the zeros as one key when the text came.
        const Series both[] = {f64s({0.0}), f64s({-0.0}), make_string({"x"})};
        check_refused(streamed(both, more));
        const Series small[] = {make_float16({{-0.0F}}), f64s({1.0}),
                                make_string({"x"}), f64s({0.0, -0.0})};
        check_refused(streamed(small, more));
        const Series last[] = {f64s({0.0}), make_float16({{-0.0F}}),
                               make_string({"x"})};
        check_refused(streamed(last, more));
        // No key is a zero.
        const Series none[] = {f64s({1.0}), make_string({"x"}), f64s({1.0})};
        CHECK(counts(streamed(none, more)) == Ints{0, 0, 1});
    }
    const Series later[] = {f64s({-0.0}), make_string({"x"}), f64s({0.0}),
                            f64s({-0.0, 0.0})};
    check_held(later);
    const Series first[] = {f64s({0.0}), f64s({-0.0}), make_string({"x"})};
    check_held(first);
}

TEST_CASE("a field of a struct key may come and go but not change its type") {
    for (const std::size_t more : MORE_KEYS) {
        CAPTURE(more);
        const Series json[] = {one_field("a", json_cells({"-0", "0"})),
                               one_field("a", f64s({-0.0, 0.0}))};
        CHECK(counts(streamed(json, more)) == Ints{0, 0, 1, 1});
        const Series other[] = {one_field("a", i64s({1})),
                                one_field("b", i64s({2})),
                                one_field("a", i64s({1}))};
        CHECK(counts(streamed(other, more)) == Ints{0, 0, 1});
        const Series nulls[] = {one_field("a", Series::nulls(TypeId::Int64, 1)),
                                one_field("a", make_string({"x"})),
                                one_field("b", Series::nulls(TypeId::Bool, 1))};
        CHECK(counts(streamed(nulls, more)) == Ints{0, 0, 1});
        const Series deep[] = {
            one_field("b", one_field("a", f64s({-0.0}))),
            one_field("b", one_field("a", make_string({"x"}))),
            one_field("b", one_field("a", f64s({0.0, -0.0})))};
        check_refused(streamed(deep, more));
    }
}

TEST_CASE("a struct key stays while a key beside it changes its type") {
    const Series keys[] = {one_field("a", i64s({1, 2, 1})),
                           one_field("a", i64s({1, 2}))};
    Frames parts = frames(keys);
    parts[0].columns[1] = i64s({7, 7, 7});
    parts[1].columns[1] = make_string({"7", "x"});
    const DataFrame got = ok(
        run(ok(LazyFrame::scan(dstd::make_shared<FrameParts>(std::move(parts)))
                   .memory_budget(memory::NO_SPILL_BUDGET)
                   .group_by(dstd::Vector<dstd::String>{"k", "g"})
                   .transform(GroupwiseOp::CumCount))));
    CHECK(ints(got.columns.back().materialize()) == Ints{0, 0, 1, 0, 0});
}

TEST_CASE("both zeros of a float are two columns beside text") {
    const Series zeros = f64s({-0.0, 0.0});
    for (const bool is_text_first : {true, false}) {
        CAPTURE(is_text_first);
        const Series keys[] = {
            (is_text_first ? make_string({"x"}) : zeros.share()),
            (is_text_first ? zeros.share() : make_string({"x"}))};
        const std::int64_t values[] = {5, 2, 3};
        Frames parts = frames(keys);
        std::int64_t row = 0;
        for (DataFrame& p : parts) {
            const std::int64_t ones[] = {1, 1};
            p.columns[1] = Series::flat_i64(ones, p.num_rows());
            p.columns[2] = Series::flat_i64(values + row, p.num_rows());
            row += p.num_rows();
        }
        const DataFrame whole = ok(as_one(parts));
        for (const std::uint64_t budget : BUDGETS)
            for (const Op& op :
                 {Op{"first", "g", "k", "x"}, Op{"to_dummies", "", "", ""}}) {
                CAPTURE(budget);
                CAPTURE(op.name);
                const DataFrame got = ok(run_lazy(op, copy_of(parts), budget));
                const DataFrame want = ok(run_eager(op, whole));
                check_types(got, want);
                CHECK(rows_of(got) == rows_of(want));
            }
    }
}

TEST_CASE("two numbers with the same bits are not one key beside text") {
    constexpr std::uint64_t TOP = std::uint64_t{1} << 63;
    constexpr double REAL = static_cast<double>(TOP);
    const Series below[] = {f64s({-REAL}), i64s({-BIG * 1024})};
    const Series above[] = {f64s({REAL}),
                            make_fixed<std::uint64_t>(TypeId::Uint64, {{TOP}})};
    for (const Series& low : below)
        for (const Series& high : above)
            for (const bool is_low_first : {true, false}) {
                CAPTURE(low.type());
                CAPTURE(high.type());
                CAPTURE(is_low_first);
                const Series& first = is_low_first ? low : high;
                const Series& second = is_low_first ? high : low;
                const Series keys[] = {i64s({5}),          f64s({0.5}),
                                       first.share(),      second.share(),
                                       make_string({"a"}), second.share(),
                                       first.share()};
                check_counted(keys);
                check_held(keys);
            }
}

TEST_CASE("nulls of another type do not round the integers of a column") {
    for (const Block& b : blocks()) {
        CAPTURE(b.name);
        const Series keys[] = {i64s({BIG, BIG + 1}),
                               null_column_like(b.cells, 1)};
        for (const std::uint64_t budget : BUDGETS) {
            const DataFrame got =
                ok(run_lazy(HELD_OPS[0], frames(keys), budget));
            CHECK(rows_of(got) == rows_of(ok(run_eager(
                                      HELD_OPS[0], ok(as_one(frames(keys)))))));
            const Series flags = got.columns[0].materialize();
            CHECK(read_u64(flags.cast(TypeId::Int64), 0) == 0);
            CHECK(read_u64(flags.cast(TypeId::Int64), 1) == 0);
        }
    }
}

TEST_CASE("nulls of another type do not change the type of a pivot") {
    const auto small = [] {
        return make_fixed<std::int8_t>(TypeId::Int8, {{7, 5}});
    };
    for (const TypeId other : {TypeId::Int64, TypeId::Float64, TypeId::String})
        for (const bool is_null_first : {false, true}) {
            const Series nulls = Series::nulls(other, 1);
            const Series keys[] = {is_null_first ? nulls.share() : small(),
                                   is_null_first ? small() : nulls.share()};
            for (const std::uint64_t budget : BUDGETS)
                for (const dstd::StringView agg : {"sum", "first"}) {
                    CAPTURE(other);
                    CAPTURE(is_null_first);
                    CAPTURE(budget);
                    CAPTURE(agg);
                    const Op index{agg, "k", "g", "x"};
                    const Op value{"first", "g", "m0", "k"};
                    CHECK(ok(run_lazy(index, frames(keys, 1), budget))
                              .columns[0]
                              .type() == TypeId::Int8);
                    CHECK(ok(run_lazy(value, frames(keys, 1), budget))
                              .columns[1]
                              .type() == TypeId::Int8);
                }
        }
}

TEST_CASE("a pivot keeps each value of a column that joins to floats") {
    const Series keys[] = {i64s({1, BIG + 1}), f64s({1.0})};
    const Op on{"sum", "g", "k", "x"};
    for (const std::uint64_t budget : BUDGETS) {
        CAPTURE(budget);
        const DataFrame got = ok(run_lazy(on, frames(keys), budget));
        REQUIRE(got.columns.size() == 3);
        double total = 0;
        for (std::size_t c = 1; c < 3; ++c) {
            const Series cells = got.columns[c].materialize();
            for (std::int64_t r = 0; r < cells.length(); ++r)
                if (!cells.is_null(r)) total += read_f64(cells, r);
        }
        CHECK(total == 1 + 2 + 4);
    }
}

TEST_CASE("two JSON texts of zero are two rows of a pivot and two keys") {
    const Op index{"sum", "k", "m0", "x"};
    const Series one[] = {json_cells({"-0", "0", "1", "1.0", "1e0"})};
    const Series meets[] = {json_cells({"-0", "0"}), i64s({0, 5}),
                            json_cells({"-0"})};
    for (const std::uint64_t budget : BUDGETS) {
        CAPTURE(budget);
        for (const dstd::Span<const Series> keys :
             {dstd::Span<const Series>(one), dstd::Span<const Series>(meets)}) {
            const DataFrame got = ok(run_lazy(index, frames(keys, 1), budget));
            const DataFrame want =
                ok(run_eager(index, ok(as_one(frames(keys, 1)))));
            CHECK(got.num_rows() == (keys.size() == 1 ? 5 : 3));
            CHECK(rows_of(got) == rows_of(want));
        }
    }
    for (const std::size_t more : MORE_KEYS) {
        CAPTURE(more);
        CHECK(counts(streamed(one, more)) == Ints{0, 0, 0, 0, 0});
        CHECK(counts(streamed(meets, more)) == Ints{0, 0, 1, 0, 1});
        const Series minus[] = {json_cells({"-0", "0"}), f64s({-0.0, 0.0})};
        CHECK(counts(streamed(minus, more)) == Ints{0, 0, 1, 1});
    }
}

TEST_CASE("a key column that keeps JSON keeps its texts beside one that not") {
    // `g` turns from integers to floats, and `k` is JSON in both parts.
    const Series keys[] = {json_cells({"-0", "0"}),
                           json_cells({"-0", "0", "-0"})};
    Frames parts = frames(keys);
    for (DataFrame& p : parts)
        p.columns[1] =
            Series::flat_i64(dstd::Vector<std::int64_t>(
                                 static_cast<std::size_t>(p.num_rows()), 3)
                                 .data(),
                             p.num_rows());
    parts[1].columns[1] = parts[1].columns[1].cast(TypeId::Float64);
    auto got =
        run(ok(LazyFrame::scan(dstd::make_shared<FrameParts>(std::move(parts)))
                   .memory_budget(memory::NO_SPILL_BUDGET)
                   .group_by(dstd::Vector<dstd::String>{"k", "g"})
                   .transform(GroupwiseOp::CumCount)));
    CHECK(counts(std::move(got)) == Ints{0, 0, 1, 1, 2});
}

TEST_CASE("a large whole float beside JSON keeps the text it has there") {
    // Whether 1e17 and its digits are one text is up to the C++ library, and
    // the running count follows the joined column.
    const double wide = 1e17;
    const Series keys[] = {i64s({static_cast<std::int64_t>(wide)}),
                           make_string({"a"}), f64s({wide}), f64s({wide})};
    const Series all = ok(as_one(frames(keys))).columns[0].materialize();
    const bool is_one = all.string_at(0) == all.string_at(2);
    CHECK(counts(streamed(keys)) ==
          (is_one ? Ints{0, 0, 1, 2} : Ints{0, 0, 0, 1}));
    // The integer and the float were one key before the text came.
    const Series late[] = {i64s({static_cast<std::int64_t>(wide)}),
                           f64s({wide}), make_string({"a"})};
    const auto got = streamed(late);
    CHECK(got.has_value() == is_one);
    if (!got) check_named(got.error());
}

TEST_CASE("a stream that rounded an integer is refused beside text") {
    // The collected frame has each digit of an integer beside text.
    const auto refuses = [](dstd::Span<const Series> keys) {
        for (const std::size_t more : MORE_KEYS) {
            CAPTURE(more);
            check_refused(streamed(keys, more));
        }
        CHECK(check_counted(keys));
        check_held(keys);
    };
    const Series alone[] = {i64s({BIG + 1}), f64s({0.5}), make_string({"x"}),
                            i64s({BIG + 1})};
    refuses(alone);
    const Series both[] = {i64s({BIG + 1}), f64s({0.5}), make_string({"a"}),
                           i64s({BIG + 1, BIG})};
    refuses(both);
    const Series later[] = {i64s({1}), f64s({0.5}), i64s({BIG, BIG + 1}),
                            make_string({"x"})};
    refuses(later);
    // Integers alone round beside each other too.
    const Series wide[] = {i64s({-1}),
                           make_fixed<std::uint64_t>(TypeId::Uint64, {{~0ULL}}),
                           make_string({"x"})};
    refuses(wide);
}

TEST_CASE("a float beside text has the text it has there") {
    const Series whole[] = {f64s({-1e6}), make_string({"x"}), i64s({-1000000})};
    check_counted(whole);
    const Series json[] = {json_cells({"-1e+15"}), f64s({-1e15})};
    CHECK(!check_counted(json));
    const Series mixed[] = {f64s({-1e15}), i64s({-1000000000000000}),
                            make_string({"a"})};
    check_counted(mixed);
    for (const dstd::Span<const Series> keys :
         {dstd::Span<const Series>(whole), dstd::Span<const Series>(json),
          dstd::Span<const Series>(mixed)})
        check_held(keys);
}

TEST_CASE("the order of the parts decides as it does in a concat") {
    const Series short_first[] = {make_float16({{0.5F}}), f64s({1.25}),
                                  make_string({"x"})};
    REQUIRE(as_one(frames(short_first)).has_value());
    check_held(short_first);
    CHECK(!check_counted(short_first));
    const Series ints_first[] = {
        make_fixed<std::int8_t>(TypeId::Int8, {{7, -1}}), i64s({7}),
        make_fixed<std::uint64_t>(TypeId::Uint64, {{~0ULL, 7}})};
    check_held(ints_first);
    check_counted(ints_first);
    const Series real_first[] = {f64s({1.0}), i64s({1}), i64s({1})};
    check_held(real_first);
    CHECK(counts(streamed(real_first)) == Ints{0, 1, 2});
}

TEST_CASE("parts of nulls take the type of the last concat") {
    const auto nulls = [](const Series& like) {
        return null_column_like(like, 2);
    };
    const Series text = json_cells({"1"});
    const Series json[] = {nulls(text), make_string({"a"})};
    check_held(json);
    CHECK(!check_counted(json));
    const Series fields[] = {nulls(one_field("a", i64s({1}))),
                             one_field("b", i64s({1}))};
    check_held(fields);
    CHECK(!check_counted(fields));
    const auto fixed_binary = [](std::int32_t width) {
        return make_fixed_size_binary(
            dstd::Vector<dstd::String>{
                dstd::String(static_cast<std::size_t>(width), 'a')},
            width);
    };
    const Series widths[] = {nulls(fixed_binary(2)), nulls(fixed_binary(4)),
                             i64s({1})};
    check_held(widths);
}

TEST_CASE("values under a null struct decide as they do in a concat") {
    const Series top =
        with_nulls(one_field("a", with_nulls(i64s({0, 7, -1}), 0b110)), 0b011);
    const Series keys[] = {top.share(), one_field("a", make_string({"7"}))};
    check_held(keys);
    check_counted(keys);
}

TEST_CASE("a list column of one type is a value of a pivot in any layout") {
    dstd::Vector<Op> ops;
    for (const Op& op : HELD_OPS)
        if (op.values == "k" && op.name == "first") ops.push_back(op);
    const std::int32_t offsets[] = {0, 1, 1, 3};
    const Series list = Series::list(offsets, i64s({1, 2, 3}));
    const dstd::Vector<std::int64_t> rows{2, 0};
    const Series chunked{make_chunked({adopt_series(list.share().release()),
                                       adopt_series(list.share().release())})};
    const Series keys[] = {chunked.share(), list.take(rows), list.share()};
    check_held(keys, ALL_SPILL, ops);
}

TEST_CASE("dummies ask no memory for a part that keeps its type") {
    constexpr std::int64_t ROWS = 1 << 20;
    constexpr std::size_t ROOM = std::size_t{40} << 20;
    const dstd::Vector<std::int8_t> zeros(ROWS, 0);
    Frames parts;
    parts.push_back(
        frame({"k"}, Series::flat(TypeId::Int8, zeros.data(), ROWS)));
    parts.push_back(frame({"k"}, Series::nulls(TypeId::Int64, 1)));
    const CapGuard guard(cap_with(ROOM));
    const auto got = run_lazy(HELD_OPS[1], std::move(parts), ROOM / 2);
    if (!got) MESSAGE(got.error().message());
    REQUIRE(got.has_value());
    CHECK(got->num_rows() == ROWS + 1);
}

namespace {

Series nulls_of(TypeId type, std::int64_t rows = 1) {
    return Series::nulls(type, rows);
}

Series null_list(std::int64_t rows = 1) {
    return null_column_like(
        Series::list(dstd::Vector<std::int32_t>{0, 1}, i64s({1})), rows);
}

Series fixed_binary(std::int32_t width, bool is_null) {
    const Series cell =
        make_fixed_size_binary(dstd::Vector<dstd::String>{dstd::String(
                                   static_cast<std::size_t>(width), 'a')},
                               width);
    return is_null ? null_column_like(cell, 1) : cell.share();
}

// The count of `keys` is `want` beside each number of other keys, as a stream
// and with a budget.
void check_counts(dstd::Span<const Series> keys, const Ints& want) {
    CHECK(!check_counted(keys));
    for (const std::size_t more : MORE_KEYS)
        for (const std::uint64_t budget : BUDGETS) {
            CAPTURE(more);
            CAPTURE(budget);
            // A sort on disk cannot order a struct.
            const bool has_struct = std::ranges::any_of(
                keys, [](const Series& k) { return is_nested(k.type()); });
            if (has_struct && budget == SPILLS) continue;
            CHECK(counts(counted(frames(keys, more), more, budget)) == want);
        }
}

}  // namespace

TEST_CASE("a null is one key whatever type its part has") {
    const Series one = one_field("a", i64s({1}));
    const Series none = null_column_like(one, 1);
    const Series last[] = {nulls_of(TypeId::Int64), one.share(), none.share()};
    check_counts(last, {0, 0, 1});
    const Series first[] = {none.share(), i64s({1}), nulls_of(TypeId::Int64)};
    check_counts(first, {0, 0, 1});
    const Series within[] = {nulls_of(TypeId::Bool),
                             with_nulls(one_field("a", i64s({0, 1})), 0b10)};
    check_counts(within, {0, 1, 0});
    // The keys get another type after the null of a struct.
    const Series later[] = {none.share(), i64s({1}), make_string({"a", "1"}),
                            none.share()};
    check_counts(later, {0, 0, 0, 0, 1});
    const Series lists[] = {null_list(), i64s({1}), null_list(), i64s({1})};
    check_counts(lists, {0, 0, 1, 1});
    const Series dummies[] = {none.share(), i64s({1}), null_list()};
    check_held(dummies);
    const Series only[] = {null_list(), null_list()};
    for (const std::uint64_t budget : BUDGETS) {
        CAPTURE(budget);
        CHECK(!counted(frames(only), 0, budget).has_value());
        CHECK(!run_lazy(HELD_OPS[0], frames(only), budget).has_value());
    }
}

TEST_CASE("nulls of JSON do not change the text of a key") {
    const Series none = null_column_like(json_cells({"1"}), 1);
    const Series between[] = {make_string({"x"}), none.share(),
                              make_large_utf8({"x"})};
    check_counts(between, {0, 0, 1});
    const Series first[] = {none.share(), make_string({"x"}),
                            make_large_utf8({"x"}), none.share()};
    check_counts(first, {0, 0, 1, 1});
    const Series number[] = {none.share(), make_string({"7"}), i64s({7}),
                             make_string({"7"}), i64s({7})};
    check_counts(number, {0, 0, 0, 1, 1});
    const Series real[] = {f64s({0.5}), none.share(), i64s({7}), f64s({7.0})};
    check_counts(real, {0, 0, 0, 1});
}

TEST_CASE("a part of nulls of any type has the key of a null with a budget") {
    const Series list[] = {i64s({1}), null_list()};
    for (const std::uint64_t budget : {std::uint64_t{1} << 20, BUDGETS[0]}) {
        CAPTURE(budget);
        CHECK(counts(counted(frames(list), 0, budget)) == Ints{0, 0});
    }
}

TEST_CASE("held ops read floats and other cells in any layout") {
    const Series kinds[] = {filter_gt(f64s({-0.0, 0.0, 7.0}), -1.0),
                            filter_gt(i64s({3, 0, 7}), std::int64_t{-1}),
                            filter_gt(f64s({-2.0, 0.0, -0.0, 7.0}), -1.0)};
    for (const Series& part : kinds) {
        REQUIRE(!part.is_flat());
        const Series alone[] = {part.share()};
        check_held(alone);
        const Series text[] = {part.share(), make_string({"0"}), part.share()};
        check_held(text);
    }
}

TEST_CASE("nulls beside a wide value ask for the room they take") {
    constexpr std::int32_t WIDTH = 1 << 16;
    constexpr std::int64_t ROWS = 1 << 14;
    constexpr std::size_t ROOM = std::size_t{32} << 20;
    const Series wide = fixed_binary(WIDTH, false);
    const Series keys[] = {nulls_of(TypeId::Int8, ROWS), wide.share()};
    const Series fields[] = {one_field("a", nulls_of(TypeId::Int8, ROWS)),
                             one_field("b", wide.share())};
    const Op value{"first", "g", "m0", "k"};
    Frames dummies = frames(keys), flags = frames(keys);
    Frames cells = frames(keys, 1), nested = frames(fields, 1);
    const CapGuard guard(cap_with(ROOM));
    const auto got = run_lazy(HELD_OPS[1], std::move(dummies), ROOM / 2);
    if (!got) MESSAGE(got.error().message());
    REQUIRE(got.has_value());
    CHECK(got->num_rows() == ROWS + 1);
    const auto is_double = run_lazy(HELD_OPS[0], std::move(flags), ROOM / 2);
    if (!is_double) MESSAGE(is_double.error().message());
    REQUIRE(is_double.has_value());
    for (Frames* parts : {&cells, &nested}) {
        const auto pivot = run_lazy(value, std::move(*parts), ROOM / 2);
        REQUIRE(!pivot.has_value());
        CAPTURE(pivot.error().message());
        CHECK(pivot.error().is(dstd::Condition::OutOfMemory));
    }
}

TEST_CASE("a held op decides on the fields of a struct at the end") {
    const Series keys[] = {one_field("a", fixed_binary(2, true)),
                           one_field("a", fixed_binary(4, true)),
                           one_field("a", i64s({1}))};
    REQUIRE(as_one(frames(keys)).has_value());
    CHECK(!check_held(keys));
    for (const std::uint64_t budget : BUDGETS) {
        const DataFrame got = ok(run_lazy(HELD_OPS[0], frames(keys), budget));
        const Series flags = got.columns[0].materialize();
        CHECK(ints(flags.cast(TypeId::Int64)) == Ints{1, 1, 0});
    }
    const Series stays[] = {one_field("a", fixed_binary(2, true)),
                            one_field("a", fixed_binary(4, true))};
    check_held(stays);
}

TEST_CASE("a key column of nulls ends with one type or an error") {
    const Series fixed2 = fixed_binary(2, true), fixed4 = fixed_binary(4, true);
    const Series open[] = {null_list(), fixed2.share(), fixed4.share()};
    CHECK(!as_one(frames(open)).has_value());
    CHECK(!check_held(open));
    check_counted(open);
    check_refused(streamed(open));
    const Series settled[] = {null_list(), fixed2.share(), fixed4.share(),
                              i64s({1})};
    check_held(settled);
    check_counts(settled, {0, 1, 2, 0});
}

TEST_CASE("a field that changes under a null key moves no key") {
    dstd::Vector<Series> both;
    both.push_back(i64s({1}));
    both.push_back(i64s({2}));
    const Series keys[] = {
        with_nulls(one_field("a", fixed<std::int32_t>(TypeId::Int32, {1})), 0),
        one_field("a", i64s({1})), Series::structs({"a", "b"}, std::move(both)),
        one_field("a", i64s({1}))};
    check_counts(keys, {0, 0, 0, 1});
}

TEST_CASE("a key keeps the JSON mark that its layout got late") {
    const Series texts = make_string({"1", "2"});
    const Series late[] = {selection_over(texts, {0}).as_json(),
                           json_cells({"1"}), json_cells({"\"1\""})};
    check_counts(late, {0, 1, 0});
    check_held(late);
}

TEST_CASE("the first row of a key is found in any layout") {
    const Series cells = i64s({7, 1, 7});
    const dstd::Vector<std::int64_t> rows{2, 0, 1};
    const Series viewed = selection_over(cells, rows);
    const Series coded = by_codes(cells, rows);
    const Series keys[] = {viewed.share(), coded.share(),
                           one_field("a", viewed.share()),
                           one_field("a", coded.share()),
                           selection_over(one_field("a", cells.share()), rows)};
    for (const Series& key : keys)
        for (const std::uint64_t budget :
             {memory::NO_SPILL_BUDGET, std::uint64_t{1} << 20}) {
            const LazyFrame f = LazyFrame::scan(dstd::make_shared<FrameParts>(
                                                    frames({&key, 1})))
                                    .memory_budget(budget);
            for (const LazyFrame& first :
                 {f.unique(only_k()), f.head_by(only_k(), 1)})
                CHECK(ints(ok(run(first)).column("x").materialize()) ==
                      ints(i64s({1, 4})));
        }
}

TEST_CASE("each layout of a part gives what flat parts give") {
    constexpr std::size_t CASES = SLOW_BUILD ? 500 : 4000;
    const dstd::Vector<Block> kinds = any_kinds();
    Rng rng(20261227);
    std::size_t answers = 0;
    for (std::size_t i = 0; i < CASES; ++i) {
        const Held held = any_parts(kinds, rng);
        CAPTURE(held.name);
        const std::size_t op = i % ANY_OPS;
        CAPTURE(op);
        for (const std::uint64_t budget :
             {memory::NO_SPILL_BUDGET, std::uint64_t{1} << 20}) {
            CAPTURE(budget);
            const dstd::String want = outcome_of(op, held.flat, budget);
            CHECK(outcome_of(op, held.other, budget) == want);
            answers += want != "refused";
        }
    }
    CHECK(answers > CASES / 2);
}
