// SPDX-License-Identifier: MIT
// A key column whose type changes between two parts of the input. The parts of
// a group-by on disk, of a plugin's aggregate on disk and of a distinct find
// equal keys by value: they give the groups of one fold in memory, or an error
// that names the column.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/group_by_runs.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg_expr.h>
#include <dftracer/utils/dataframe/agg_spill.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/value_key.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::ok;

namespace {

constexpr std::int64_t N = 300;

// The odd rows of most forms hold the same numbers or words, so two parts
// share keys.
struct Form {
    dstd::StringView name;
    Series cells;
};

dstd::Vector<Form> forms() {
    dstd::Vector<std::int64_t> whole, negative;
    dstd::Vector<std::uint64_t> big;
    dstd::Vector<double> real, endless;
    dstd::Vector<dstd::String> word, json;
    dstd::Vector<std::uint8_t> bits((N + 7) / 8, 0x5a);
    const dstd::Vector<std::uint8_t> none((N + 7) / 8, 0);
    for (std::int64_t i = 0; i < N; ++i) {
        const bool odd = i % 2 != 0;
        whole.push_back(i);
        negative.push_back(odd ? i : -i - 1);
        big.push_back(odd ? static_cast<std::uint64_t>(i)
                          : std::numeric_limits<std::uint64_t>::max() -
                                4096 * static_cast<std::uint64_t>(i));
        real.push_back(static_cast<double>(i) + (odd ? 0.0 : 0.5));
        endless.push_back(i % 3 == 0 ? std::numeric_limits<double>::quiet_NaN()
                                     : std::numeric_limits<double>::infinity());
        word.push_back(odd ? dstd::fmt<"w{}">(i) : dstd::to_string(i));
        json.push_back(odd ? dstd::to_string(i) : dstd::fmt<"\"{}\"">(i));
    }
    dstd::Vector<Form> out;
    out.push_back({"int", Series::flat_i64(whole.data(), N)});
    out.push_back({"negative", Series::flat_i64(negative.data(), N)});
    out.push_back({"big", Series::flat(TypeId::Uint64, big.data(), N)});
    out.push_back({"float", Series::flat_f64(real.data(), N)});
    out.push_back({"nan", Series::flat_f64(endless.data(), N)});
    out.push_back({"bool", Series::flat(TypeId::Bool, bits.data(), N)});
    out.push_back({"text", Series::strings(word)});
    out.push_back({"json", Series::strings(json).as_json()});
    out.push_back({"null", Series::flat_f64(real.data(), N, none.data())});
    return out;
}

Series ones() {
    const dstd::Vector<std::int64_t> v(static_cast<std::size_t>(N), 1);
    return Series::flat_i64(v.data(), N);
}

const dstd::Vector<dstd::String>& by_k() {
    static const dstd::Vector<dstd::String> KEYS{"k"};
    return KEYS;
}

// Each row as JSON text, in the order of the text.
dstd::Vector<dstd::String> row_texts(const DataFrame& f) {
    dstd::Vector<dstd::String> out(static_cast<std::size_t>(f.num_rows()));
    for (const Series& c : f.columns) {
        const Series text = ok(to_json_series(c.materialize()));
        for (std::int64_t r = 0; r < f.num_rows(); ++r) {
            dstd::String& row = out[static_cast<std::size_t>(r)];
            row +=
                text.is_null(r) ? dstd::StringView("null") : text.string_at(r);
            row += '|';
        }
    }
    std::sort(out.begin(), out.end());
    return out;
}

// The groups of `keys`, a morsel each, that a group-by writes to disk after
// each morsel when `spill`.
dstd::Result<DataFrame> grouped(dstd::Span<const Series> keys, bool spill) {
    ops::GroupBySpec spec;
    spec.columns = {"k", "x"};
    spec.keys = by_k();
    const auto add = [&](Agg op, dstd::StringView column,
                         dstd::StringView out) {
        GroupAgg a;
        a.op = op;
        a.column = column;
        a.out = out;
        spec.aggs.push_back(std::move(a));
    };
    add(Agg::Sum, "x", "n");
    add(Agg::Last, "k", "last");
    GroupAgg set;
    set.op = Agg::SetUnion;
    set.column = "k";
    set.out = "set";
    spec.aggs.push_back(std::move(set));
    auto op = ok(ops::GroupByOp::bind(std::move(spec),
                                      spill ? std::uint64_t{1} << 20 : 0));
    std::int64_t base = 0;
    for (const Series& key : keys) {
        Morsel m;
        m.rows = key.length();
        m.columns.push_back(key.share());
        m.columns.push_back(ones());
        if (auto took = group_runs::fold_rows(*op, {&m, 1}, {&base, 1}); !took)
            return took.error();
        base += m.rows;
        if (!spill) continue;
        if (auto wrote = op->spill(); !wrote.has_value()) return wrote.error();
    }
    dstd::Vector<DataFrame> parts;
    while (true) {
        auto part = op->finish_next();
        if (!part) return part.error();
        if (!*part) break;
        parts.push_back(std::move(**part));
    }
    dstd::Vector<const DataFrame*> refs;
    for (const DataFrame& p : parts) refs.push_back(&p);
    return concat(refs, concat_how_for(parts));
}

AggStatePtr counted(const Series& key) {
    AggStatePtr state =
        agg_new({AggSpec{AggOp::Sum, 0, "n"}, AggSpec{AggOp::Last, 1, "last"},
                 AggSpec{AggOp::SetUnion, 1, "set"}});
    const Series one = ones();
    const Series* keys[] = {&key};
    const Series* values[] = {&one, &key};
    ok(agg_accumulate(*state, keys, values));
    return state;
}

// The groups of `keys` with all parts but the last on disk. With `adopt` each
// part on disk comes from a spiller of its own.
dstd::Result<DataFrame> drained(dstd::Span<const Series> keys, bool adopt) {
    AggSpiller spiller(1);
    for (const Series& key : keys.first(keys.size() - 1)) {
        AggStatePtr state = counted(key);
        AggSpiller own(1);
        CHECK(ok((adopt ? own : spiller).maybe_spill(state)));
        if (adopt) ok(spiller.adopt(own));
    }
    const AggStatePtr live = counted(keys.back());
    return spiller.drain(*live, by_k());
}

// Each key column as one part. `declared` is the type of the key in the schema.
class KeyParts : public Source {
   public:
    explicit KeyParts(dstd::Span<const Series> keys,
                      TypeId declared = TypeId::Unknown)
        : declared_(declared) {
        dstd::Vector<DataFrame> parts;
        for (const Series& key : keys) {
            DataFrame f;
            f.names.push_back(dstd::SharedString{"k"});
            f.columns.push_back(key.share());
            f.names.push_back(dstd::SharedString{"x"});
            f.columns.push_back(ones().slice(0, key.length()));
            parts.push_back(std::move(f));
        }
        parts_ =
            dstd::make_shared<const dstd::Vector<DataFrame>>(std::move(parts));
    }

    Schema schema() const override {
        Schema s;
        s.fields.push_back(Field{"k", scalar(declared_), true});
        s.fields.push_back(Field{"x", scalar(TypeId::Int64), true});
        return s;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<test_types::FramePartsCursor>(parts_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    TypeId declared_;
    dstd::SharedPtr<const dstd::Vector<DataFrame>> parts_;
};

dstd::Result<DataFrame> firsts(dstd::Span<const Series> keys, bool by_head,
                               std::uint64_t budget) {
    const LazyFrame all = LazyFrame::scan(dstd::make_shared<KeyParts>(keys))
                              .memory_budget(budget);
    return default_runtime()
        .submit((by_head ? all.head_by(by_k(), 1) : all.unique(by_k()))
                    .select(by_k())
                    .collect())
        .get();
}

using Pairs = dstd::Set<dstd::String>;

// Runs `run` on three parts of each two forms, the first form twice. The rows
// are those of one fold in memory, or an error that names the column when
// `apart` holds the two forms.
template <class Run>
void check_forms(const Pairs& apart, bool keys_only, Run run) {
    const dstd::Vector<Form> all = forms();
    for (const Form& a : all)
        for (const Form& b : all) {
            if (a.name == b.name) continue;
            const dstd::String pair = dstd::fmt<"{} {}">(a.name, b.name);
            const dstd::String turned = dstd::fmt<"{} {}">(b.name, a.name);
            CAPTURE(pair);
            dstd::Vector<Series> keys;
            keys.push_back(a.cells.share());
            keys.push_back(b.cells.share());
            keys.push_back(a.cells.share());
            dstd::Result<DataFrame> got = run(keys);
            if (apart.contains(pair) || apart.contains(turned)) {
                dftu_utils_test::expect_error(
                    got, common::ErrorCode::InvalidArgument);
                CHECK(dstd::String(got.error().message()).find("column 'k'") !=
                      dstd::String::npos);
                continue;
            }
            DataFrame want = ok(grouped(keys, false));
            if (keys_only) {
                want.names.resize(1);
                want.columns.resize(1);
            }
            DataFrame out = ok(std::move(got));
            // A set keeps the text of a NaN that it read before its column
            // met JSON, where NaN is null.
            const auto has = [&](dstd::StringView form) {
                return a.name == form || b.name == form;
            };
            if (!keys_only && has("nan") &&
                (has("text") || has("json") || has("bool"))) {
                for (DataFrame* f : {&out, &want}) {
                    f->names.resize(3);
                    f->columns.resize(3);
                }
            }
            const auto rows = row_texts(out);
            const auto wanted = row_texts(want);
            REQUIRE(rows.size() == wanted.size());
            for (std::size_t r = 0; r < rows.size(); ++r) {
                CAPTURE(r);
                REQUIRE(rows[r] == wanted[r]);
            }
        }
}

// Integers that no float holds beside floats, which any one type would round.
const Pairs ROUNDED{"negative big", "big float", "big nan"};

constexpr std::uint64_t LARGE_BUDGET = std::uint64_t{1} << 34;

DataFrame frame_of(Series key) {
    DataFrame f;
    f.names.push_back(dstd::SharedString{"k"});
    f.columns.push_back(std::move(key));
    return f;
}

// The rows of `keys` with a value once they are one column.
std::int64_t present(dstd::Span<const Series> keys) {
    dstd::Vector<DataFrame> parts;
    for (const Series& key : keys) parts.push_back(frame_of(key.share()));
    dstd::Vector<const DataFrame*> refs;
    for (const DataFrame& p : parts) refs.push_back(&p);
    const Series all =
        std::move(ok(concat(refs, ConcatHow::Diagonal)).columns[0]);
    return all.length() - all.null_count();
}

}  // namespace

TEST_CASE("a group-by on disk keeps one row a key or names the column") {
    check_forms({}, false,
                [](dstd::Span<const Series> k) { return grouped(k, true); });
}

TEST_CASE("integers past 2^53 meet floats on disk as in memory") {
    // Each integer rounds to one of the floats, no two to the same. The ones
    // of UInt64 are the last below 2^64, small negatives as signed words.
    dstd::Vector<std::int64_t> whole;
    dstd::Vector<std::uint64_t> big;
    dstd::Vector<double> whole_real, big_real;
    for (std::int64_t i = 0; i < N; ++i) {
        whole.push_back((std::int64_t{1} << 53) + 4 * i + (i % 2 ? -1 : 1));
        big.push_back(std::numeric_limits<std::uint64_t>::max() -
                      4096 * static_cast<std::uint64_t>(i));
        whole_real.push_back(static_cast<double>(whole.back()));
        big_real.push_back(static_cast<double>(big.back()));
    }
    for (const bool is_big : {false, true})
        for (const bool rounds_two : {false, true}) {
            CAPTURE(is_big);
            CAPTURE(rounds_two);
            if (rounds_two) {
                whole[1] = whole[0] - 1;
                big[1] = big[0] - 1;
            }
            dstd::Vector<Series> keys;
            keys.push_back(is_big ? Series::flat(TypeId::Uint64, big.data(), N)
                                  : Series::flat_i64(whole.data(), N));
            keys.push_back(
                Series::flat_f64((is_big ? big_real : whole_real).data(), N));
            const auto spilled = grouped(keys, true);
            const auto held = grouped(keys, false);
            CHECK(spilled.has_value() == !rounds_two);
            CHECK(held.has_value() == !rounds_two);
            if (rounds_two) {
                whole[1] += 3;
                big[1] = big[0] - 4096;
                continue;
            }
            CHECK(ok(grouped(keys, true)).num_rows() == N);
            CHECK(row_texts(ok(grouped(keys, true))) ==
                  row_texts(ok(grouped(keys, false))));
        }
}

TEST_CASE("integers of two types keep their digits on disk") {
    // Each part holds keys and values of its own, so most hash parts hold one
    // integer type only.
    dstd::Vector<std::int64_t> small;
    dstd::Vector<std::uint64_t> big;
    for (std::int64_t i = 0; i < N; ++i) {
        small.push_back((std::int64_t{1} << 60) + i);
        big.push_back((std::uint64_t{1} << 63) + static_cast<std::uint64_t>(i));
    }
    dstd::Vector<Series> keys;
    keys.push_back(Series::flat_i64(small.data(), N));
    keys.push_back(Series::flat(TypeId::Uint64, big.data(), N));
    const auto want = row_texts(ok(grouped(keys, false)));
    REQUIRE(want.size() == 2 * N);
    CHECK(want.front() ==
          "1152921504606846976|1|1152921504606846976|\"1152921504606846976\"|");
    CHECK(row_texts(ok(grouped(keys, true))) == want);
    for (const bool adopt : {false, true})
        CHECK(row_texts(ok(drained(keys, adopt))) == want);
}

TEST_CASE("an aggregate on disk keeps one row a key or names the column") {
    // Words and bytes have no order; all other groups fit one state.
    const Pairs apart{"int text", "negative text", "big text", "float text",
                      "nan text", "bool text",     "int json", "negative json",
                      "big json", "float json",    "nan json", "bool json"};
    for (const bool adopt : {false, true}) {
        CAPTURE(adopt);
        check_forms(apart, false, [&](dstd::Span<const Series> k) {
            return drained(k, adopt);
        });
    }
}

TEST_CASE("an aggregate on disk past one state keeps the order of two forms") {
    constexpr std::int64_t MANY = 5000;
    constexpr std::int64_t FAR = (std::int64_t{1} << 53) + 1;
    dstd::Vector<std::int64_t> whole, far, value;
    dstd::Vector<double> real;
    for (std::int64_t i = 0; i < MANY; ++i) {
        whole.push_back(i - 2500);
        far.push_back(FAR + i);
        real.push_back(static_cast<double>(i - 2500));
        value.push_back(1);
    }
    const Series ints = Series::flat_i64(whole.data(), MANY);
    const Series floats = Series::flat_f64(real.data(), MANY);
    const Series wide = Series::flat_i64(far.data(), MANY);
    const Series ones = Series::flat_i64(value.data(), MANY);
    const auto drain = [&](const Series& a, const Series& b) {
        AggSpiller spiller(1);
        AggStatePtr state = agg_new({AggSpec{AggOp::Sum, 0, "n"}});
        const Series* values[] = {&ones};
        for (const Series* key : {&a, &b}) {
            const Series* keys[] = {key};
            ok(agg_accumulate(*state, keys, values));
            CHECK(ok(spiller.maybe_spill(state)));
        }
        return spiller.drain(*state, by_k());
    };
    const dstd::Pair<const Series*, const Series*> forms_of[] = {
        {&ints, &ints}, {&ints, &floats}, {&floats, &ints}};
    for (const auto& [first, then] : forms_of) {
        CAPTURE(first == &floats);
        CAPTURE(then == &floats);
        const DataFrame out = ok(drain(*first, *then));
        REQUIRE(out.num_rows() == MANY);
        const Series n = out.column("n").materialize();
        for (std::int64_t i = 0; i < MANY; ++i)
            REQUIRE(n.data<std::int64_t>()[i] == 2);
    }
    const auto check_refused = [](const dstd::Result<DataFrame>& out) {
        dftu_utils_test::expect_error(out, common::ErrorCode::InvalidArgument);
        CHECK(dstd::String(out.error().message()).find("column 'k'") !=
              dstd::String::npos);
    };
    // Two of these integers round to one float, and could lie in two chunks.
    check_refused(drain(wide, floats));

    // Beside a bool a NaN is null, and a null could lie in the next chunk.
    for (std::int64_t i = 0; i < MANY; ++i)
        real[static_cast<std::size_t>(i)] = static_cast<double>(i + 2);
    real.back() = std::numeric_limits<double>::quiet_NaN();
    const Series bools = ints.cast(TypeId::Bool);
    const Series no_null = Series::flat_f64(real.data(), MANY);
    CHECK(ok(drain(bools, no_null)).num_rows() == MANY + 2);
    dstd::Vector<std::uint8_t> validity(MANY / 8, 0xFF);
    validity[0] = 0xFE;
    Series with_null = Series::flat_f64(real.data(), MANY);
    test_types::set_validity(with_null.handle(), validity.data(), MANY);
    check_refused(drain(bools, with_null));
}

TEST_CASE("a distinct keeps one row a key of the joined column") {
    for (const bool by_head : {false, true})
        for (const std::uint64_t budget :
             {std::uint64_t{0}, std::uint64_t{1}}) {
            CAPTURE(by_head);
            CAPTURE(budget);
            check_forms({}, true, [&](dstd::Span<const Series> k) {
                return firsts(k, by_head, budget);
            });
        }
}

TEST_CASE("a JSON false and a bool false are one key") {
    const std::uint8_t none = 0;
    const Series parts[] = {
        Series::strings(dstd::Vector<dstd::String>{"false"}).as_json(),
        Series::flat(TypeId::Bool, &none, 1)};
    CHECK(ok(firsts(parts, false, 0)).num_rows() == 1);
    CHECK(ok(firsts(parts, true, 0)).num_rows() == 1);
}

TEST_CASE("the key of a cell never starts the key of another") {
    const auto text = [](dstd::StringView v) {
        return Series::strings(dstd::Span<const dstd::StringView>(&v, 1));
    };
    const auto word = [](TypeId type, std::uint64_t bits) {
        return Series::flat(type, &bits, 1);
    };
    const double half = 0.5, nan = std::numeric_limits<double>::quiet_NaN();
    // As bytes: the length 3 and "abc".
    constexpr std::uint64_t LIKE_ABC = 0x63626100000003;
    dstd::Vector<Series> cells;
    cells.push_back(Series::nulls(TypeId::Int64, 1));
    for (const std::uint64_t v :
         {std::uint64_t{0}, LIKE_ABC, ~std::uint64_t{0}})
        for (const TypeId t :
             {TypeId::Int64, TypeId::Uint64, TypeId::Bool, TypeId::Date32,
              TypeId::Date64, TypeId::Time32, TypeId::Time64, TypeId::Timestamp,
              TypeId::Duration, TypeId::Float16})
            cells.push_back(word(t, v));
    cells.push_back(Series::flat_f64(&half, 1));
    cells.push_back(Series::flat_f64(&nan, 1));
    for (const dstd::StringView v : {"", "abc", "x"}) {
        cells.push_back(text(v));
        cells.push_back(text(v).cast(TypeId::Binary));
    }
    for (const dstd::StringView v :
         {"\"\"", "\"abc\"", "false", "true", "0", "0.5", "[]", "{\"a\":1}"})
        cells.push_back(text(v).as_json());
    const auto one = [](dstd::StringView name, Series field) {
        dstd::Vector<Series> fields;
        fields.push_back(std::move(field));
        const dstd::String names[] = {dstd::String(name)};
        return Series::structs(dstd::Span<const dstd::String>(names),
                               std::move(fields));
    };
    cells.push_back(one("a", Series::nulls(TypeId::Int64, 1)));
    cells.push_back(one("nnn", word(TypeId::Int64, 0)));
    cells.push_back(one("a", word(TypeId::Date32, LIKE_ABC)));
    cells.push_back(one("a", word(TypeId::Date64, LIKE_ABC)));
    cells.push_back(one("a", text("abc")));
    dstd::Vector<dstd::String> keys;
    for (const Series& c : cells) {
        REQUIRE(c.valid());
        KeyRefusal refusal;
        append_value_key(keys.emplace_back(), c, 0, refusal);
        REQUIRE(!refusal.refused());
    }
    for (std::size_t a = 0; a < keys.size(); ++a)
        for (std::size_t b = 0; b < keys.size(); ++b) {
            CAPTURE(a);
            CAPTURE(b);
            CHECK((keys[a] == keys[b] || !keys[b].starts_with(keys[a])));
        }
}

TEST_CASE("a distinct keeps rows apart whose cells join to the same bytes") {
    // One row is "", false and three nulls, the other false, three nulls and
    // "".
    const dstd::StringView first[] = {"\"\"", "false", "", "", ""};
    const dstd::StringView second[] = {"false", "", "", "", "\"\""};
    DataFrame f;
    for (std::size_t c = 0; c < 5; ++c) {
        const dstd::StringView cells[] = {first[c], second[c]};
        const auto valid = static_cast<std::uint8_t>(
            (first[c].empty() ? 0 : 1) | (second[c].empty() ? 0 : 2));
        f.names.push_back(dstd::SharedString{dstd::fmt<"c{}">(c)});
        f.columns.push_back(
            Series::strings(dstd::Span<const dstd::StringView>(cells), &valid)
                .as_json());
    }
    for (const std::uint64_t budget : {std::uint64_t{0}, std::uint64_t{1}}) {
        CAPTURE(budget);
        CHECK(ok(default_runtime()
                     .submit(f.lazy().memory_budget(budget).unique().collect())
                     .get())
                  .num_rows() == 2);
    }
}

TEST_CASE("an aggregate on disk refuses the types that one state refuses") {
    const auto text = [](dstd::StringView v) {
        return Series::strings(dstd::Span<const dstd::StringView>(&v, 1));
    };
    const std::int64_t number = 42;
    const dstd::Span<const std::int64_t> one(&number, 1);
    const auto kind = [&](dstd::StringView name) {
        return name == "int"    ? Series::flat_i64(&number, 1)
               : name == "time" ? Series::flat(TypeId::Timestamp, &number, 1)
               : name == "milli"
                   ? test_types::make_timestamp(one, TimeUnit::Milli)
               : name == "binary" ? text("\1\2").cast(TypeId::Binary)
               : name == "json"   ? text("[1]").as_json()
                                  : text("abc");
    };
    using Names = dstd::Vector<dstd::StringView>;
    // One group a part, so no two parts meet in one state on disk.
    const auto message = [&](const Names& parts, bool as_key, bool spill) {
        ops::GroupBySpec spec;
        spec.columns = {"k", "x"};
        spec.keys = by_k();
        GroupAgg first;
        first.op = Agg::First;
        first.column = "x";
        first.out = "v";
        spec.aggs.push_back(std::move(first));
        auto op = ok(ops::GroupByOp::bind(std::move(spec),
                                          spill ? std::uint64_t{1} << 20 : 0));
        for (std::int64_t p = 0; p < std::ssize(parts); ++p) {
            Morsel m;
            m.rows = 1;
            m.columns.push_back(kind(parts[static_cast<std::size_t>(p)]));
            m.columns.push_back(Series::flat_i64(&p, 1));
            if (!as_key) std::swap(m.columns[0], m.columns[1]);
            if (auto took = group_runs::fold_rows(*op, {&m, 1}, {&p, 1}); !took)
                return dstd::String(took.error().message());
            if (!spill) continue;
            if (auto wrote = op->spill(); !wrote.has_value())
                return dstd::String(wrote.error().message());
        }
        while (true) {
            auto part = op->finish_next();
            if (!part) return dstd::String(part.error().message());
            if (!*part) return dstd::String();
        }
    };
    for (const Names& parts :
         {Names{"int", "binary"}, Names{"binary", "int"}, Names{"json", "time"},
          Names{"time", "json"}, Names{"text", "time"}, Names{"time", "milli"},
          Names{"int", "time"}, Names{"int", "text", "binary"},
          Names{"int", "text", "time"}})
        for (const bool as_key : {false, true}) {
            CAPTURE(parts.front());
            CAPTURE(parts.back());
            CAPTURE(as_key);
            const dstd::String want = message(parts, as_key, false);
            CHECK(want.starts_with("group_by: "));
            const dstd::String got = message(parts, as_key, true);
            CHECK(got.starts_with("group_by: "));
            // Integers and text are one type in memory, but two on disk.
            if (parts.size() == 2) CHECK(got == want);
        }
    for (const Names& parts : {Names{"int", "text"}, Names{"json", "int"}})
        CHECK(message(parts, false, true).empty());
}

TEST_CASE("a pivot keeps one row a key and every digit of it") {
    for (const std::uint64_t budget : {std::uint64_t{0}, LARGE_BUDGET}) {
        CAPTURE(budget);
        check_forms({}, true, [&](dstd::Span<const Series> keys) {
            auto out =
                default_runtime()
                    .submit(LazyFrame::scan(dstd::make_shared<KeyParts>(keys))
                                .memory_budget(budget)
                                .pivot("k", "x", "x", "sum")
                                .collect())
                    .get();
            if (!out) return out;
            const Series n = out->columns[1].cast(TypeId::Int64).materialize();
            std::int64_t total = 0;
            for (std::int64_t r = 0; r < n.length(); ++r)
                total += n.data<std::int64_t>()[r];
            CHECK(total == present(keys));
            out->names.resize(1);
            out->columns.resize(1);
            if (present(keys) == 3 * N) return out;
            // A pivot leaves out the rows with no key.
            dstd::Vector<DataFrame> parts;
            parts.push_back(std::move(*out));
            parts.push_back(frame_of(Series::nulls(TypeId::Int64, 1)));
            return concat({{&parts[0], &parts[1]}}, concat_how_for(parts));
        });
    }
}

// Calls `fn` with three parts of each two forms, the first form twice, and the
// JSON text of every row, by which equal keys are equal.
template <class Fn>
void each_pair(Fn fn) {
    const dstd::Vector<Form> all = forms();
    for (const Form& a : all)
        for (const Form& b : all) {
            // NaN and null are two keys with one JSON text.
            if (a.name == "nan" && b.name == "null") continue;
            if (a.name == "null" && b.name == "nan") continue;
            const dstd::String pair = dstd::fmt<"{} {}">(a.name, b.name);
            CAPTURE(pair);
            dstd::Vector<Series> keys;
            dstd::Vector<dstd::String> texts;
            for (const Series* part : {&a.cells, &b.cells, &a.cells}) {
                keys.push_back(part->share());
                const Series text = ok(to_json_series(*part));
                for (std::int64_t i = 0; i < N; ++i)
                    texts.emplace_back(text.is_null(i)
                                           ? dstd::StringView("null")
                                           : text.string_at(i));
            }
            fn(pair, keys, texts);
        }
}

TEST_CASE("a running count over a key finds equal keys of two types") {
    for (const std::uint64_t budget : {memory::NO_SPILL_BUDGET, LARGE_BUDGET})
        each_pair([&](dstd::StringView pair, dstd::Span<const Series> keys,
                      dstd::Span<const dstd::String> texts) {
            CAPTURE(budget);
            dstd::Result<DataFrame> ran =
                default_runtime()
                    .submit(ok(LazyFrame::scan(dstd::make_shared<KeyParts>(
                                                   keys, keys[0].type()))
                                   .memory_budget(budget)
                                   .group_by(by_k())
                                   .transform(GroupwiseOp::CumCount))
                                .collect())
                    .get();
            // Floats round the integers past 2^53 that share a double.
            if (!ran && ROUNDED.contains(dstd::String(pair))) {
                CHECK(budget == memory::NO_SPILL_BUDGET);
                CHECK(ran.error().is(dstd::Condition::InvalidArgument));
                return;
            }
            REQUIRE(ran.has_value());
            const Series n =
                ran->columns.back().cast(TypeId::Int64).materialize();
            REQUIRE(n.length() == 3 * N);
            dstd::Map<dstd::String, std::int64_t> seen;
            for (std::int64_t r = 0; r < 3 * N; ++r) {
                CAPTURE(r);
                REQUIRE(n.data<std::int64_t>()[r] ==
                        seen[texts[static_cast<std::size_t>(r)]]++);
            }
        });
}

TEST_CASE("dummies and duplicates find equal values of two types") {
    each_pair([&](dstd::StringView pair, dstd::Span<const Series> keys,
                  dstd::Span<const dstd::String> texts) {
        const LazyFrame plan =
            LazyFrame::scan(dstd::make_shared<KeyParts>(keys)).select(by_k());
        dstd::Map<dstd::String, std::int64_t> rows;
        for (const dstd::String& text : texts) ++rows[text];

        const DataFrame twice =
            ok(default_runtime().submit(plan.is_duplicated().collect()).get());
        const Series flags =
            twice.columns.back().cast(TypeId::Int64).materialize();
        for (std::int64_t r = 0; r < 3 * N; ++r) {
            CAPTURE(r);
            REQUIRE((flags.data<std::int64_t>()[r] != 0) ==
                    (rows[texts[static_cast<std::size_t>(r)]] > 1));
        }

        const DataFrame wide =
            ok(default_runtime().submit(plan.to_dummies("k").collect()).get());
        std::int64_t ones_in = 0;
        for (const Series& c : wide.columns) {
            const Series n = c.cast(TypeId::Int64).materialize();
            for (std::int64_t r = 0; r < n.length(); ++r)
                ones_in += n.data<std::int64_t>()[r];
        }
        // A NaN is null in a column of JSON, as numbers beside others are.
        const bool is_json = std::ranges::any_of(
            dstd::Vector<dstd::StringView>{"json", "bool", "text"},
            [&](dstd::StringView form) {
                return pair.find(form) != dstd::StringView::npos;
            });
        CHECK(ones_in == (is_json ? 3 * N - rows["null"] : present(keys)));
    });
}

TEST_CASE("duplicates take an integer beside floats as a double") {
    constexpr std::int64_t BIG = std::int64_t{1} << 53;
    using test_types::ints;
    const auto duplicated = [](dstd::Span<const Series> keys,
                               std::uint64_t budget) {
        const DataFrame out =
            ok(default_runtime()
                   .submit(LazyFrame::scan(dstd::make_shared<KeyParts>(keys))
                               .select(by_k())
                               .memory_budget(budget)
                               .is_duplicated()
                               .collect())
                   .get());
        return ints(out.columns.back().cast(TypeId::Int64).materialize());
    };
    using Flags = dstd::Vector<std::int64_t>;
    for (const std::uint64_t budget :
         {memory::NO_SPILL_BUDGET, LARGE_BUDGET, std::uint64_t{1}}) {
        CAPTURE(budget);
        dstd::Vector<Series> keys;
        keys.push_back(test_types::i64s({BIG, BIG + 1, 7}));
        keys.push_back(test_types::i64s({7, BIG + 2}));
        CHECK(duplicated(keys, budget) == Flags{0, 0, 1, 1, 0});
        keys.push_back(test_types::f64s({0.5, 0.25}));
        CHECK(duplicated(keys, budget) == Flags{1, 1, 1, 1, 0, 0, 0});
        // Beside text the column is JSON, which keeps each digit.
        const dstd::Vector<dstd::String> text{"[]"};
        keys.push_back(Series::strings(text).as_json());
        CHECK(duplicated(keys, budget) == Flags{0, 0, 1, 1, 0, 0, 0, 0});
    }
}

TEST_CASE("the index of a pivot over JSON stays JSON") {
    const dstd::Vector<dstd::String> text{"\"b\"", "1", "1"};
    dstd::Vector<Series> keys;
    keys.push_back(Series::strings(text).as_json());
    for (const char* agg : {"sum", "first"}) {
        CAPTURE(agg);
        const DataFrame out =
            ok(default_runtime()
                   .submit(LazyFrame::scan(dstd::make_shared<KeyParts>(keys))
                               .pivot("k", "x", "x", agg)
                               .collect())
                   .get());
        CHECK(out.columns[0].is_json());
        CHECK(out.num_rows() == 2);
    }
}

TEST_CASE("the text of a number does not depend on where its parts meet") {
    dstd::Vector<float> narrow;
    dstd::Vector<double> real;
    dstd::Vector<dstd::String> json;
    for (std::int64_t i = 0; i < N; ++i) {
        narrow.push_back(static_cast<float>(i) + 0.1F);
        real.push_back(static_cast<double>(i) + 0.1);
        json.push_back(dstd::fmt<"[{}]">(i));
    }
    dstd::Vector<Series> values;
    values.push_back(Series::flat(TypeId::Float32, narrow.data(), N));
    values.push_back(Series::flat_f64(real.data(), N));
    values.push_back(Series::strings(json).as_json());

    const auto rows = [&](dstd::Span<const std::size_t> order, bool spill) {
        ops::GroupBySpec spec;
        spec.columns = {"k", "x"};
        spec.keys = by_k();
        for (const Agg op : {Agg::First, Agg::Last, Agg::SetUnion}) {
            GroupAgg a;
            a.op = op;
            a.column = "x";
            a.out = dstd::to_string(spec.aggs.size());
            spec.aggs.push_back(std::move(a));
        }
        auto op = ok(ops::GroupByOp::bind(std::move(spec),
                                          spill ? std::uint64_t{1} << 20 : 0));
        for (const std::size_t part : order) {
            // Each part has keys of its own, at a base of its own.
            dstd::Vector<std::int64_t> keys;
            for (std::int64_t i = 0; i < N; ++i)
                keys.push_back(static_cast<std::int64_t>(part) * N + i);
            Morsel m;
            m.rows = N;
            m.columns.push_back(Series::flat_i64(keys.data(), N));
            m.columns.push_back(values[part].share());
            const std::int64_t base = static_cast<std::int64_t>(part) * N;
            ok(group_runs::fold_rows(*op, {&m, 1}, {&base, 1}));
            if (spill) REQUIRE(op->spill().has_value());
        }
        dstd::Vector<DataFrame> parts;
        while (auto part = ok(op->finish_next()))
            parts.push_back(std::move(*part));
        dstd::Vector<const DataFrame*> refs;
        for (const DataFrame& p : parts) refs.push_back(&p);
        return row_texts(ok(concat(refs, concat_how_for(parts))));
    };
    const dstd::Vector<std::size_t> orders[] = {
        {0, 1}, {1, 0}, {0, 2}, {2, 0}, {1, 2}, {2, 1}, {0, 1, 2}, {2, 1, 0}};
    for (const auto& order : orders) {
        CAPTURE(order[0]);
        CAPTURE(order[1]);
        CAPTURE(order.size());
        const auto want = rows(order, false);
        const auto got = rows(order, true);
        REQUIRE(got.size() == order.size() * N);
        for (std::size_t r = 0; r < got.size(); ++r) REQUIRE(got[r] == want[r]);
        if (order.size() > 2) continue;
        const dstd::Vector<std::size_t> turned{order[1], order[0]};
        const auto other = rows(turned, false);
        for (std::size_t r = 0; r < got.size(); ++r)
            REQUIRE(got[r] == other[r]);
    }
}

TEST_CASE("a distinct count over two number types is right or an error") {
    constexpr std::int64_t MANY = 20000;
    dstd::Vector<std::int64_t> whole, negative;
    dstd::Vector<std::uint64_t> big;
    dstd::Vector<double> real;
    for (std::int64_t i = 0; i < MANY; ++i) {
        whole.push_back(i);
        negative.push_back(-i - 1);
        big.push_back((std::uint64_t{1} << 63) + static_cast<std::uint64_t>(i));
        real.push_back(static_cast<double>(i) + 0.5);
    }
    struct Case {
        dstd::StringView name;
        Series first;
        Series then;
        bool is_counted;
    };
    const Case cases[] = {
        {"int big", Series::flat_i64(whole.data(), MANY),
         Series::flat(TypeId::Uint64, big.data(), MANY), true},
        {"negative big", Series::flat_i64(negative.data(), MANY),
         Series::flat(TypeId::Uint64, big.data(), MANY), false},
        {"int float", Series::flat_i64(whole.data(), MANY),
         Series::flat_f64(real.data(), MANY), false},
        // The first part is counted whole, so no value is lost.
        {"few float", Series::flat_i64(whole.data(), 100),
         Series::flat_f64(real.data(), MANY), true},
    };
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Distinct, 0, "n"},
                                      AggSpec{AggOp::Sum, 0, "sum"}};
    const dstd::Span<const Series* const> no_keys;
    const dstd::Span<const dstd::String> no_names;
    for (const Case& c : cases)
        for (const bool turned : {false, true})
            for (const bool merged : {false, true}) {
                CAPTURE(c.name);
                CAPTURE(turned);
                CAPTURE(merged);
                const Series& a = turned ? c.then : c.first;
                const Series& b = turned ? c.first : c.then;
                AggStatePtr state = agg_new(specs);
                const Series* one[] = {&a};
                const Series* two[] = {&b};
                ok(agg_accumulate(*state, no_keys, one));
                if (merged) {
                    AggStatePtr other = agg_new(specs);
                    ok(agg_accumulate(*other, no_keys, two));
                    if (auto r = agg_merge(*state, *other); !r) {
                        CHECK_FALSE(c.is_counted);
                        continue;
                    }
                } else if (auto r = agg_accumulate(*state, no_keys, two); !r) {
                    CHECK_FALSE(c.is_counted);
                    continue;
                }
                const auto made = agg_finalize(*state, no_names);
                if (!made) {
                    CHECK_FALSE(c.is_counted);
                    continue;
                }
                const DataFrame& out = *made;
                const auto n =
                    static_cast<double>(out.columns[0].data<std::int64_t>()[0]);
                const auto all = static_cast<double>(a.length() + b.length());
                CHECK(n == doctest::Approx(all).epsilon(0.1));
            }
}
