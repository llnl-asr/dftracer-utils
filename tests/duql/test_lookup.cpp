// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/refuse_steps.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/fields.h>
#include <dftracer/utils/duql/lookup.h>
#include <dftracer/utils/duql/pipeline.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/duql/subsumption.h>
#include <dftracer/utils/json/json_value.h>
#include <doctest/doctest.h>
#include <duql/eval_json.h>
#include <memory/fresh_process.h>
#include <simdjson.h>
#include <span_list.h>
#include <task_result.h>

#include <initializer_list>
#include <limits>
#include <memory>

using namespace dftracer::utils;

using namespace dftracer::utils::duql;

namespace {

// A table {run, app} of three rows.
dstd::SharedPtr<const dataframe::DataFrame> run_table(
    dataframe::Series run, dstd::Vector<dstd::String> apps) {
    auto f = dstd::make_shared<dataframe::DataFrame>();
    f->names = dstd::make_shared_strings({"run", "app"});
    f->columns.push_back(std::move(run));
    f->columns.push_back(dataframe::Series::strings(apps));
    return f;
}

// The runs table {run, app}: 1 laghos, 2 amg, 2 amg.
dstd::SharedPtr<const dataframe::DataFrame> runs() {
    const std::int64_t ids[] = {1, 2, 2};
    return run_table(dataframe::Series::flat_i64(ids, 3),
                     {"laghos", "amg", "amg"});
}

// The lookups of `p`, collected inside the walk: duql is built without
// exceptions, so nothing that can throw runs in the callback.
dstd::Vector<const TLookup*> lookups(const Pipeline& p) {
    dstd::Vector<const TLookup*> out;
    for_each_pipeline_term(p, [&](const Term& t) {
        if (const auto* l = std::get_if<TLookup>(&t.node)) out.push_back(l);
    });
    return out;
}

// The runs table with a float key: NaN, -0.0 and 1.5 under three tags.
dstd::SharedPtr<const dataframe::DataFrame> float_runs() {
    const double ids[] = {std::numeric_limits<double>::quiet_NaN(), -0.0, 1.5};
    return run_table(dataframe::Series::flat_f64(ids, 3),
                     {"nan", "zero", "frac"});
}

// A one-column table {run} of the floats `ids`, the shape an `in` sub-query
// gives.
dstd::SharedPtr<const dataframe::DataFrame> float_ids(
    std::initializer_list<double> ids) {
    auto f = dstd::make_shared<dataframe::DataFrame>();
    const dstd::Vector<double> v(ids);
    f->names = dstd::make_shared_strings({"run"});
    f->columns.push_back(dataframe::Series::flat_f64(
        v.data(), static_cast<std::int64_t>(v.size())));
    return f;
}

// `text`'s scan filter with every lookup bound to `table`.
Query bound(dstd::StringView text,
            const dstd::SharedPtr<const dataframe::DataFrame>& table) {
    auto p = compile_program(text, {}, nullptr);
    REQUIRE_MESSAGE(p.has_value(), (p ? dstd::String() : p.error().format()));
    REQUIRE(p->main.filter);
    for (const TLookup* l : lookups(p->main))
        l->slot->table = dftu_utils_test::ok(
            dftracer::utils::dataframe::query::make_lookup_table(*l, table));
    return duql::detail::QueryAccess::from_node(clone(*p->main.filter));
}

Query bound(dstd::StringView text) { return bound(text, runs()); }

bool on_json(const Query& q, dstd::StringView json) {
    simdjson::dom::parser parser;
    simdjson::dom::element doc;
    REQUIRE(parser.parse(json.data(), json.size()).get(doc) ==
            simdjson::SUCCESS);
    return eval_json(q, dftracer::utils::json::JsonValue(doc));
}

bool on_map(const Query& q, std::int64_t run) {
    ValueMap m;
    m["run"] = Cell{run};
    return q.evaluate(m);
}

}  // namespace

TEST_CASE("lookups evaluate on JSON and flattened records") {
    const dstd::String lets = "let runs = where run > 0; ";
    const Query arrow =
        bound(dstd::fmt<"{}where run -> runs.app == \"laghos\"">(lets));
    CHECK(on_json(arrow, R"({"run":1})"));
    CHECK_FALSE(on_json(arrow, R"({"run":2})"));
    CHECK_FALSE(on_json(arrow, R"({"run":3})"));
    CHECK_FALSE(on_json(arrow, R"({})"));
    CHECK(on_map(arrow, 1));
    CHECK_FALSE(on_map(arrow, 2));
    CHECK(on_json(bound(dstd::fmt<"{}where run -> runs.nope is missing">(lets)),
                  R"({"run":1})"));

    // Run 2 has two rows with equal values: one value, no conflict.
    const Query same =
        bound(dstd::fmt<"{}where (run -> runs.app) ?? \"x\" == \"amg\"">(lets));
    CHECK(on_json(same, R"({"run":2})"));
}

TEST_CASE("a lookup keys floats as a group does: one NaN, -0.0 is 0.0") {
    const dstd::String lets = "let runs = where run == run; ";
    const Query by_tag = bound(
        dstd::fmt<"{}where run -> runs.app == \"nan\"">(lets), float_runs());
    const Query zero = bound(
        dstd::fmt<"{}where run -> runs.app == \"zero\"">(lets), float_runs());
    const auto on_double = [](const Query& q, double v) {
        ValueMap m;
        m["run"] = Cell{v};
        return q.evaluate(m);
    };
    CHECK(on_double(by_tag, std::numeric_limits<double>::quiet_NaN()));
    CHECK(on_double(by_tag, -std::numeric_limits<double>::quiet_NaN()));
    CHECK(on_double(by_tag, std::numeric_limits<double>::signaling_NaN()));
    CHECK_FALSE(on_double(by_tag, 1.5));
    CHECK(on_double(zero, 0.0));
    CHECK(on_double(zero, -0.0));
    CHECK_FALSE(on_double(zero, std::numeric_limits<double>::quiet_NaN()));
}

TEST_CASE("a semi-join keys a NaN subject as a group does") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const dstd::String lets = "let runs = where run == run; ";
    const auto on_double = [](const Query& q, double v) {
        ValueMap m;
        m["run"] = Cell{v};
        m["name"] = Cell{dstd::String("a")};
        return q.evaluate(m);
    };
    const Query in =
        bound(dstd::fmt<"{}where name == \"a\" and run in (from runs | select "
                        "run)">(lets),
              float_ids({nan, -0.0, 1.5}));
    CHECK(on_double(in, nan));
    CHECK(on_double(in, -nan));
    CHECK(on_double(in, -0.0));
    CHECK_FALSE(on_double(in, 2.5));

    const Query without_nan =
        bound(dstd::fmt<"{}where name == \"a\" and run in (from runs | select "
                        "run)">(lets),
              float_ids({1.5}));
    CHECK_FALSE(on_double(without_nan, nan));
}

TEST_CASE(
    "a range semi-join keys a NaN subject, and a NaN bound matches no row") {
    auto side = dstd::make_shared<dataframe::DataFrame>();
    const double run[] = {std::numeric_limits<double>::quiet_NaN(), 1.5};
    const std::int64_t ts[] = {10, 20};
    side->names = dstd::make_shared_strings({"run", "[duql]range"});
    side->columns.push_back(dataframe::Series::flat_f64(run, 2));
    side->columns.push_back(dataframe::Series::flat_i64(ts, 2));
    const Query in =
        bound("where run in (from data | where ts < ^.ts | select run)", side);
    const Query not_in = bound(
        "where run not in (from data | where ts < ^.ts | select run)", side);
    const auto row = [](const Query& q, double run_value, double ts_value) {
        ValueMap m;
        m["run"] = Cell{run_value};
        m["ts"] = Cell{ts_value};
        return q.evaluate(m);
    };
    const double nan = std::numeric_limits<double>::quiet_NaN();
    CHECK(row(in, nan, 15));
    CHECK_FALSE(row(not_in, nan, 15));
    CHECK_FALSE(row(in, 1.5, 15));
    CHECK(row(not_in, 1.5, 15));
    CHECK_FALSE(row(in, nan, 5));
    CHECK(row(not_in, nan, 5));
    CHECK(row(in, 1.5, 25));
    CHECK_FALSE(row(in, nan, nan));
    CHECK(row(not_in, nan, nan));
}

TEST_CASE("an arrow's conflicting values fail in a value position") {
    auto f = dstd::make_shared<dataframe::DataFrame>();
    const std::int64_t ids[] = {1, 1};
    f->names = dstd::make_shared_strings({"run", "app"});
    f->columns.push_back(dataframe::Series::flat_i64(ids, 2));
    f->columns.push_back(dataframe::Series::strings(
        dstd::Vector<dstd::String>{"laghos", "amg"}));
    auto p = compile_program(
        "let runs = where run > 0; where (run -> runs.app) ?? \"\" == \"amg\"",
        {}, nullptr);
    REQUIRE(p);
    for (const TLookup* l : lookups(p->main))
        l->slot->table = dftu_utils_test::ok(
            dftracer::utils::dataframe::query::make_lookup_table(*l, f));
    const Query q =
        duql::detail::QueryAccess::from_node(clone(*p->main.filter));
    CHECK_FALSE(lookup_failure(duql::detail::QueryAccess::root(q)));
    (void)on_json(q, R"({"run":1})");
    const auto failure = lookup_failure(duql::detail::QueryAccess::root(q));
    REQUIRE(failure);
    CHECK(failure->message.find("'runs'") != dstd::String::npos);
    CHECK(failure->message.find("key 1") != dstd::String::npos);
    // In a comparison, any matching row may make it hold.
    auto any = compile_program(
        "let runs = where run > 0; where run -> runs.app == \"amg\"", {},
        nullptr);
    REQUIRE(any);
    for (const TLookup* l : lookups(any->main))
        l->slot->table = dftu_utils_test::ok(
            dftracer::utils::dataframe::query::make_lookup_table(*l, f));
    CHECK(
        on_json(duql::detail::QueryAccess::from_node(clone(*any->main.filter)),
                R"({"run":1})"));
}

TEST_CASE("a lookup leaf is a residual to subsumption") {
    const Query q =
        bound("let runs = where run > 0; where run -> runs.app == \"amg\"");
    const Query plain = duql::detail::QueryAccess::from_node(
        clone(*compile_program("where run == 1", {}, nullptr)->main.filter));
    CHECK_FALSE(query_subsumes(duql::detail::QueryAccess::root(plain),
                               duql::detail::QueryAccess::root(q)));
    CHECK_FALSE(query_subsumes(duql::detail::QueryAccess::root(q),
                               duql::detail::QueryAccess::root(plain)));
}

TEST_CASE("an unbound lookup ends the process" * doctest::skip()) {
    fresh_process::announce_abort();
    auto p = compile_program(
        "let runs = where run > 0; where run -> runs.app == \"amg\"", {},
        nullptr);
    REQUIRE(p);
    const Query q =
        duql::detail::QueryAccess::from_node(clone(*p->main.filter));
    (void)on_json(q, R"({"run":1})");
}

TEST_CASE("an unbound lookup fails loudly") {
    const auto result =
        fresh_process::run("an unbound lookup ends the process");
    CHECK(result.aborted_with("was read before its rows were bound"));
}

TEST_CASE("a joined sub-query term leaves the scan filter") {
    auto p = compile_program(
        "where name == \"a\" and run in (from data | select run) and "
        "dur > (from data | where run == ^.run | agg { m = mean(dur) }) and "
        "dur > (from data | where ts < ^.ts | agg { m = max(dur) }) and "
        "not (run in (from data | select run))",
        {}, nullptr);
    REQUIRE_MESSAGE(p.has_value(), (p ? dstd::String() : p.error().format()));
    REQUIRE(p->main.filter);
    CHECK(p->main.filter_text.find("name") != dstd::String::npos);
    CHECK(p->main.filter_text.find("run in (") != dstd::String::npos);
    CHECK(p->main.filter_text.find("range < ts") != dstd::String::npos);
    CHECK(p->main.filter_text.find(" on run") == dstd::String::npos);
    CHECK(p->main.filter_text.find("not") == dstd::String::npos);
    CHECK(p->main.stages.size() == 2);
    dstd::Vector<const TLookup*> joins;
    dstd::Vector<const TLookup*> sets;
    for (const TLookup* l : lookups(p->main)) {
        if (joined(*l)) joins.push_back(l);
        if (l->key_set) sets.push_back(l);
    }
    CHECK(joins.size() == 2);
    CHECK(sets.size() == 1);
    const auto refused = dftracer::utils::dataframe::query::make_lookup_table(
        *joins.front(), runs());
    REQUIRE(!refused.has_value());
    CHECK(dftracer::utils::common::errorcode_of(refused.error()) ==
          dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("a range sub-query reads the rows between the enclosing bounds") {
    // pid 1: (ts 10, dur 5) (20, 9) (20, 1) (30, null) (null, 100);
    // pid 2: (15, 7).
    auto side = dstd::make_shared<dataframe::DataFrame>();
    const std::int64_t dur[] = {5, 9, 1, 0, 100, 7};
    const std::int64_t pid[] = {1, 1, 1, 1, 1, 2};
    const std::int64_t ts[] = {10, 20, 20, 30, 0, 15};
    const std::uint8_t dur_valid[] = {0b110111};
    const std::uint8_t ts_valid[] = {0b101111};
    side->names = dstd::make_shared_strings(
        {"[duql]value", "[duql]key_0", "[duql]range"});
    side->columns.push_back(dataframe::Series::flat_i64(dur, 6, dur_valid));
    side->columns.push_back(dataframe::Series::flat_i64(pid, 6));
    side->columns.push_back(dataframe::Series::flat_i64(ts, 6, ts_valid));

    auto lookup_of = [&](dstd::StringView text) {
        auto p = compile_program(text, {}, nullptr);
        REQUIRE_MESSAGE(p.has_value(),
                        (p ? dstd::String() : p.error().format()));
        dstd::SharedPtr<Program> program =
            dstd::make_shared<Program>(std::move(*p));
        const TLookup* found = nullptr;
        for (const TLookup* l : lookups(program->main)) {
            REQUIRE(l->range != RangeRead::None);
            l->slot->table = dftu_utils_test::ok(
                dftracer::utils::dataframe::query::make_lookup_table(*l, side));
            found = l;
        }
        REQUIRE(found);
        return dstd::make_pair(program, found);
    };

    const auto [p, l] = lookup_of(
        "where dur == (from data | where pid == ^.pid and ts < ^.ts | agg { "
        "m = max(dur) })");
    const Query q =
        duql::detail::QueryAccess::from_node(clone(*p->main.filter));
    CHECK(on_json(q, R"({"pid":1,"ts":25,"dur":9})"));
    CHECK(on_json(q, R"({"pid":1,"ts":20,"dur":5})"));
    CHECK(on_json(q, R"({"pid":1,"ts":20.5,"dur":9})"));
    CHECK_FALSE(on_json(q, R"({"pid":1,"ts":10,"dur":0})"));
    CHECK_FALSE(on_json(q, R"({"pid":1,"ts":"x","dur":9})"));
    CHECK_FALSE(on_json(q, R"({"pid":2,"ts":10,"dur":7})"));
    CHECK(on_json(q, R"({"pid":2,"ts":16,"dur":7})"));

    // A NaN bound is not a range value: no row lies below it.
    ValueMap nan_bound;
    nan_bound["pid"] = Cell{std::int64_t{1}};
    nan_bound["ts"] = Cell{std::numeric_limits<double>::quiet_NaN()};
    nan_bound["dur"] = Cell{std::int64_t{9}};
    CHECK_FALSE(q.evaluate(nan_bound));

    auto words = dstd::make_shared<dataframe::DataFrame>();
    words->names = side->names;
    words->columns.push_back(dataframe::Series::strings(
        dstd::Vector<dstd::String>{"1", "2", "3", "4", "5", "6"}));
    words->columns.push_back(side->columns[1].share());
    words->columns.push_back(side->columns[2].share());
    auto summed = compile_program(
        "derive v = (from data | where pid == ^.pid and ts between ^.lo and "
        "^.hi | agg { v = sum(dur) })",
        {}, nullptr);
    REQUIRE(summed.has_value());
    for (const TLookup* t : lookups(summed->main)) {
        const auto made =
            dftracer::utils::dataframe::query::make_lookup_table(*t, words);
        REQUIRE_FALSE(made.has_value());
        CHECK(dstd::String(made.error().message()).find("cast it") !=
              dstd::String::npos);
    }

    const std::int64_t opid[] = {1, 1, 1, 2, 3, 1, 1};
    const std::int64_t lo[] = {10, 11, 0, 0, 0, 0, 0};
    const std::int64_t hi[] = {20, 30, 5, 100, 100, 100, 100};
    const std::uint8_t lo_valid[] = {0b0111111};
    const std::uint8_t hi_valid[] = {0b1011111};
    const dataframe::Series k = dataframe::Series::flat_i64(opid, 7);
    const dataframe::Series a = dataframe::Series::flat_i64(lo, 7, lo_valid);
    const dataframe::Series b = dataframe::Series::flat_i64(hi, 7, hi_valid);
    const dstd::Vector<const dataframe::Series*> keys = {&k, &a, &b};
    auto band = [&](dstd::StringView agg) {
        const auto [bp, bl] = lookup_of(
            dstd::fmt<"derive v = (from data | where pid == ^.pid and ts "
                      "between ^.lo and ^.hi | agg { v = {} })">(agg));
        return dftu_utils_test::ok(
            dftracer::utils::dataframe::query::lookup_column(*bl, keys, 7));
    };
    auto ints = [](const dataframe::Series& s) {
        dstd::Vector<dstd::String> out;
        for (std::int64_t r = 0; r < s.length(); ++r)
            out.push_back(s.is_null(r)
                              ? "null"
                              : dstd::to_string(s.cast(dataframe::TypeId::Int64)
                                                    .data<std::int64_t>()[r]));
        return out;
    };
    using V = dstd::Vector<dstd::String>;
    CHECK(ints(band("count()")) == V{"3", "3", "0", "1", "0", "0", "0"});
    CHECK(ints(band("count(dur)")) == V{"3", "2", "0", "1", "0", "0", "0"});
    CHECK(ints(band("sum(dur)")) ==
          V{"15", "10", "null", "7", "null", "null", "null"});
    CHECK(ints(band("min(dur)")) ==
          V{"1", "1", "null", "7", "null", "null", "null"});
    CHECK(ints(band("max(dur)")) ==
          V{"9", "9", "null", "7", "null", "null", "null"});
    const dataframe::Series mean = band("mean(dur)");
    CHECK(mean.type() == dataframe::TypeId::Float64);
    CHECK(mean.data<double>()[0] == doctest::Approx(5.0));
    CHECK(mean.is_null(2));

    const auto [sp, sl] = lookup_of(
        "derive v = (from data | where pid == ^.pid and ts between ^.lo and "
        "^.hi | select dur)");
    const std::int64_t huge[] = {
        std::numeric_limits<std::int64_t>::max(), 1, 0, 0, 0, 0};
    side->columns[0] = dataframe::Series::flat_i64(huge, 6);
    const auto [op, ol] = lookup_of(
        "derive v = (from data | where pid == ^.pid and ts between ^.lo and "
        "^.hi | agg { v = sum(dur) })");
    // A sum past int64 is a null, as in a group, and the others keep theirs.
    const dataframe::Series past = dftu_utils_test::ok(
        dftracer::utils::dataframe::query::lookup_column(*ol, keys, 7));
    CHECK(past.type() == dataframe::TypeId::Int64);
    CHECK(ints(past)[0] == "null");
    CHECK(past.null_count() < 7);
    side->columns[0] = dataframe::Series::flat_i64(dur, 6, dur_valid);

    const std::int64_t one_lo[] = {10, 0};
    const std::int64_t one_hi[] = {10, 100};
    const dataframe::Series k2 = dataframe::Series::flat_i64(opid, 2);
    const dataframe::Series a2 = dataframe::Series::flat_i64(one_lo, 2);
    const dataframe::Series b2 = dataframe::Series::flat_i64(one_hi, 1);
    CHECK(
        ints(dftu_utils_test::ok(
            dftracer::utils::dataframe::query::lookup_column(
                *sl,
                dftu_utils_test::span_of<
                    const dftracer::utils::dataframe::Series*>({&k2, &a2, &b2}),
                1))) == V{"5"});
    const dataframe::Series b3 = dataframe::Series::flat_i64(one_hi + 1, 1);
    const dataframe::Series a3 = dataframe::Series::flat_i64(one_lo + 1, 1);
    const auto conflict = dftracer::utils::dataframe::query::lookup_column(
        *sl,
        dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
            {&k2, &a3, &b3}),
        1);
    REQUIRE(!conflict.has_value());
    const dstd::String error(conflict.error().message());
    CHECK(error.find("rows in the range") != dstd::String::npos);
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {

// `n` rows of the range sub-queries, each with a key of its own.
dataframe::DataFrame many_rows(std::int64_t n) {
    dstd::Vector<dstd::String> keys;
    dstd::Vector<dstd::String> texts;
    for (std::int64_t i = 0; i < n; ++i) {
        keys.push_back(dstd::fmt<"a key that has a block of its own {}">(i));
        texts.push_back(dstd::fmt<"\"a text that has a block too {}\"">(i));
    }
    dataframe::DataFrame out;
    out.names = dstd::make_shared_strings(
        {"[duql]value", "[duql]key_0", "[duql]range"});
    const dataframe::Series json = dataframe::Series::strings(texts).as_json();
    out.columns.push_back(json.share());
    out.columns.push_back(dataframe::Series::strings(keys));
    out.columns.push_back(json.share());
    return out;
}

}  // namespace

TEST_CASE("a lookup asks for no block that it cannot be refused") {
    for (const dstd::StringView text :
         {dstd::StringView("let runs = where run > 0; derive v = run -> "
                           "runs.app"),
          dstd::StringView(
              "derive v = (from data | where pid == ^.pid and ts between ^.lo "
              "and ^.hi | agg { v = max(dur) })")}) {
        CAPTURE(text);
        auto p = compile_program(text, {}, nullptr);
        REQUIRE_MESSAGE(p.has_value(),
                        (p ? dstd::String() : p.error().format()));
        const auto found = lookups(p->main);
        REQUIRE(found.size() == 1);
        const TLookup& l = *found.front();
        const auto run =
            [&](const dstd::SharedPtr<const dataframe::DataFrame>& side)
            -> dstd::Result<dataframe::Series> {
            DFTRACER_UTILS_TRY(l.slot->table,
                               dataframe::query::make_lookup_table(l, side));
            const dataframe::Series* const keys[] = {
                &side->columns[1], &side->columns[2], &side->columns[2]};
            const std::size_t of_range = l.range == RangeRead::None ? 1 : 3;
            return dataframe::query::lookup_column(
                l, dstd::Span<const dataframe::Series* const>(keys, of_range),
                side->num_rows());
        };
        const auto side = [&](std::int64_t n) {
            auto f = dstd::make_shared<dataframe::DataFrame>(many_rows(n));
            if (l.range == RangeRead::None)
                f->names = dstd::make_shared_strings({"app", "run", "other"});
            return dstd::SharedPtr<const dataframe::DataFrame>(std::move(f));
        };
        const auto plain_bytes = [&](std::int64_t n) {
            const auto rows = side(n);
            memory::detail::PlainBlocks blocks;
            auto out = run(rows);
            blocks.stop();
            dstd::String got;
            dstd::String want;
            dataframe::op_inputs::append_rows(
                got, dftu_utils_test::ok(std::move(out)));
            dataframe::op_inputs::append_rows(want, rows->columns[0]);
            CHECK(got == want);
            return blocks.total();
        };
        plain_bytes(100);
        CHECK(plain_bytes(40'000) < plain_bytes(2000) + 10'000);
        const auto few = side(200);
        CHECK(dataframe::op_inputs::refuse_steps([&] { return run(few); }) >
              10);
    }
}
#endif
