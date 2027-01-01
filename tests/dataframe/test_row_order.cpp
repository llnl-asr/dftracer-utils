// SPDX-License-Identifier: MIT
// The rows of a plan come in input order also when the parts of its sources
// do not, and a source is asked for that order only when the plan needs it.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/out_of_order.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

using dftu_utils_test::ok;
using Texts = dstd::Vector<dstd::String>;
using Counter = dstd::SharedPtr<std::atomic<int>>;

Counter counter() { return dstd::make_shared<std::atomic<int>>(0); }

constexpr std::int64_t ROWS = 60;

// Keys of which each is there 5 times, and one of 7 rows with none.
DataFrame left_rows() {
    dstd::Vector<std::int64_t> k, g, l;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        k.push_back(i % 12);
        g.push_back(i % 7 == 0 ? -1 : i * 3 % 5);
        l.push_back(i);
    }
    dstd::Vector<bool> valid;
    for (const std::int64_t v : g) valid.push_back(v >= 0);
    return frame({"k", "g", "l"}, i64s(k), i64s(g, bits_of(valid)), i64s(l));
}

// Each key of 0..7 is there 5 times, far apart, and 20 to 23 match nothing.
DataFrame right_rows() {
    dstd::Vector<std::int64_t> k, r;
    for (std::int64_t i = 0; i < 44; ++i) {
        k.push_back(i < 40 ? i % 8 : 20 + i % 4);
        r.push_back(1000 + i);
    }
    return frame({"k", "r"}, i64s(k), i64s(r));
}

// `rows` rows whose column `v` holds a list of 0 to 3 of them each.
LazyFrame with_lists(const LazyFrame& rows, const LazyFrame& items) {
    return rows.join(items, {"k"}, JoinHow::Nest, "v");
}

using Plan = LazyFrame (*)(const LazyFrame& left, const LazyFrame& right);

struct Case {
    dstd::StringView name;
    Plan plan;
    // Whether a small budget may take the order of its rows.
    bool can_spill = false;
    // Whether a collect needs its input in order: the output has no place.
    bool needs_input_in_order = false;
};

const Case CASES[] = {
    {"plain", [](const LazyFrame& l, const LazyFrame&) { return l; }},
    {"filter",
     [](const LazyFrame& l, const LazyFrame&) {
         return l.filter(dataframe::col(2) > std::int64_t{4});
     }},
    {"with_column",
     [](const LazyFrame& l, const LazyFrame&) {
         return l.with_column(
             "z", dataframe::col(2) + dataframe::lit(std::int64_t{1}));
     }},
    {"fill_null",
     [](const LazyFrame& l, const LazyFrame&) { return l.fill_null(9.0); }},
    {"fill_nan",
     [](const LazyFrame& l, const LazyFrame&) { return l.fill_nan(9.0); }},
    {"drop_nulls",
     [](const LazyFrame& l, const LazyFrame&) { return l.drop_nulls(); }},
    {"select",
     [](const LazyFrame& l, const LazyFrame&) {
         return l.select({"g", "l"}).rename({"g", "l"});
     }},
    {"column op",
     [](const LazyFrame& l, const LazyFrame&) {
         OpArgs args;
         args.str(1, "l").str(2, "dftu.series.negate").str(3, "").str(6, "");
         return l.frame_op("dftu.frame.column_op", args, {}, {"k", "g", "l"});
     }},
    {"concat",
     [](const LazyFrame& l, const LazyFrame&) { return l.concat(l); }},
    {"semi join",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.join(r, {"k"}, JoinHow::Semi);
     },
     true},
    {"left join",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.join(r, {"k"}, JoinHow::Left);
     },
     true},
    {"inner join",
     [](const LazyFrame& l, const LazyFrame& r) { return l.join(r, {"k"}); },
     true},
    {"right join",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.join(r, {"k"}, JoinHow::Right);
     },
     true},
    {"outer join",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.join(r, {"k"}, JoinHow::Outer);
     },
     true},
    {"inner join twice",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.join(r, {"k"}).join(r, {"k"});
     },
     true},
    {"semi join after an inner join",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.join(r, {"k"}).join(r, {"k"}, JoinHow::Semi);
     },
     true},
    {"outer join of no left row",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.filter(dataframe::col(2) > ROWS)
             .join(r, {"k"}, JoinHow::Outer);
     },
     true},
    {"concat of a join",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.join(r, {"k"}, JoinHow::Left)
             .select({"k", "g", "l"})
             .concat(
                 l.with_column("l", dataframe::col(2) + dataframe::lit(ROWS)));
     },
     true},
    {"concat after no row",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.filter(dataframe::col(2) > ROWS)
             .concat(l.join(r, {"k"}).select({"k", "g", "l"}));
     },
     true},
    {"cross join",
     [](const LazyFrame& l, const LazyFrame& r) {
         return l.join(r, dstd::Vector<dstd::String>{}, JoinHow::Cross);
     },
     false, true},
    {"explode",
     [](const LazyFrame& l, const LazyFrame& r) {
         return with_lists(l, r).explode("v");
     },
     true, true},
    {"unnest",
     [](const LazyFrame& l, const LazyFrame& r) {
         return with_lists(l, r).unnest("v");
     },
     true, true},
    {"explode after an inner join",
     [](const LazyFrame& l, const LazyFrame& r) {
         return with_lists(l.join(r, {"k"}), r).explode("v");
     },
     true, true},
    {"inner join after an explode",
     [](const LazyFrame& l, const LazyFrame& r) {
         return with_lists(l, r).explode("v").join(r, {"k"});
     },
     true, true},
    {"unpivot",
     [](const LazyFrame& l, const LazyFrame&) {
         return l.unpivot({"g"}, {"l"});
     },
     false, true},
    {"to_dummies",
     [](const LazyFrame& l, const LazyFrame&) { return l.to_dummies("k"); },
     false, true},
};

Texts eager(const Case& c) {
    const DataFrame want = run(c.plan(left_rows().lazy(), right_rows().lazy())
                                   .memory_budget(memory::NO_SPILL_BUDGET)
                                   .collect());
    REQUIRE(want.num_rows() > 0);
    return texts_of({&want, 1});
}

Texts collected(const LazyFrame& plan, std::int64_t rows = 0) {
    const DataFrame got = run(plan.collect(rows));
    return texts_of({&got, 1});
}

Texts streamed(const LazyFrame& plan, std::int64_t rows = 1000) {
    return texts_of(morsels(plan, rows));
}

Texts from_cursor(const LazyFrame& plan) {
    auto cursor = ok(plan.open_cursor());
    Texts out;
    const auto pull = [&]() -> coro::CoroTask<dstd::Result<void>> {
        for (;;) {
            auto m = co_await cursor->next(1000);
            if (!m) co_return m.error();
            if (!*m) co_return dstd::Result<void>{};
            DataFrame part;
            part.columns = std::move((*m)->columns);
            part.names.resize(part.columns.size());
            const Texts rows = texts_of({&part, 1});
            out.insert(out.end(), rows.begin(), rows.end());
        }
    };
    ok(default_runtime().submit(pull()).get());
    return out;
}

Texts sorted(Texts rows) {
    std::sort(rows.begin(), rows.end());
    return rows;
}

// The rows of `plan` as text, each number as a double.
Texts numbers(const LazyFrame& plan, std::int64_t rows = 0) {
    DataFrame got = run(plan.collect(rows));
    for (Series& c : got.columns) c = c.cast(TypeId::Float64);
    return texts_of({&got, 1});
}

// Does not say the types of its columns.
class UntypedParts final : public PartsWithIds {
   public:
    using PartsWithIds::PartsWithIds;
    Schema schema() const override {
        Schema s = PartsWithIds::schema();
        for (Field& f : s.fields) f.type = scalar(TypeId::Unknown);
        return s;
    }
};

// A source that says whether it was asked to aggregate, and does not.
class OfferedGroups final : public PartsWithIds {
   public:
    OfferedGroups(dstd::Vector<DataFrame> parts, dstd::Vector<std::int64_t> ids,
                  Counter ordered, Counter offered)
        : PartsWithIds(std::move(parts), std::move(ids), std::move(ordered)),
          offered_(std::move(offered)) {}
    dstd::Optional<SourceApplication> apply_aggregation(
        const AggregateSpec&) const override {
        ++*offered_;
        return dstd::nullopt;
    }

   private:
    Counter offered_;
};

}  // namespace

TEST_SUITE("row order") {
    TEST_CASE("a stream gives the rows in input order") {
        for (const Case& c : CASES) {
            CAPTURE(c.name);
            const Texts want = eager(c);
            const auto plan = [&] {
                return c.plan(out_of_order(left_rows(), 7),
                              out_of_order(right_rows(), 5));
            };
            CHECK(streamed(plan()) == want);
            CHECK(streamed(plan(), 2) == want);
            const Texts tight = streamed(plan().memory_budget(1));
            if (c.can_spill)
                CHECK(sorted(tight) == sorted(want));
            else
                CHECK(tight == want);
            if (c.name != "to_dummies") CHECK(from_cursor(plan()) == want);
        }
    }

    TEST_CASE("a collect gives the rows in input order") {
        for (const Case& c : CASES) {
            CAPTURE(c.name);
            const Counter ordered = counter();
            const Texts want = eager(c);
            const LazyFrame plan = c.plan(out_of_order(left_rows(), 7, ordered),
                                          out_of_order(right_rows(), 5));
            CHECK(collected(plan) == want);
            CHECK((*ordered > 0) == c.needs_input_in_order);
            CHECK(collected(plan, 2) == want);
            const Texts tight = collected(plan.memory_budget(1));
            if (c.can_spill)
                CHECK(sorted(tight) == sorted(want));
            else
                CHECK(tight == want);
        }
    }

    TEST_CASE("the first and the last row are those of the input order") {
        for (const Case& c : CASES) {
            CAPTURE(c.name);
            // It has no column `l`.
            if (c.name == "unpivot") continue;
            const auto ends = [](const LazyFrame& plan) {
                return sorted(collected(
                    plan.group_by("g", {GroupAgg{Agg::First, "l", "a"},
                                        GroupAgg{Agg::Last, "l", "b"}})));
            };
            const Texts want =
                ends(c.plan(left_rows().lazy(), right_rows().lazy())
                         .memory_budget(memory::NO_SPILL_BUDGET));
            const LazyFrame plan = c.plan(out_of_order(left_rows(), 7),
                                          out_of_order(right_rows(), 5));
            CHECK(ends(plan) == want);
            // Its columns come from its rows, which have to fit then.
            if (c.name != "to_dummies")
                CHECK(ends(plan.memory_budget(1)) == want);
            CHECK(collected(plan.head(3)) ==
                  collected(
                      c.plan(left_rows().lazy(), right_rows().lazy()).head(3)));
            CHECK(collected(plan.tail(3)) ==
                  collected(
                      c.plan(left_rows().lazy(), right_rows().lazy()).tail(3)));
        }
    }

    TEST_CASE("a long list stays in order under a small budget") {
        dstd::Vector<std::int64_t> k(3000, 1), r;
        for (std::int64_t i = 0; i < 3000; ++i) r.push_back(i);
        const DataFrame lists =
            run(with_lists(left_rows().lazy(),
                           frame({"k", "r"}, i64s(k), i64s(r)).lazy())
                    .collect());
        const Texts want = collected(lists.lazy().explode("v"));
        const LazyFrame plan =
            out_of_order(lists, 2).explode("v").memory_budget(4096);
        CHECK(collected(plan) == want);
        CHECK(streamed(plan, 100) == want);
    }

    TEST_CASE("a join that has to type its left side first keeps the order") {
        const auto typed_late = [](bool is_placed) {
            // One part has the keys as doubles, so the join reads all of them.
            const DataFrame rows = left_rows();
            dstd::Vector<DataFrame> parts;
            dstd::Vector<std::int64_t> ids;
            for (std::int64_t at = ROWS - 10; at >= 0; at -= 10) {
                DataFrame part = rows.slice(at, 10);
                if (at == 20)
                    part.columns[0] = part.columns[0].cast(TypeId::Float64);
                parts.push_back(std::move(part));
                ids.push_back(at);
            }
            const LazyFrame left = LazyFrame::scan(
                dstd::make_shared<UntypedParts>(std::move(parts), ids));
            const LazyFrame right = right_rows().slice(0, 16).lazy();
            return is_placed ? left.join(right, {"k"}).join(right, {"k"})
                             : left.join(right, {"k"}, JoinHow::Left);
        };
        for (const bool is_placed : {false, true}) {
            CAPTURE(is_placed);
            const LazyFrame rows = left_rows().lazy();
            const LazyFrame right = right_rows().slice(0, 16).lazy();
            const Texts want =
                numbers(is_placed ? rows.join(right, {"k"}).join(right, {"k"})
                                  : rows.join(right, {"k"}, JoinHow::Left));
            CHECK(numbers(typed_late(is_placed)) == want);
            CHECK(numbers(typed_late(is_placed), 2) == want);
#if DFTRACER_UTILS_TEST_PROBES
            // The left rows wait on disk, and the join stays in memory.
            const auto written = spill::g_spill_write_count.load();
            CHECK(numbers(typed_late(is_placed).memory_budget(2048)) == want);
            CHECK(spill::g_spill_write_count.load() > written);
#endif
        }
    }

    TEST_CASE("a batch gives each of its plans in input order") {
        const LazyFrame rows = out_of_order(left_rows(), 7);
        const LazyFrame right = out_of_order(right_rows(), 5);
        const auto plans = [&right](const LazyFrame& f) {
            return dstd::Vector<LazyFrame>{
                f, f.to_dummies("k"), f.join(right, {"k"}),
                f.filter(dataframe::col(2) > std::int64_t{4})};
        };
        const dstd::Vector<DataFrame> got =
            ok(default_runtime().submit(collect_all(plans(rows))).get());
        const dstd::Vector<LazyFrame> alone = plans(left_rows().lazy());
        REQUIRE(got.size() == alone.size());
        for (std::size_t i = 0; i < got.size(); ++i) {
            CAPTURE(i);
            CHECK(texts_of({&got[i], 1}) == collected(alone[i]));
        }
    }

    TEST_CASE("a concat keeps the order of a side after a join on disk") {
        const LazyFrame rows = out_of_order(left_rows(), 7);
        const auto names = dstd::Vector<dstd::String>{"k", "g", "l"};
        const LazyFrame plan = rows.join(out_of_order(right_rows(), 5), {"k"})
                                   .select(names)
                                   .concat(rows)
                                   .memory_budget(1);
        const Texts want = collected(left_rows().lazy());
        for (const Texts& got : {collected(plan), streamed(plan)}) {
            REQUIRE(got.size() > want.size());
            CHECK(Texts(got.end() - ROWS, got.end()) == want);
        }
    }

    TEST_CASE("only a reader of rows in order asks a scan for the order") {
        using Read = void (*)(const LazyFrame&);
        const auto asked = [](dstd::StringView what, int times, Read read) {
            CAPTURE(what);
            const Counter ordered = counter();
            read(out_of_order(left_rows(), 7, ordered));
            CHECK(*ordered == times);
        };
        asked("collect", 0, [](const LazyFrame& f) { (void)collected(f); });
        asked("stream", 1, [](const LazyFrame& f) { (void)streamed(f); });
        asked("cursor", 1, [](const LazyFrame& f) { (void)from_cursor(f); });
        asked("collect of a left side", 0, [](const LazyFrame& f) {
            (void)collected(f.join(right_rows().lazy(), {"k"}, JoinHow::Left));
        });
        asked("stream of a left side", 1, [](const LazyFrame& f) {
            (void)streamed(f.join(right_rows().lazy(), {"k"}, JoinHow::Left));
        });
        for (const Read read :
             {Read{[](const LazyFrame& f) { (void)collected(f); }},
              Read{[](const LazyFrame& f) { (void)streamed(f); }}}) {
            static Read g_read;
            g_read = read;
            asked("group-by", 0, [](const LazyFrame& f) {
                g_read(f.group_by("k", {GroupAgg{Agg::Sum, "l", "s"}}));
            });
            asked("sort", 0,
                  [](const LazyFrame& f) { g_read(f.sort_by("l")); });
            asked("topk", 0,
                  [](const LazyFrame& f) { g_read(f.topk("l", 5)); });
            asked("describe", 0,
                  [](const LazyFrame& f) { g_read(f.describe()); });
        }
    }

    TEST_CASE("a source still aggregates for a reader that shows the groups") {
        const auto offers = [](Plan plan) {
            const Counter ordered = counter();
            const Counter offered = counter();
            dstd::Vector<DataFrame> parts;
            const dstd::Vector<dstd::String> read{"k", "l"};
            const DataFrame rows = ok(left_rows().select(read));
            parts.push_back(rows.slice(30, 30));
            parts.push_back(rows.slice(0, 30));
            const LazyFrame groups =
                LazyFrame::scan(dstd::make_shared<OfferedGroups>(
                                    std::move(parts),
                                    dstd::Vector<std::int64_t>{30, 0}, ordered,
                                    offered))
                    .group_by("k", {GroupAgg{Agg::Sum, "l", "s"}});
            const LazyFrame whole = plan(left_rows().lazy(), groups);
            (void)collected(whole);
            CHECK(*offered > 0);
            *offered = 0;
            (void)streamed(whole);
            CHECK(*offered > 0);
            CHECK(*ordered == 0);
        };
        offers([](const LazyFrame&, const LazyFrame& g) { return g; });
        offers([](const LazyFrame& l, const LazyFrame& g) {
            return l.join(g, {"k"}, JoinHow::Left);
        });
        offers([](const LazyFrame& l, const LazyFrame& g) {
            return l.select({"k", "l"}).rename({"k", "s"}).concat(g);
        });
        // Each side of this one is collected before the plan runs.
        offers([](const LazyFrame& l, const LazyFrame& g) {
            return g.concat(l.select({"k"}).to_dummies("k"));
        });
    }
}
