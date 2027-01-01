// SPDX-License-Identifier: MIT
// A join of two tables in memory runs there when it fits the budget, and as a
// stream that spills when it does not. Both give the same table.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/disk_room.h>
#include <dataframe/frame_values.h>
#include <dataframe/most_read.h>
#include <dataframe/op_inputs.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/refuse_steps.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/dataframe/exec/eager.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <doctest/doctest.h>
#include <runtime/cap_wait.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;
using dftu_utils_test::ok;
using op_inputs::RefuseNth;

namespace {

using Names = dstd::Vector<dstd::String>;
using Made = dstd::Result<DataFrame>;

struct BudgetGuard : ConfigGuard {
    explicit BudgetGuard(std::size_t budget, std::size_t cap = 0)
        : ConfigGuard(CapGuard::with(cap, budget)) {}
};

// `rows` rows: an integer key k, a time t with ties and nulls, the range that
// it starts to hi, a text key s and a value v. `seed` moves the keys.
DataFrame table(std::int64_t rows, std::int64_t keys, std::int64_t seed) {
    dstd::Vector<I> k, t, hi;
    dstd::Vector<double> v;
    dstd::Vector<dstd::String> s;
    for (std::int64_t i = 0; i < rows; ++i) {
        const std::int64_t key = (i * 7919 + seed) % keys;
        k.push_back(i % 97 == 5 ? NI : I(key * 1'000'003));
        t.push_back(i % 89 == 7 ? NI : I((i * 31 + seed) % 1000));
        hi.push_back(i % 83 == 2 ? NI : I(t.back().value_or(0) + i % 9));
        v.push_back(static_cast<double>((i * 13) % 997) * 0.5);
        s.push_back(dstd::fmt<"a name of some length {}">(key));
    }
    const auto ints = [](dstd::Span<const I> of) {
        dstd::Vector<std::int64_t> out;
        for (const I& x : of) out.push_back(x.value_or(0));
        return i64s(std::move(out),
                    validity_of<std::int64_t>({of.begin(), of.end()}));
    };
    return frame({"k", "t", "hi", "s", "v"}, ints(k), ints(t), ints(hi),
                 Series::strings(s), f64s(v));
}

// The join `run` of two tables.
struct Kind {
    dstd::StringView name;
    Made (*run)(const DataFrame&, const DataFrame&);
};

const Names BY_K{"k"};
const Names BY_S{"s"};

template <JoinHow HOW>
Made keyed(const DataFrame& l, const DataFrame& r) {
    return l.join(r, BY_K, BY_K, HOW, "_right");
}
template <AsofDirection WAY>
Made timed(const DataFrame& l, const DataFrame& r) {
    return asof(l, r, "t", BY_K, WAY, 40.0);
}

constexpr Kind KINDS[] = {
    {"inner", keyed<JoinHow::Inner>},
    {"left", keyed<JoinHow::Left>},
    {"right", keyed<JoinHow::Right>},
    {"outer", keyed<JoinHow::Outer>},
    {"semi", keyed<JoinHow::Semi>},
    {"anti", keyed<JoinHow::Anti>},
    {"nest", keyed<JoinHow::Nest>},
    {"outer with nulls",
     [](const DataFrame& l, const DataFrame& r) {
         return l.join(r, BY_K, BY_K, JoinHow::Outer, "_right", true);
     }},
    {"outer by text",
     [](const DataFrame& l, const DataFrame& r) {
         return l.join(r, BY_S, BY_S, JoinHow::Outer, "_right");
     }},
    {"right by two keys",
     [](const DataFrame& l, const DataFrame& r) {
         const Names on{"s", "k"};
         return l.join(r, on, on, JoinHow::Right, "_r");
     }},
    {"outer by two names",
     [](const DataFrame& l, const DataFrame& r) {
         return l.join(r, Names{"t"}, Names{"hi"}, JoinHow::Outer, "_right");
     }},
    {"cross",
     [](const DataFrame& l, const DataFrame& r) {
         return l.join(r.slice(0, 7), Names{}, Names{}, JoinHow::Cross);
     }},
    {"as-of backward", timed<AsofDirection::Backward>},
    {"as-of forward", timed<AsofDirection::Forward>},
    {"as-of nearest", timed<AsofDirection::Nearest>},
    {"as-of that matches nothing",
     [](const DataFrame& l, const DataFrame& r) {
         return asof(l, r, "t", BY_K, AsofDirection::Nearest, -1.0);
     }},
    {"as-of with no key",
     [](const DataFrame& l, const DataFrame& r) {
         return asof(l, r, "t", {}, AsofDirection::Nearest, dstd::nullopt);
     }},
    {"interval",
     [](const DataFrame& l, const DataFrame& r) {
         return interval(l, r, "t", "t", "hi", BY_K, false);
     }},
    {"interval with every row",
     [](const DataFrame& l, const DataFrame& r) {
         return interval(l, r, "t", "t", "hi", BY_S, true);
     }},
    {"compare_agg", [](const DataFrame& l,
                       const DataFrame& r) { return compare_agg(l, r, 1); }},
    {"compare_agg of two keys",
     [](const DataFrame& l, const DataFrame& r) {
         return compare_agg(l, r, 2);
     }},
};

// What `run` gives when its first ask finds no room, which it goes on from as
// a stream.
template <class Run>
auto streamed(Run&& run) {
    const std::uint64_t before = exec::g_eager_streams;
    g_refused_ask = 1;
    const auto end = dstd::defer([] { g_refused_ask = 0; });
    auto out = run();
    CHECK(exec::g_eager_streams == before + 1);
    return out;
}

}  // namespace

TEST_CASE("a join that does not fit gives the same table") {
    const DataFrame left = table(900, 300, 0);
    const DataFrame right = table(1100, 300, 411);
    for (const Kind& kind : KINDS) {
        CAPTURE(kind.name);
        const DataFrame want = ok(kind.run(left, right));
        const std::uint64_t streams = exec::g_eager_streams;
        check_same_table(ok(streamed([&] { return kind.run(left, right); })),
                         want);
        const BudgetGuard guard(16 << 10);
        check_same_table(ok(kind.run(left, right)), want);
        CHECK(exec::g_eager_streams == streams + 1 + (kind.name != "cross"));
    }
}

TEST_CASE("a join that does not fit keeps each layout of a column") {
    constexpr std::int64_t ROWS = 64;
    const auto with = [](DataFrame f, Series x) {
        f.names.emplace_back("x");
        f.columns.push_back(std::move(x));
        return f;
    };
    for (const op_inputs::Kind& layout : op_inputs::KINDS) {
        const DataFrame left = with(table(ROWS, 20, 0), layout.make(ROWS));
        const DataFrame right = with(table(ROWS, 20, 3), layout.make(ROWS));
        for (const Kind& kind : KINDS) {
            CAPTURE(layout.name);
            CAPTURE(kind.name);
            const auto want = kind.run(left, right);
            const auto got = streamed([&] { return kind.run(left, right); });
            REQUIRE(got.has_value() == want.has_value());
            if (want)
                check_same_table(*got, *want);
            else
                CHECK(got.error().message() == want.error().message());
        }
        const auto by_x = [&] {
            return left.join(right, Names{"x"}, Names{"x"}, JoinHow::Outer);
        };
        const auto want = by_x();
        if (want) check_same_table(ok(streamed(by_x)), *want);
    }
}

TEST_CASE("a join that does not fit takes a side of no rows") {
    const DataFrame left = table(60, 20, 0);
    const DataFrame right = table(50, 20, 3);
    for (const Kind& kind : KINDS)
        for (const int empty : {1, 2, 3}) {
            CAPTURE(kind.name);
            CAPTURE(empty);
            const DataFrame l = empty & 1 ? left.slice(0, 0) : left.share();
            const DataFrame r = empty & 2 ? right.slice(0, 0) : right.share();
            const DataFrame want = ok(kind.run(l, r));
            check_same_table(ok(streamed([&] { return kind.run(l, r); })),
                             want);
        }
}

TEST_CASE("a join that does not fit keeps columns of one name") {
    const auto twice = [](DataFrame f) {
        for (const std::size_t c : {4, 1, 0}) {
            f.names.push_back(f.names[c]);
            f.columns.push_back(f.columns[(c + 1) % 5].share());
        }
        return f;
    };
    const DataFrame left = twice(table(200, 60, 0));
    const DataFrame right = twice(table(180, 60, 7));
    for (const Kind& kind : KINDS)
        for (const int both : {1, 2, 3}) {
            CAPTURE(kind.name);
            CAPTURE(both);
            const DataFrame l = both & 1 ? left.share() : table(200, 60, 0);
            const DataFrame r = both & 2 ? right.share() : table(180, 60, 7);
            const auto want = kind.run(l, r);
            // A name of the right side is taken twice then.
            if (!want) {
                CHECK(want.error().message().ends_with(
                    "output column name collision: v_right"));
                continue;
            }
            check_same_table(ok(streamed([&] { return kind.run(l, r); })),
                             *want);
        }
}

TEST_CASE("a lookup that does not fit gives the same table or conflict") {
    const DataFrame left = table(400, 90, 0);
    const DataFrame many = table(360, 90, 7);
    // The first row of each key, with a value the left side lacks.
    const DataFrame once =
        many.slice(0, 90)
            .rename(Names{"k", "from", "until", "name", "value"})
            .value();
    const auto look_up = [&](const DataFrame& from, const Names& on) {
        return left.join(from, on, on, JoinHow::Lookup);
    };
    const auto both = [&](const DataFrame& from, const Names& on) {
        const auto want = look_up(from, on);
        const auto got = streamed([&] { return look_up(from, on); });
        REQUIRE(got.has_value() == want.has_value());
        if (want)
            check_same_table(*got, *want);
        else
            CHECK(got.error().message() == want.error().message());
        return want.has_value();
    };
    CHECK(both(once, BY_K));
    // Rows of one key that differ.
    CHECK_FALSE(
        both(many.rename(Names{"k", "from", "until", "name", "value"}).value(),
             BY_K));
    // Values for cells that the left side holds.
    CHECK_FALSE(both(
        once.rename(Names{"k", "t", "until", "name", "value"}).value(), BY_K));
}

TEST_CASE("a join refuses its arguments in the same words when it is large") {
    const DataFrame left = table(900, 300, 0);
    const DataFrame right = table(900, 300, 11);
    const DataFrame other = ok(right.with_column("k", right.column("s")));
    const DataFrame named = ok(right.rename(Names{"k", "t", "hi", "s", "q"}));
    const DataFrame lists = ok(left.with_column("k", op_inputs::lists(900)));
    const DataFrame clash = ok(ok(left.with_column("v_right", left.column("v")))
                                   .with_column("z", left.column("v")));
    const auto joined = [](const DataFrame& l, const DataFrame& r, Names a,
                           Names b, JoinHow how, dstd::StringView suffix = "_r",
                           bool nulls = false) {
        return l.join(r, a, b, how, suffix, nulls);
    };
    const auto near = [](const DataFrame& l, const DataFrame& r,
                         dstd::StringView on, const Names& by) {
        return asof(l, r, on, by, AsofDirection::Nearest, 1.0);
    };
    const dstd::Function<Made()> calls[] = {
        [&] { return joined(left, right, {"none"}, {"k"}, JoinHow::Inner); },
        [&] { return joined(left, right, {"k"}, {"none"}, JoinHow::Inner); },
        [&] { return joined(left, right, {}, {}, JoinHow::Inner); },
        [&] { return joined(left, right, {"k", "s"}, {"k"}, JoinHow::Left); },
        [&] { return joined(left, other, {"k"}, {"k"}, JoinHow::Outer); },
        [&] { return joined(lists, right, {"k"}, {"k"}, JoinHow::Outer); },
        [&] { return joined(left, lists, {"k"}, {"k"}, JoinHow::Outer); },
        [&] { return joined(left, right, {"k"}, {"k"}, JoinHow::Nest, ""); },
        [&] {
            return joined(left, right, {"k"}, {"k"}, JoinHow::Nest, "r", true);
        },
        [&] {
            return joined(left, right, {"k"}, {"k"}, static_cast<JoinHow>(77));
        },
        [&] { return near(left, right, "none", BY_K); },
        [&] { return near(left, named, "v", BY_K); },
        [&] { return near(left, right, "t", Names{"none"}); },
        [&] { return near(left, right, "s", BY_K); },
        [&] { return near(left, other, "t", BY_K); },
        [&] { return near(lists, lists, "t", BY_K); },
        [&] { return near(lists, lists, "k", BY_S); },
        [&] { return near(clash, left, "t", BY_K); },
        [&] { return interval(left, right, "none", "t", "hi", BY_K, true); },
        [&] { return interval(left, right, "t", "none", "hi", BY_K, true); },
        [&] { return interval(left, right, "t", "t", "none", BY_K, true); },
        [&] { return interval(left, right, "t", "t", "v", BY_K, true); },
        [&] { return interval(left, right, "s", "s", "s", BY_K, true); },
        [&] { return interval(left, other, "t", "t", "hi", BY_K, true); },
        [&] { return interval(lists, lists, "t", "t", "hi", BY_K, true); },
        [&] { return interval(clash, left, "t", "t", "hi", BY_K, true); },
        [&] { return compare_agg(left, right, 0); },
        [&] { return compare_agg(left, right, 9); },
        [&] {
            return compare_agg(left, right.select(Names{"s", "k"}).value(), 1);
        },
        [&] { return compare_agg(left, other, 1); },
        [&] { return compare_agg(lists, lists, 1); },
    };
    // Found while the rows are joined, so the stream finds them on its own:
    // one key whose rows differ, and values for cells that the left side holds.
    const DataFrame twice =
        ok(right.slice(0, 301).rename(Names{"k", "from", "to", "name", "q"}));
    const DataFrame once = right.slice(0, 300);
    const dstd::Function<Made()> late_calls[] = {
        [&] { return joined(left, twice, {"k"}, {"k"}, JoinHow::Lookup); },
        [&] { return joined(left, once, {"k"}, {"k"}, JoinHow::Lookup); },
    };
    const auto check = [](const dstd::Function<Made()>& call,
                          std::size_t budget) {
        const Made want = call();
        const BudgetGuard guard(budget);
        const Made got = call();
        REQUIRE_FALSE(want);
        REQUIRE_FALSE(got);
        CHECK(got.error().code() == want.error().code());
        CHECK(got.error().message() == want.error().message());
    };
    for (std::size_t i = 0; i < std::size(calls); ++i) {
        CAPTURE(i);
        check(calls[i], 16 << 10);
    }
    for (std::size_t i = 0; i < std::size(late_calls); ++i) {
        CAPTURE(i);
        const std::uint64_t before = exec::g_eager_streams;
        check(late_calls[i], 8 << 10);
        CHECK(exec::g_eager_streams == before + 1);
    }
}

TEST_CASE("an interval join of few rows and a side of none stays in memory") {
    const DataFrame rows = table(7, 3, 0);
    const DataFrame none = rows.slice(0, 0);
    // With a far ask to refuse, the small ones are counted too.
    for (const int far : {0, 1000})
        for (const std::int64_t n : {1, 3, 7})
            for (const bool is_left : {true, false}) {
                CAPTURE(far);
                CAPTURE(n);
                CAPTURE(is_left);
                const DataFrame few = rows.slice(0, n);
                const DataFrame& left = is_left ? few : none;
                const DataFrame& right = is_left ? none : few;
                const BudgetGuard guard(16 << 10);
                const std::uint64_t before = exec::g_eager_streams;
                g_refused_ask = far;
                const auto end = dstd::defer([] { g_refused_ask = 0; });
                const dftu_utils_test::Most most(
                    [] { return memory::root_pool().reserved(); });
                const DataFrame out =
                    ok(interval(left, right, "t", "t", "hi", BY_K, false));
                CHECK(out.num_rows() == 0);
                // The root counts in whole MiB.
                CHECK(most.bytes() <= 1 << 20);
                CHECK(exec::g_eager_streams == before);
            }
}

TEST_CASE("a join that does not fit keeps the index of the left table") {
    const DataFrame left = table(200, 60, 0);
    const DataFrame right = table(180, 60, 7);
    using Levels = dstd::Vector<dstd::StringView>;
    for (const Levels& levels : {Levels{"v"}, Levels{"k", "s"}}) {
        const DataFrame l = ok(left.with_index(levels));
        const DataFrame r = ok(right.with_index(levels));
        for (const Kind& kind : KINDS) {
            CAPTURE(kind.name);
            CAPTURE(levels.size());
            const DataFrame want = ok(kind.run(l, r));
            check_same_table(ok(streamed([&] { return kind.run(l, r); })),
                             want);
        }
    }
}

namespace {

// The operation that the errors of a kind name.
dstd::StringView who(const Kind& kind) {
    for (const dstd::StringView name : {"interval", "compare_agg"})
        if (kind.name.starts_with(name)) return name;
    return kind.name.starts_with("as-of") ? "asof" : "join";
}

void check_refusal(const dstd::Error& error, const Kind& kind) {
    CAPTURE(dstd::StringView(error.message()));
    CHECK(error.is(dstd::Condition::OutOfMemory));
    CHECK(error.message().starts_with(dstd::fmt<"{}: ">(who(kind))));
}

// Runs each kind with its requests refused one at a time by `refuse(nth, run)`,
// which gives the result and whether one was refused. Of many it takes a few.
template <class Refuse>
void refuse_each(Refuse&& refuse) {
    const DataFrame left = table(260, 90, 0);
    const DataFrame right = table(300, 90, 41);
    const dftu_utils_test::SpillDir folder;
    int kinds_failed = 0;
    for (const Kind& kind : KINDS) {
        CAPTURE(kind.name);
        const DataFrame want = ok(kind.run(left, right));
        const BudgetGuard guard(8 << 10);
        bool was_refused = true;
        int failed = 0;
        for (int nth = 1; was_refused; nth += 1 + nth / 3) {
            CAPTURE(nth);
            const Made got =
                refuse(nth, [&] { return kind.run(left, right); }, was_refused);
            if (got) {
                check_same_table(*got, want);
            } else {
                ++failed;
                check_refusal(got.error(), kind);
                CHECK(common::spill_bytes().live == 0);
            }
        }
        kinds_failed += failed > 0;
        CHECK(common::spill_bytes().live == 0);
    }
    CHECK(kinds_failed > std::ssize(KINDS) / 2);
    CHECK(dftu_utils_test::list_dir(folder.dir.path()).empty());
}

}  // namespace

TEST_CASE("a join that is refused an ask gives its rows or a named error") {
    refuse_each([](int nth, const auto& run, bool& was_refused) {
        g_refused_ask = nth;
        auto out = run();
        was_refused = g_refused_ask.exchange(0) == 0;
        return out;
    });
}

TEST_CASE("a join that the heap refuses gives its rows or a named error") {
    refuse_each([](int nth, const auto& run, bool& was_refused) {
        const RefuseNth hook(nth);
        auto out = run();
        was_refused = hook.was_refused();
        return out;
    });
}

TEST_CASE("a join with no disk takes the memory that it needs") {
    const DataFrame left = table(900, 300, 0);
    const DataFrame right = table(1100, 300, 411);
    const DataFrame many = table(40'000, 40'000, 0);
    common::detail::g_no_spill_disk = true;
    const auto end =
        dstd::defer([] { common::detail::g_no_spill_disk = false; });
    const std::uint64_t streams = exec::g_eager_streams;
    int failed = 0;
    for (const Kind& kind : KINDS) {
        CAPTURE(kind.name);
        const DataFrame want = ok(kind.run(left, right));
        {
            const BudgetGuard guard(16 << 10);
            check_same_table(ok(kind.run(left, right)), want);
        }
        // The hard limit has room for less than most of the results, and keeps
        // its reserve for the small blocks that cannot be refused.
        const cap_wait::CapRoom cap(3 * cap_wait::MIB);
        memory::detail::set_fallible_reserve_max(64 * cap_wait::MIB);
        const DataFrame rows =
            many.slice(0, kind.name == "outer by two names" ? 10'000 : 40'000);
        if (const Made got = kind.run(rows, rows); !got) {
            ++failed;
            check_refusal(got.error(), kind);
        }
    }
    CHECK(failed > std::ssize(KINDS) / 2);
    CHECK(exec::g_eager_streams == streams);
}

TEST_CASE("a request of another query gets the rows of a join on disk") {
    constexpr std::size_t MIB = std::size_t{1} << 20;
    const DataFrame left = table(20'000, 20'000, 0);
    const DataFrame right = table(120'000, 120'000, 411);
    for (const Kind& kind : KINDS) {
        if (kind.name != "left" && kind.name != "as-of nearest" &&
            kind.name != "interval with every row" &&
            kind.name != "compare_agg")
            continue;
        CAPTURE(kind.name);
        const DataFrame want = ok(kind.run(left, right));
        const BudgetGuard guard(128 * MIB);
        for (const bool is_asked : {false, true}) {
            CAPTURE(is_asked);
            const std::uint64_t written = common::spill_bytes().written;
            std::atomic<bool> is_over{!is_asked};
            dstd::Thread other([&] {
                memory::detail::Manager& m = memory::detail::Manager::get();
                const memory::PoolHandle pool = m.root().child("other");
                // More than the budget has left.
                while (!is_over)
                    (void)memory::detail::PoolAccess::reserve(
                        *pool, m.budget() - m.root().reserved() + MIB);
            });
            const auto has_written = [&] {
                return common::spill_bytes().written > written;
            };
            // On a busy machine the other thread can come too late.
            constexpr int TRIES = 50;
            dstd::Vector<Made> got;
            do {
                got.push_back(streamed([&] { return kind.run(left, right); }));
            } while (is_asked && !has_written() && std::ssize(got) < TRIES);
            is_over = true;
            other.join();
            for (Made& rows : got) check_same_table(ok(std::move(rows)), want);
            CHECK(has_written() == is_asked);
        }
    }
}

namespace {

// Runs the kinds from `first` to before `last` on tables of eight budgets.
void check_peaks(dstd::StringView first, dstd::StringView last) {
    constexpr std::size_t BUDGET = std::size_t{1} << 20;
    constexpr std::int64_t ROWS = 120'000;
    // What a stream, its sort and the pieces in memory take.
    constexpr std::size_t MOST = 6 * BUDGET;
    const DataFrame left = table(ROWS, ROWS, 0);
    const DataFrame right = table(ROWS, ROWS, 411);
    CHECK(spill::columns_bytes(left.columns) +
              spill::columns_bytes(right.columns) >
          8 * BUDGET);
    const dftu_utils_test::SpillDir folder;
    const BudgetGuard guard(BUDGET);
    bool is_in = false;
    for (const Kind& kind : KINDS) {
        is_in = (is_in || kind.name == first) && kind.name != last;
        if (!is_in) continue;
        CAPTURE(kind.name);
        // Many equal times or nulls give rows enough from fewer.
        const std::int64_t rows = kind.name == "outer with nulls"     ? ROWS / 4
                                  : kind.name == "outer by two names" ? ROWS / 6
                                                                      : ROWS;
        DataFrame out;
        const std::size_t before = dftu_utils_test::live();
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            out = ok(kind.run(left.slice(0, rows), right.slice(0, rows)));
        });
        const std::size_t kept = dftu_utils_test::live() - before;
        CAPTURE(kept);
        // The lists of a nest stay in memory, so they are the result.
        CHECK(peak <= MOST + (kind.name == "nest" ? kept : 0));
    }
    CHECK(common::spill_bytes().live == 0);
    CHECK(dftu_utils_test::list_dir(folder.dir.path()).empty());
}

}  // namespace

TEST_CASE("a join by one key of eight budgets stays near the budget") {
    check_peaks("inner", "outer");
}

TEST_CASE("an outer, cut or cross join stays near the budget") {
    check_peaks("outer", "as-of backward");
}

TEST_CASE("a join by order of eight budgets stays near the budget") {
    check_peaks("as-of backward", "");
}

TEST_CASE("a piece of a nest counts only the text of its own lists") {
    // Text of two pieces is a view.
    const DataFrame half = table(1000, 1000, 0);
    const DataFrame* const halves[] = {&half, &half};
    const DataFrame rows = ok(concat(halves));
    REQUIRE(rows.column("s").encoding() == Encoding::View);
    HashJoin join = ok(HashJoin::make(rows.share(), {"k"}, {"k"}, JoinHow::Nest,
                                      "rows", false));
    ProbePlace at;
    const DataFrame piece = ok(join.probe_some(half, at, 1));
    CHECK(piece.num_rows() == 1);
    CHECK(spill::columns_bytes(piece.columns) < 1024);
}

TEST_CASE("a join makes no more than its index tells") {
    const DataFrame left = table(120, 40, 0);
    const DataFrame long_text = ok(table(6, 6, 0).with_column(
        "s", Series::strings(Names{"a", dstd::String(900, 'b'), "c", "d", "",
                                   dstd::String(700, 'e')})));
    const DataFrame some = table(40, 40, 3);
    const DataFrame reals =
        ok(some.with_column("k", some.column("k").cast(TypeId::Float64)));
    const auto most_of = [&](const DataFrame& right, JoinHow how) {
        const Names on = how == JoinHow::Cross ? Names{} : BY_K;
        HashJoin join =
            ok(HashJoin::make(right.share(), on, on, how, "_right", false));
        const std::uint64_t most = join.most_bytes(left);
        const DataFrame out = ok(left.join(right, on, on, how, "_right"));
        const std::uint64_t made = spill::columns_bytes(out.columns);
        CHECK(std::min(made, Holder::MOST_FLOOR) <= most);
        return most;
    };
    for (const JoinHow how :
         {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer,
          JoinHow::Semi, JoinHow::Anti, JoinHow::Nest, JoinHow::Cross}) {
        CAPTURE(static_cast<int>(how));
        most_of(long_text, how);
        most_of(reals, how);
        const std::uint64_t repeated = most_of(table(80, 40, 3), how);
        const std::uint64_t once = most_of(some, how);
        if (how != JoinHow::Cross && how != JoinHow::Nest)
            CHECK(once < repeated / 8);
    }
}

TEST_CASE("small parts that come in order are joined") {
    constexpr std::int64_t PARTS = 400;
    enum class With { OneType, TwoTypes, Views, Places, NoBudget };
    const auto part = [](std::int64_t i, With with) {
        const Cells text{dstd::fmt<"{}">(i), dstd::fmt<"{}">(i)};
        if (with == With::Views)
            return frame({"x"}, make_joined_views<TypeId::String>(text));
        return frame({"x"}, with == With::TwoTypes && i >= 7
                                ? make_varwidth(TypeId::String, text)
                                : i64s({i, i}));
    };
    const auto rows_of = [](dstd::Span<const DataFrame> parts) {
        dstd::Vector<dstd::String> out;
        for (const DataFrame& f : parts)
            for (std::int64_t i = 0; i < f.num_rows(); ++i)
                out.push_back(cell_to_string(f.columns[0], i));
        return out;
    };
    for (const std::uint64_t budget :
         {std::uint64_t{1} << 12, std::uint64_t{1} << 30})
        for (const With with : {With::OneType, With::TwoTypes, With::Views,
                                With::Places, With::NoBudget}) {
            CAPTURE(budget);
            CAPTURE(static_cast<int>(with));
            exec::PartHolder held(
                with == With::NoBudget ? memory::NO_SPILL_BUDGET : budget);
            dstd::Vector<dstd::String> want;
            for (std::int64_t i = 0; i < PARTS; ++i) {
                want.insert(want.end(), 2, dstd::fmt<"{}">(i));
                REQUIRE(
                    held.add(part(i, with), {}, with == With::Places ? i : -1)
                        .has_value());
            }
            const auto parts = held.take();
            CHECK(rows_of(parts) == want);
            if (with != With::Places && with != With::NoBudget &&
                budget < (1 << 20)) {
                CHECK(std::ssize(parts) <= PARTS / 2 + 1);
                CHECK(parts[0].columns[0].encoding() == Encoding::Flat);
                continue;
            }
            // The headers do not matter, so each part stays as it came.
            CHECK(std::ssize(parts) == PARTS);
            CHECK((parts[9].columns[0].encoding() == Encoding::View) ==
                  (with == With::Views));
        }
}

TEST_CASE("an interval join of many pairs stays near the budget") {
    constexpr std::size_t BUDGET = std::size_t{1} << 20;
    constexpr std::int64_t ROWS = 10'000;
    constexpr std::int64_t WIDTH = 50;
    dstd::Vector<std::int64_t> at, until;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        at.push_back(i * 7919 % ROWS);
        until.push_back(at.back() + WIDTH - 1);
    }
    const DataFrame points = frame({"t"}, i64s(at));
    const DataFrame ranges = frame({"lo", "hi"}, i64s(at), i64s(until));
    const BudgetGuard guard(BUDGET);
    DataFrame out;
    const std::size_t peak = dftu_utils_test::peak_of([&] {
        out = ok(interval(points, ranges, "t", "lo", "hi", {}, false));
    });
    // The first points are in fewer ranges.
    CHECK(out.num_rows() == ROWS * WIDTH - WIDTH * (WIDTH - 1) / 2);
    CHECK(peak <= 5 * BUDGET);
}
