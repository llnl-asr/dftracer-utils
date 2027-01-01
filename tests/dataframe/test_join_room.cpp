// SPDX-License-Identifier: MIT
// The memory of a join: what it prices before its first probe, what it asks for
// and what it does when it is refused.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/refuse_steps.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <runtime/cap_wait.h>
#include <task_result.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using dftu_utils_test::ok;
using op_inputs::append_rows;
using op_inputs::RefuseNth;
using op_inputs::sorted_rows;
using test_types::frame;
using test_types::i64s;

namespace {

constexpr JoinHow HOWS[] = {JoinHow::Inner,  JoinHow::Left, JoinHow::Right,
                            JoinHow::Outer,  JoinHow::Semi, JoinHow::Anti,
                            JoinHow::Lookup, JoinHow::Nest};

// Keys too far apart for an index by place.
dstd::Vector<std::int64_t> far_apart(std::int64_t rows, std::int64_t from = 0) {
    dstd::Vector<std::int64_t> out;
    for (std::int64_t i = from; i < from + rows; ++i)
        out.push_back(i * 1'000'003);
    return out;
}

// The keys of the right side, and two left sides: one of the same type, and
// one that the right keys are indexed once more for. Every third left key has
// no match.
struct Spelling {
    dstd::StringView name;
    Series right;
    Series same;
    Series other;
};

dstd::Vector<Spelling> spellings(std::int64_t rights, std::int64_t lefts) {
    const auto right = far_apart(rights);
    dstd::Vector<std::int64_t> left;
    for (std::int64_t i = 0; i < lefts; ++i)
        left.push_back(i % 3 == 0 ? -1 - i : right[i * 7 % rights]);
    const auto cells = [](dstd::Span<const std::int64_t> keys,
                          dstd::StringView quote) {
        dstd::Vector<dstd::String> out;
        for (const std::int64_t k : keys)
            out.push_back(dstd::fmt<"{}key {}{}">(quote, k, quote));
        return Series::strings(out);
    };
    dstd::Vector<Spelling> out;
    out.push_back({"a real on an integer", i64s(right), i64s(left),
                   i64s(left).cast(TypeId::Float64)});
    out.push_back({"text on JSON", cells(right, "\"").as_json(),
                   cells(left, "\"").as_json(), cells(left, "")});
    return out;
}

bool is_keys_only(JoinHow how) {
    return how == JoinHow::Semi || how == JoinHow::Anti;
}

// A lookup and a nest meet two types of numbers in an index by value.
bool has_second_index(const Spelling& keys, JoinHow how) {
    return keys.other.type() == TypeId::String ||
           (how != JoinHow::Lookup && how != JoinHow::Nest);
}

DataFrame numbered(const Series& key, dstd::StringView name) {
    dstd::Vector<std::int64_t> rows;
    for (std::int64_t i = 0; i < key.length(); ++i) rows.push_back(i);
    return frame({"k", dstd::String(name)}, key.share(), i64s(rows));
}

// What the join of `right` by `k` holds for left keys of the type of `left`
// when `right` comes in parts of `part_rows`.
std::size_t price(const DataFrame& right, const Series& left, JoinHow how,
                  std::int64_t part_rows) {
    const dstd::String on[] = {dstd::String("k")};
    const Field key{"k", left.data_type(), true};
    dstd::Vector<DataFrame> parts;
    for (std::int64_t at = 0; at < right.num_rows(); at += part_rows)
        parts.push_back(right.slice(at, part_rows));
    JoinIndex index;
    return join_build_peak(parts, spill::columns_bytes(right.columns),
                           {&key, 1}, on, on, how, false, index);
}

HashJoin make_join(const DataFrame& right, JoinHow how,
                   const memory::Reservation* promise = nullptr) {
    return ok(HashJoin::make(right.share(), {"k"}, {"k"}, how, "_right", false,
                             {}, promise));
}

// A source that the plan reads, not a frame that is in memory already.
LazyFrame scan_of(const DataFrame& rows) {
    return LazyFrame::scan(dstd::make_shared<InMemorySource>(rows.share()));
}

// Compared here, as a failed CHECK of two lists prints them whole.
bool has_rows(dstd::Span<const DataFrame> parts,
              dstd::Span<const dstd::String> want) {
    return std::ranges::equal(sorted_rows(parts), want);
}

dstd::String text_of(const DataFrame& rows) {
    dstd::String out;
    append_rows(out, rows);
    return out;
}

// Calls `each` with the right rows that no probe of `join` matched, a MiB at a
// time.
template <class Each>
void each_unmatched(HashJoin& join, const DataFrame& left, Each each) {
    FlushPlace at;
    for (;;) {
        DataFrame part = ok(join.flush_some(left.names, left.columns, at,
                                            std::uint64_t{1} << 20));
        if (part.num_rows() == 0) return;
        each(std::move(part));
    }
}

dstd::Vector<dstd::String> unmatched(HashJoin& join, const DataFrame& left) {
    dstd::Vector<DataFrame> parts;
    each_unmatched(join, left,
                   [&](DataFrame part) { parts.push_back(std::move(part)); });
    return sorted_rows(parts);
}

// What the whole process has reserved for later. Data that is held is not in
// it.
std::size_t promised() { return memory::detail::admitted_reservations(); }
// That and the data, in whole MiB.
std::size_t reserved() { return memory::root_pool().reserved(); }

// The most that `read` gives at a request for heap memory.
class Most {
   public:
    explicit Most(std::size_t (*read)()) : before_(read()) {
        g_read = read;
        g_most.store(before_);
        memory::detail::set_request_probe([](std::size_t, bool) noexcept {
            const std::size_t now = g_read();
            std::size_t most = g_most.load();
            while (now > most && !g_most.compare_exchange_weak(most, now)) {
            }
            return true;
        });
    }
    ~Most() { memory::detail::set_request_probe(nullptr); }
    Most(const Most&) = delete;
    Most& operator=(const Most&) = delete;

    // Beside those of before.
    std::size_t bytes() const { return g_most.load() - before_; }

   private:
    static inline std::atomic<std::size_t> g_most{0};
    static inline std::size_t (*g_read)() = nullptr;
    std::size_t before_;
};

dstd::UniquePtr<GraceJoin> on_disk(const DataFrame& left,
                                   const DataFrame& right, JoinHow how,
                                   std::uint64_t budget) {
    auto join = ok(GraceJoin::make(dstd::to_strings(left.names),
                                   dstd::to_strings(right.names), {"k"}, {"k"},
                                   how, "_right", budget));
    ok(join->add_right(right.share()));
    ok(join->add_left(left.share()));
    dstd::Vector<Series> templates;
    for (const Series& c : left.columns) templates.push_back(c.share());
    join->start(std::move(templates));
    return join;
}

dstd::Result<dstd::Vector<DataFrame>> all_of(GraceJoin& join) {
    dstd::Vector<DataFrame> parts;
    for (;;) {
        DFTRACER_UTILS_TRY(auto part,
                           default_runtime().submit(join.next(1 << 16)).get());
        if (!part) return parts;
        parts.push_back(std::move(*part));
    }
}

}  // namespace

TEST_CASE("a join with a budget prices the second index of its keys") {
    constexpr std::int64_t ROWS = 1 << 15;
    // A part on disk keeps its first pieces in memory.
    constexpr std::int64_t PART_ROWS = 512;
    for (const Spelling& keys : spellings(ROWS, 512)) {
        for (const JoinHow how : HOWS) {
            CAPTURE(keys.name);
            CAPTURE(static_cast<int>(how));
            const DataFrame right = is_keys_only(how)
                                        ? frame({"k"}, keys.right.share())
                                        : numbered(keys.right, "r");
            const std::size_t one = price(right, keys.same, how, PART_ROWS);
            const std::size_t two = price(right, keys.other, how, PART_ROWS);
            if (!has_second_index(keys, how)) continue;
            // A next row and a place in the table for each row.
            CHECK(two >= one + 2 * sizeof(std::int64_t) * ROWS);

            const auto joined = [&](const Series& key, std::uint64_t budget) {
                const DataFrame left = numbered(key, "l");
                const std::uint64_t written = common::spill_bytes().written;
                const auto parts = test_types::morsels(
                    scan_of(left).memory_budget(budget).join(scan_of(right),
                                                             {"k"}, how),
                    PART_ROWS);
                return dstd::Pair<dstd::Vector<dstd::String>, std::uint64_t>{
                    sorted_rows(parts),
                    common::spill_bytes().written - written};
            };
            // Less than a second index takes, and the quarter of the budget
            // that a join leaves to its output.
            const std::uint64_t budget =
                (one + 3 * sizeof(std::int64_t) * ROWS) * 4 / 3;
            CHECK(joined(keys.same, budget).second == 0);
            const auto [rows, written] = joined(keys.other, budget);
            CHECK(written > 0);
            const bool is_same =
                rows == joined(keys.other, memory::NO_SPILL_BUDGET).first;
            CHECK(is_same);
        }
    }
}

TEST_CASE("a part on disk that has no room for a second index is split") {
    constexpr std::int64_t ROWS = 1 << 15;
    for (const Spelling& keys : spellings(ROWS, 1 << 12)) {
        for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer}) {
            CAPTURE(keys.name);
            CAPTURE(static_cast<int>(how));
            const DataFrame right = numbered(keys.right, "r");
            const std::uint64_t one = price(right, keys.same, how, ROWS);
            const std::uint64_t two = price(right, keys.other, how, ROWS);
            const auto read_by = [&](const Series& key) {
                const DataFrame left = numbered(key, "l");
                const std::uint64_t before = g_grace_rows_read.load();
                // The pieces can spell the key in two ways.
                const DataFrame rows = ok(exec::join_parts_now(ok(
                    all_of(*on_disk(left, right, how, (one + two) / 2 / 32)))));
                const dstd::String on[] = {dstd::String("k")};
                CHECK(has_rows({&rows, 1},
                               sorted_rows({{ok(left.join(right, on, how))}})));
                return g_grace_rows_read.load() - before;
            };
            const std::uint64_t whole = read_by(keys.same);
            CHECK(read_by(keys.other) >= whole + ROWS / 2);
        }
    }
}

TEST_CASE("a join with room for one index at a time joins every left type") {
    constexpr std::int64_t ROWS = 1 << 17;
    for (const Spelling& keys : spellings(ROWS, 300)) {
        for (const JoinHow how : HOWS) {
            if (!has_second_index(keys, how)) continue;
            CAPTURE(keys.name);
            CAPTURE(static_cast<int>(how));
            const DataFrame right = numbered(keys.right, "r");
            const DataFrame same = numbered(keys.same.slice(0, 150), "l");
            const DataFrame other = numbered(keys.other.slice(150, 150), "l");
            HashJoin roomy = make_join(right, how);
            const dstd::String want_same = text_of(ok(roomy.probe(same)));
            const dstd::String want_other = text_of(ok(roomy.probe(other)));
            const auto want_rest = unmatched(roomy, same);

            const std::size_t second =
                price(right, other.columns[0], how, ROWS) -
                price(right, same.columns[0], how, ROWS);
            HashJoin join = make_join(right, how);
            {
                const cap_wait::CapRoom cap(second * 3 / 4);
                REQUIRE_FALSE(
                    memory::detail::current_pool().try_reserve(second));
                CHECK(text_of(ok(join.probe(other))) == want_other);
                CHECK(text_of(ok(join.probe(same))) == want_same);
                CHECK(text_of(ok(join.probe(other))) == want_other);
                // Each part goes at once, as the rows take more than the room.
                std::size_t rows = 0;
                each_unmatched(join, same, [&](const DataFrame& part) {
                    rows += static_cast<std::size_t>(part.num_rows());
                });
                CHECK(rows == want_rest.size());
            }
            const bool is_same = unmatched(join, same) == want_rest;
            CHECK(is_same);
        }
    }
}

TEST_CASE("a join that is refused a second index loses no row") {
    constexpr std::int64_t ROWS = 400;
    for (const Spelling& keys : spellings(ROWS, 300)) {
        for (const JoinHow how : HOWS) {
            if (!has_second_index(keys, how)) continue;
            CAPTURE(keys.name);
            CAPTURE(static_cast<int>(how));
            const DataFrame right = numbered(keys.right, "r");
            const DataFrame same = numbered(keys.same, "l");
            const DataFrame other = numbered(keys.other, "l");
            HashJoin roomy = make_join(right, how);
            const dstd::String want_other = text_of(ok(roomy.probe(other)));
            const auto want_rest = unmatched(roomy, same);
            const dstd::String want_same =
                text_of(ok(make_join(right, how).probe(same)));
            for (const auto which :
                 {RefuseNth::Which::One, RefuseNth::Which::AndNext}) {
                int recovered = 0;
                int refused = 0;
                for (int nth = 0;; ++nth) {
                    CAPTURE(nth);
                    HashJoin join = make_join(right, how);
                    bool was_refused = false;
                    const auto got = [&] {
                        const RefuseNth hook(nth, which);
                        auto out = join.probe(other);
                        was_refused = hook.was_refused();
                        return out;
                    }();
                    if (got) {
                        recovered += was_refused;
                        CHECK(text_of(*got) == want_other);
                        const bool is_same = unmatched(join, same) == want_rest;
                        CHECK(is_same);
                    } else {
                        ++refused;
                        CHECK(got.error().is(dstd::Condition::OutOfMemory));
                        const auto next = join.probe(same);
                        // Its flags for the right rows can be too many.
                        const bool keeps_error =
                            how == JoinHow::Right || how == JoinHow::Outer;
                        CHECK(next.has_value() == !keeps_error);
                        if (next) {
                            CHECK(text_of(*next) == want_same);
                            CHECK(text_of(ok(join.probe(other))) == want_other);
                        }
                    }
                    if (!was_refused) break;
                }
                CHECK(refused > 0);
                if (which == RefuseNth::Which::One) CHECK(recovered > 0);
            }
        }
    }
}

TEST_CASE("a join whose index is refused goes on in parts") {
    constexpr std::int64_t ROWS = 2000;
    const auto keys = spellings(ROWS, 300);
    const DataFrame left = numbered(keys[0].same, "l");
    const DataFrame right = numbered(keys[0].right, "r");
    for (const JoinHow how : HOWS) {
        CAPTURE(static_cast<int>(how));
        const LazyFrame plan = scan_of(left)
                                   .memory_budget(std::uint64_t{1} << 30)
                                   .join(scan_of(right), {"k"}, how);
        const auto run = [&] {
            auto out = default_runtime().submit(plan.collect(1 << 16)).get();
            default_runtime().wait_all();
            return out;
        };
        const auto want = sorted_rows({{ok(run())}});
        int split = 0;
        for (int nth = 0;; ++nth) {
            CAPTURE(nth);
            const std::uint64_t read = g_grace_rows_read.load();
            bool was_refused = false;
            const auto got = [&] {
                const RefuseNth hook(nth);
                auto out = run();
                was_refused = hook.was_refused();
                return out;
            }();
            if (got) {
                CHECK(has_rows({&*got, 1}, want));
                split += g_grace_rows_read.load() > read;
            } else {
                CHECK(got.error().is(dstd::Condition::OutOfMemory));
            }
            if (!was_refused) break;
        }
        CHECK(split > 0);
    }
}

TEST_CASE("a part on disk whose index is refused is split") {
    constexpr std::int64_t ROWS = 1 << 13;
    const auto keys = spellings(ROWS, 300);
    const DataFrame left = numbered(keys[0].same, "l");
    const DataFrame right = numbered(keys[0].right, "r");
    for (const JoinHow how : {JoinHow::Inner, JoinHow::Outer, JoinHow::Nest}) {
        CAPTURE(static_cast<int>(how));
        // Each part fits whole.
        const std::uint64_t budget = price(right, keys[0].same, how, ROWS) / 8;
        const std::uint64_t start = g_grace_rows_read.load();
        const auto want =
            sorted_rows(ok(all_of(*on_disk(left, right, how, budget))));
        const std::uint64_t whole = g_grace_rows_read.load() - start;
        int split = 0;
        for (int nth = 0;; nth += 7) {
            CAPTURE(nth);
            const auto join = on_disk(left, right, how, budget);
            const std::uint64_t before = g_grace_rows_read.load();
            bool was_refused = false;
            const auto got = [&] {
                const RefuseNth hook(nth);
                auto out = all_of(*join);
                was_refused = hook.was_refused();
                return out;
            }();
            if (got) {
                CHECK(has_rows(*got, want));
                split += g_grace_rows_read.load() - before > whole;
            } else {
                CHECK(got.error().is(dstd::Condition::OutOfMemory));
            }
            if (!was_refused) break;
        }
        CHECK(split > 0);
    }
}

TEST_CASE("a join asks beside its promise with no hard cap") {
    constexpr std::int64_t ROWS = 1 << 17;
    constexpr std::size_t INDEX = 2 * sizeof(std::int64_t) * ROWS;
    const auto keys = spellings(ROWS, ROWS);
    const DataFrame right = numbered(keys[0].right, "r");
    const DataFrame left = numbered(keys[0].same, "l");
    using Asked = dstd::Pair<std::size_t, std::size_t>;
    const auto asked = [&](const memory::Reservation* promise) {
        std::size_t built = 0;
        std::size_t probed = 0;
        const DataFrame rows = right.share();
        {
            const Most most(promised);
            HashJoin join = make_join(rows, JoinHow::Inner, promise);
            built = most.bytes();
            const Most of_probe(promised);
            ProbePlace at;
            ok(join.probe_some(left, at, std::uint64_t{1} << 20));
            probed = of_probe.bytes();
        }
        return Asked{built, probed};
    };
    const memory::Reservation none;
    const memory::Reservation all =
        memory::detail::current_pool().try_reserve(8 * INDEX);
    REQUIRE(all);
    CHECK(asked(&none).first >= INDEX);
    CHECK(asked(&none).second >= std::size_t{1} << 19);
    CHECK(asked(&all) == Asked{0, 0});
    CHECK(asked(nullptr) == Asked{0, 0});
}

TEST_CASE("a join from disk asks for each index with no hard cap") {
    constexpr std::int64_t ROWS = 1 << 17;
    constexpr std::uint64_t BUDGET = std::uint64_t{1} << 18;
    const auto keys = spellings(ROWS, 300);
    const DataFrame right = numbered(keys[0].right, "r");
    const auto join =
        on_disk(numbered(keys[0].same, "l"), right, JoinHow::Inner, BUDGET);
    const Most most(promised);
    CHECK_FALSE(ok(all_of(*join)).empty());
    // More than an output piece, which is a quarter of the budget, and no more
    // than the budget that each part fits.
    CHECK(most.bytes() > BUDGET / 4);
    CHECK(most.bytes() <= BUDGET);
}

TEST_CASE("rows that wait on disk for their type count their places") {
    // Their places take a MiB, as a pool counts in whole ones.
    constexpr std::int64_t PARTS = 1 << 17;
    const auto most_reserved = [](std::int64_t count) {
        // The last block has another type, so the group-by waits for it.
        dstd::Vector<DataFrame> parts;
        for (std::int64_t i = 0; i < count; ++i) {
            const Series v = i64s({i});
            parts.push_back(
                frame({"k", "v"}, i64s({7}),
                      i + 1 < count ? v.share() : v.cast(TypeId::Float64)));
        }
        const LazyFrame plan =
            LazyFrame::scan(
                dstd::make_shared<test_types::UntypedSource>(parts, 2))
                .memory_budget(1 << 16)
                .group_by(dstd::Vector<dstd::String>{"k"},
                          {GroupAgg{Agg::Last, "v", "v"}});
        const std::uint64_t written = common::spill_bytes().written;
        const Most most(reserved);
        const auto rows = test_types::morsels(plan);
        REQUIRE(rows.size() == 1);
        CHECK(rows[0].num_rows() == 1);
        if (count == PARTS) CHECK(common::spill_bytes().written > written);
        return most.bytes();
    };
    const std::size_t few = most_reserved(2);
    CHECK(most_reserved(PARTS) >= few + PARTS * sizeof(std::int64_t));
}
