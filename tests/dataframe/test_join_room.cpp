// SPDX-License-Identifier: MIT
// The memory of a join: what it prices before its first probe, what it asks for
// and what it does when it is refused.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <capture_log.h>
#include <dataframe/builders_types.h>
#include <dataframe/disk_room.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/hooked_source.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/refuse_steps.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash/partition.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <runtime/cap_wait.h>
#include <scoped_env.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <limits>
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
    JoinBuildPrice all({&key, 1}, on, on, how, false);
    for (std::int64_t at = 0; at < right.num_rows(); at += part_rows)
        all.add(right.slice(at, part_rows));
    return all.peak(spill::columns_bytes(right.columns));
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

// What the queries hold.
std::size_t query_bytes() {
    std::size_t out = 0;
    for (const memory::detail::PoolStats& p : memory::detail::pool_stats())
        if (p.path == "root/query/plan") out += p.reserved;
    return out;
}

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

namespace {

bool is_empty(const dftu_utils_test::SpillDir& folder) {
    return dftu_utils_test::list_dir(folder.dir.path()).empty();
}

// What the counters of the partitions have gained.
struct Counts {
    std::uint64_t splits = g_grace_split_count.load();
    std::uint64_t indexes = g_grace_index_count.load();
    std::uint64_t blocks = grace_join_blocks();
    Counts since() const {
        Counts now;
        now.splits -= splits;
        now.indexes -= indexes;
        now.blocks -= blocks;
        return now;
    }
};

dstd::Vector<dstd::String> joined_rows(const DataFrame& left,
                                       const DataFrame& right, JoinHow how) {
    const dstd::String on[] = {dstd::String("k")};
    return sorted_rows({{ok(left.join(right, on, how))}});
}

// One key in many texts, and a wide value beside each.
struct Spelled {
    DataFrame left;
    DataFrame right;
};

Spelled spelled_ones(bool is_json, std::size_t count, std::size_t width) {
    dstd::Vector<dstd::String> rights;
    for (std::size_t i = 0; i < count; ++i)
        rights.push_back("1." + dstd::String(i + 1, '0'));
    dstd::Vector<dstd::String> lefts{"1.0", "1.000", "2"};
    const dstd::Vector<dstd::String> wide(count, dstd::String(width, 'w'));
    Spelled out{
        frame({"k", "l"}, Series::strings(lefts), i64s({0, 1, 2})),
        frame({"k", "r"}, Series::strings(rights), Series::strings(wide))};
    if (is_json) {
        out.left.columns[0] = out.left.columns[0].as_json();
        out.right.columns[0] = out.right.columns[0].as_json();
    }
    return out;
}

}  // namespace

TEST_CASE("first rows that do not fit end a join from disk with an error") {
    constexpr std::uint64_t BUDGET = std::uint64_t{1} << 20;
    constexpr std::size_t ROWS = 300;
    constexpr std::size_t WIDTH = std::size_t{1} << 14;
    for (const bool is_json : {true, false}) {
        const Spelled in = spelled_ones(is_json, ROWS, WIDTH);
        for (const JoinHow how :
             {JoinHow::Lookup, JoinHow::Semi, JoinHow::Anti}) {
            CAPTURE(is_json);
            CAPTURE(static_cast<int>(how));
            // They are over the budget, and go on with one warning.
            const Counts before;
            dstd::Vector<DataFrame> rows;
            const dstd::String log = dftu_utils_test::capture_log({}, [&] {
                const memory::PoolHandle query = memory::root_pool().child(
                    "query", memory::PoolKind::Results);
                const memory::detail::Scope scope(*query);
                rows = ok(all_of(*on_disk(in.left, in.right, how, BUDGET)));
            });
            CAPTURE(log);
            CHECK(has_rows(rows, joined_rows(in.left, in.right, how)));
            const dstd::StringView warning = "past the memory budget";
            CHECK(log.find(warning) != dstd::String::npos);
            CHECK(log.find(warning) == log.rfind(warning));
            CHECK(before.since().splits == 0);
            const std::uint64_t reads = before.since().blocks;
            CHECK(reads > 16);

            const auto join = on_disk(in.left, in.right, how, BUDGET);
            const auto got = [&] {
                const cap_wait::CapRoom cap(ROWS * WIDTH / 2);
                // For the small blocks that cannot be refused.
                memory::detail::set_fallible_reserve_max(cap_wait::MIB);
                return all_of(*join);
            }();
            REQUIRE_FALSE(got);
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
            const dstd::StringView text = got.error().c_str();
            CAPTURE(text);
            CHECK(text.starts_with("join: no memory for "));
            CHECK(before.since().blocks > reads);
            const auto again = all_of(*join);
            REQUIRE_FALSE(again);
            CHECK(again.error().c_str() == text);
        }
    }
}

TEST_CASE("the first rows of a join from disk are asked for") {
    const Spelled in = spelled_ones(true, 64, 4096);
    for (const JoinHow how : {JoinHow::Lookup, JoinHow::Semi, JoinHow::Anti}) {
        CAPTURE(static_cast<int>(how));
        const auto want = joined_rows(in.left, in.right, how);
        int of_heads = 0;
        for (int nth = 1;; ++nth) {
            CAPTURE(nth);
            const auto join = on_disk(in.left, in.right, how, 1 << 16);
            g_refused_ask = nth;
            auto got = all_of(*join);
            if (g_refused_ask.exchange(0) != 0) {
                CHECK(has_rows(ok(std::move(got)), want));
                break;
            }
            if (got) {
                CHECK(has_rows(*got, want));
                continue;
            }
            const dstd::StringView text = got.error().c_str();
            CAPTURE(text);
            CHECK(text.starts_with("join: "));
            of_heads += text.ends_with("to keep the first row of each key");
        }
        CHECK(of_heads > 0);
    }
}

TEST_CASE("keys that one double stands for are not split and stay apart") {
    constexpr std::int64_t TWO_53 = std::int64_t{1} << 53;
    constexpr std::int64_t ROWS = 1 << 12;
    dstd::Vector<std::int64_t> keys;
    for (std::int64_t i = 0; i < ROWS; ++i) keys.push_back(TWO_53 + i % 2);
    // A lookup takes one value for each key.
    const DataFrame right = frame({"k", "r"}, i64s(keys), i64s(keys));
    const DataFrame left =
        frame({"k", "l"}, i64s({TWO_53, TWO_53 + 1, TWO_53 + 2, 7}),
              i64s({0, 1, 2, 3}));
    for (const JoinHow how : HOWS) {
        CAPTURE(static_cast<int>(how));
        const Counts before;
        const auto rows = ok(all_of(*on_disk(
            left, right, how, price(right, left.columns[0], how, ROWS) / 2)));
        CHECK(has_rows(rows, joined_rows(left, right, how)));
        CHECK(before.since().splits == 0);
        CHECK(before.since().blocks > 0);
    }
}

TEST_CASE("a part on disk that fits alone but not beside its probe is split") {
    constexpr std::int64_t FIRST_PARTS = 32;
    constexpr std::int64_t ROWS = FIRST_PARTS * 2048;
    const auto all = spellings(ROWS, ROWS / 2);
    struct Case {
        const Spelling& keys;
        bool has_other;
        JoinHow how;
    };
    const Case cases[] = {{all[0], false, JoinHow::Inner},
                          {all[0], true, JoinHow::Left},
                          {all[1], true, JoinHow::Right},
                          {all[1], true, JoinHow::Lookup}};
    // The pieces can spell the key in two ways.
    const auto numbers_of = [](dstd::Vector<DataFrame> parts) {
        for (DataFrame& f : parts) {
            f.names.erase(f.names.begin());
            f.columns.erase(f.columns.begin());
        }
        return sorted_rows(parts);
    };
    for (const auto& [keys, has_other, how] : cases) {
        CAPTURE(keys.name);
        CAPTURE(static_cast<int>(how));
        const Series& key = has_other ? keys.other : keys.same;
        const DataFrame right = numbered(keys.right, "r");
        const DataFrame left = numbered(key, "l");
        const std::uint64_t part = price(right, key, how, ROWS) / FIRST_PARTS;
        const dstd::String on[] = {dstd::String("k")};
        dstd::Vector<DataFrame> whole;
        whole.push_back(ok(left.join(right, on, how)));
        const auto want = numbers_of(std::move(whole));
        const auto splits = [&](std::uint64_t budget) {
            const Counts before;
            const bool is_same =
                numbers_of(ok(all_of(*on_disk(left, right, how, budget)))) ==
                want;
            CHECK(is_same);
            return before.since().splits;
        };
        // Parts differ by some rows, so each one fits alone.
        CHECK(splits(part * 10 / 9) == FIRST_PARTS);
        CHECK(splits(part * 2) == 0);
    }
}

TEST_CASE("a part with no row on one side is not split or indexed") {
    constexpr std::int64_t ROWS = 1 << 13;
    constexpr std::uint64_t BUDGET = std::uint64_t{1} << 16;
    dstd::Vector<std::int64_t> many;
    dstd::Vector<std::int64_t> ids;
    // Rows with no key take many budgets, and so does each key of the others.
    for (std::int64_t i = 0; i < ROWS; ++i) {
        many.push_back(i % 32 * 100);
        ids.push_back(i);
    }
    const Series keys =
        i64s(many, dstd::Vector<std::uint8_t>(ROWS / 8, 0b01010101));
    const DataFrame large_left = frame({"k", "l"}, keys.share(), i64s(ids));
    const DataFrame large_right = frame({"k", "r"}, keys.share(), i64s(ids));
    const DataFrame few_left =
        frame({"k", "l"}, i64s({0, 7}, {0b10}), i64s({0, 1}));
    const DataFrame few_right =
        frame({"k", "r"}, i64s({0, 7}, {0b10}), i64s({0, 1}));
    for (const JoinHow how : HOWS) {
        CAPTURE(static_cast<int>(how));
        for (const bool is_right : {true, false}) {
            CAPTURE(is_right);
            const DataFrame& left = is_right ? few_left : large_left;
            const DataFrame& right = is_right ? large_right : few_right;
            const Counts before;
            const auto rows = ok(all_of(*on_disk(left, right, how, BUDGET)));
            CHECK(has_rows(rows, joined_rows(left, right, how)));
            const Counts seen = before.since();
            CHECK(seen.splits == 0);
            CHECK(seen.indexes == 0);
        }
    }
}

TEST_CASE("a join from disk that is refused room loses no row and no file") {
    const dftu_utils_test::SpillDir folder;
    constexpr std::int64_t ROWS = 1 << 11;
    dstd::Vector<std::int64_t> few;
    for (std::int64_t i = 0; i < ROWS; ++i) few.push_back(i % 2);
    const auto keys = spellings(ROWS, 200);
    struct Case {
        bool is_split;
        DataFrame left;
        DataFrame right;
    };
    const Case cases[] = {
        {true, numbered(keys[0].same, "l"), numbered(keys[0].right, "r")},
        {false, frame({"k", "l"}, i64s({0, 1, 2}), i64s({0, 1, 2})),
         frame({"k", "r"}, i64s(few), i64s(few))}};
    enum class Refused { Ask, Request };
    for (const Case& c : cases) {
        CAPTURE(c.is_split);
        for (const JoinHow how : HOWS) {
            CAPTURE(static_cast<int>(how));
            const std::uint64_t budget =
                price(c.right, c.left.columns[0], how, ROWS) / 64;
            const auto want = joined_rows(c.left, c.right, how);
            for (const Refused what : {Refused::Ask, Refused::Request}) {
                CAPTURE(static_cast<int>(what));
                int recovered = 0;
                int failed = 0;
                for (int nth = 1;; nth += 1 + nth / 8) {
                    CAPTURE(nth);
                    bool was_refused = false;
                    const auto got =
                        [&]() -> dstd::Result<dstd::Vector<DataFrame>> {
                        auto join = ok(GraceJoin::make(
                            dstd::to_strings(c.left.names),
                            dstd::to_strings(c.right.names), {"k"}, {"k"}, how,
                            "_right", budget));
                        g_refused_ask = what == Refused::Ask ? nth : 0;
                        const RefuseNth hook(
                            what == Refused::Request ? nth : INT_MAX);
                        const auto seen = dstd::defer([&] {
                            was_refused = what == Refused::Ask
                                              ? g_refused_ask == 0
                                              : hook.was_refused();
                            g_refused_ask = 0;
                        });
                        DFTRACER_UTILS_TRY_VOID(join->add_right(c.right));
                        DFTRACER_UTILS_TRY_VOID(join->add_left(c.left));
                        dstd::Vector<Series> templates;
                        for (const Series& s : c.left.columns)
                            templates.push_back(s.share());
                        join->start(std::move(templates));
                        return all_of(*join);
                    }();
                    if (got) {
                        CHECK(has_rows(*got, want));
                        recovered += was_refused;
                    } else {
                        CHECK(got.error().is(dstd::Condition::OutOfMemory));
                        ++failed;
                    }
                    CHECK(is_empty(folder));
                    if (!was_refused) break;
                }
                // The first rows and the lists of a key have no smaller form.
                const bool is_whole = is_keys_only(how) ||
                                      how == JoinHow::Lookup ||
                                      how == JoinHow::Nest;
                if (what == Refused::Request || c.is_split || !is_whole)
                    CHECK(recovered > 0);
                CHECK(failed > 0);
            }
        }
    }
}

TEST_CASE("a join from disk that is stopped leaves no file and no promise") {
    const dftu_utils_test::SpillDir folder;
    constexpr std::int64_t ROWS = 1 << 15;
    const auto keys = spellings(ROWS, 300);
    const DataFrame right = numbered(keys[0].right, "r");
    const DataFrame left = numbered(keys[0].same, "l");
    for (const JoinHow how : HOWS) {
        CAPTURE(static_cast<int>(how));
        const std::size_t before = promised();
        auto join = on_disk(left, right, how,
                            price(right, left.columns[0], how, ROWS) / 64);
        CHECK(ok(default_runtime().submit(join->next(1)).get()).has_value());
        CHECK_FALSE(is_empty(folder));
        CHECK(promised() > before);
        join.reset();
        CHECK(is_empty(folder));
        CHECK(promised() == before);
    }
}

namespace {

constexpr JoinHow MARKING[] = {JoinHow::Left, JoinHow::Outer, JoinHow::Nest};

// Integers that one double stands for, so they have one hash.
dstd::Vector<std::int64_t> one_hash_keys() {
    dstd::Vector<std::int64_t> out;
    for (std::int64_t i = 0; i < 512; ++i)
        out.push_back(std::numeric_limits<std::int64_t>::max() - i);
    return out;
}

// Integers of several hashes that the first two splits leave in one part.
dstd::Vector<std::int64_t> one_part_keys(std::size_t count) {
    dstd::Vector<std::int64_t> out;
    dstd::String key;
    for (std::int64_t i = 0; out.size() < count; ++i) {
        key.clear();
        dataframe::query::append_cell_key(key, i64s({i}), 0);
        const std::uint64_t hash = dstd::hash::xxh3_64(key);
        if (dstd::hash::partition_of(hash, 32, 0) == 0 &&
            dstd::hash::partition_of(hash, 256, 1) == 0)
            out.push_back(i);
    }
    return out;
}

// Rows that have the `keys` by turns, and with a `width` a text beside each.
DataFrame in_turns(dstd::Span<const std::int64_t> keys, std::int64_t rows,
                   dstd::StringView name, std::size_t width = 0) {
    dstd::Vector<std::int64_t> key;
    for (std::int64_t i = 0; i < rows; ++i)
        key.push_back(keys[static_cast<std::size_t>(i) % keys.size()]);
    DataFrame out = numbered(i64s(key), name);
    if (width != 0) {
        const dstd::Vector<dstd::String> wide(static_cast<std::size_t>(rows),
                                              dstd::String(width, 'w'));
        out.columns[1] = Series::strings(wide);
    }
    return out;
}

// Every `step`th row has one of the first `met` of `keys`, and every second row
// around the end of the page of `page_rows` rows. The others have a later key.
DataFrame few_met(dstd::Span<const std::int64_t> keys, std::size_t met,
                  std::int64_t rows, std::int64_t step,
                  std::int64_t page_rows) {
    dstd::Vector<std::int64_t> key;
    for (std::int64_t i = 0; i < rows; ++i) {
        const auto n = static_cast<std::size_t>(i);
        const bool is_at_end = i >= page_rows - 4 && i < page_rows + 4;
        key.push_back((is_at_end ? i % 2 : i % step) == 0
                          ? keys[n % met]
                          : keys[met + n % (keys.size() - met)]);
    }
    return numbered(i64s(key), "l");
}

// As on_disk(), with a left morsel that ends before row `cut`.
dstd::Result<dstd::UniquePtr<GraceJoin>> cut_on_disk(const DataFrame& left,
                                                     const DataFrame& right,
                                                     JoinHow how,
                                                     std::uint64_t budget,
                                                     std::int64_t cut) {
    // No row waits for those after it.
    spill::g_spool_write_bytes = sizeof(std::int64_t);
    const auto end = dstd::defer([] { spill::g_spool_write_bytes = 0; });
    DFTRACER_UTILS_TRY(
        auto join, GraceJoin::make(dstd::to_strings(left.names),
                                   dstd::to_strings(right.names), {"k"}, {"k"},
                                   how, "_right", budget));
    DFTRACER_UTILS_TRY_VOID(join->add_right(right));
    DFTRACER_UTILS_TRY_VOID(join->add_left(left.slice(0, cut)));
    DFTRACER_UTILS_TRY_VOID(
        join->add_left(left.slice(cut, left.num_rows() - cut)));
    dstd::Vector<Series> templates;
    for (const Series& c : left.columns) templates.push_back(c.share());
    join->start(std::move(templates));
    return join;
}

// Calls `each` with the parts of `join`, made on this thread: the caches of a
// worker would count in a peak.
template <class Each>
void each_part(GraceJoin& join, Each each) {
    for (;;) {
        const auto part = ok(dftu_utils_test::run_here(join.next(1 << 16)));
        if (!part) return;
        each(*part);
    }
}

// Left marks with pages of `page_bytes`, and how many were written.
struct MarkPages {
    explicit MarkPages(std::uint64_t page_bytes) {
        g_grace_mark_page_bytes = page_bytes;
    }
    ~MarkPages() { g_grace_mark_page_bytes = 0; }
    MarkPages(const MarkPages&) = delete;
    MarkPages& operator=(const MarkPages&) = delete;
    std::uint64_t written() const { return g_grace_mark_writes - before; }
    std::uint64_t before = g_grace_mark_writes;
};

}  // namespace

TEST_CASE("left rows are marked in memory or in pages on disk") {
    constexpr std::uint64_t PAGE = 64;
    constexpr std::int64_t PAGE_ROWS = 8 * PAGE;
    constexpr std::uint64_t BUDGET = 8 * 4 * PAGE;
    constexpr std::size_t KEYS = 40;
    for (const JoinHow how : MARKING) {
        CAPTURE(static_cast<int>(how));
        // A nest joins the keys of one hash in one pass.
        const auto keys =
            how == JoinHow::Nest ? one_part_keys(KEYS + 7) : one_hash_keys();
        const DataFrame right = in_turns(
            dstd::Span<const std::int64_t>(keys).first(KEYS), 600, "r");
        for (const std::int64_t rows :
             {PAGE_ROWS, 4 * PAGE_ROWS, 4 * PAGE_ROWS + 1, 6 * PAGE_ROWS}) {
            CAPTURE(rows);
            const DataFrame left = few_met(keys, KEYS, rows, 61, PAGE_ROWS);
            const MarkPages pages(PAGE);
            const Counts before;
            const auto join =
                ok(cut_on_disk(left, right, how, BUDGET, PAGE_ROWS - 1));
            CHECK(has_rows(ok(all_of(*join)), joined_rows(left, right, how)));
            const std::uint64_t passes = before.since().indexes;
            CHECK(passes > 2);
            CHECK(pages.written() ==
                  (rows > 4 * PAGE_ROWS
                       ? passes * dstd::bits::div_ceil(rows, PAGE_ROWS)
                       : 0));
        }
    }
}

TEST_CASE("left marks that are refused room go to disk and lose no row") {
    constexpr std::uint64_t PAGE = 8;
    constexpr std::int64_t PAGE_ROWS = 8 * PAGE;
    const dftu_utils_test::SpillDir folder;
    const auto keys = one_hash_keys();
    const DataFrame right =
        in_turns(dstd::Span<const std::int64_t>(keys).first(9), 200, "r");
    const DataFrame left = few_met(keys, 9, 3 * PAGE_ROWS + 5, 61, PAGE_ROWS);
    for (const JoinHow how : MARKING) {
        CAPTURE(static_cast<int>(how));
        const auto want = joined_rows(left, right, how);
        for (const bool is_ask : {true, false}) {
            CAPTURE(is_ask);
            int of_marks = 0;
            int on_disk = 0;
            for (int nth = 1;; ++nth) {
                CAPTURE(nth);
                const MarkPages pages(PAGE);
                bool was_refused = false;
                auto join = dstd::UniquePtr<GraceJoin>();
                const auto got =
                    [&]() -> dstd::Result<dstd::Vector<DataFrame>> {
                    g_refused_ask = is_ask ? nth : 0;
                    const RefuseNth hook(is_ask ? INT_MAX : nth);
                    const auto seen = dstd::defer([&] {
                        was_refused =
                            is_ask ? g_refused_ask == 0 : hook.was_refused();
                        g_refused_ask = 0;
                    });
                    DFTRACER_UTILS_TRY(join, cut_on_disk(left, right, how, 4096,
                                                         PAGE_ROWS - 1));
                    return all_of(*join);
                }();
                if (got) {
                    CHECK(has_rows(*got, want));
                    on_disk += pages.written() != 0;
                } else {
                    const dstd::StringView text = got.error().c_str();
                    CAPTURE(text);
                    CHECK(got.error().is(dstd::Condition::OutOfMemory));
                    if (is_ask) CHECK(text.starts_with("join: no memory for "));
                    of_marks += text.ends_with("to mark its left rows");
                }
                join.reset();
                CHECK(is_empty(folder));
                if (!was_refused) break;
            }
            CHECK(on_disk > 0);
            // The list of one probe has no smaller form.
            if (is_ask) CHECK(of_marks > 0);
        }
        const MarkPages pages(PAGE);
        auto join = ok(cut_on_disk(left, right, how, 2 * PAGE, PAGE_ROWS - 1));
        {
            const dftu_utils_test::DiskRoom none(0);
            const auto got = all_of(*join);
            REQUIRE_FALSE(got);
            dftu_utils_test::check_full(got.error(), folder);
        }
        join = ok(cut_on_disk(left, right, how, 2 * PAGE, PAGE_ROWS - 1));
        {
            const dftu_utils_test::ScopedEnv no_folder(
                common::constants::SPILL_DIR_ENV, "/dev/null/none");
            CHECK_FALSE(all_of(*join));
        }
        join.reset();
        CHECK(is_empty(folder));
    }
}

TEST_CASE(
    "the list of the last probe goes before the left rows with no match") {
    constexpr std::int64_t ROWS = 1 << 14;
    const auto keys = one_hash_keys();
    const DataFrame right =
        in_turns(dstd::Span<const std::int64_t>(keys).first(9), 4000, "r");
    const DataFrame left = few_met(keys, 9, ROWS, 61, ROWS / 2);
    for (const JoinHow how : {JoinHow::Left, JoinHow::Outer}) {
        CAPTURE(static_cast<int>(how));
        const memory::PoolHandle pool =
            memory::root_pool().child("query", memory::PoolKind::Results);
        const memory::detail::Scope scope(*pool);
        const auto join = on_disk(left, right, how, 1 << 16);
        std::int64_t unmatched = 0;
        each_part(*join, [&](const DataFrame& part) {
            unmatched += part.columns.back().null_count();
            const Holder::Room held = join->held();
            CHECK(pool->reserved() == held.resident + held.work);
        });
        CHECK(unmatched > 0);
    }
}

TEST_CASE(
    "left marks on disk take two files that do not grow with the passes") {
    constexpr std::uint64_t PAGE = 1 << 10;
    constexpr std::uint64_t BUDGET = 1 << 16;
    constexpr std::int64_t ROWS = BUDGET + 1000;
    constexpr std::int64_t BLOCKS = 40;
    const auto keys = one_hash_keys();
    const auto met = dstd::Span<const std::int64_t>(keys).first(BLOCKS);
    const DataFrame right = in_turns(met, 2 * BLOCKS, "r", BUDGET / 14);
    const DataFrame left = few_met(keys, BLOCKS, ROWS, 61, 8 * PAGE);
    for (const JoinHow how : {JoinHow::Left, JoinHow::Outer}) {
        CAPTURE(static_cast<int>(how));
        const dftu_utils_test::SpillDir folder;
        const auto files = [&] {
            return dftu_utils_test::walk_dir(folder.dir.path()).size();
        };
        const MarkPages pages(PAGE);
        const Counts before;
        const auto join = on_disk(left, right, how, BUDGET);
        const dstd::String on[] = {dstd::String("k")};
        const std::int64_t want = ok(left.join(right, on, how)).num_rows();
        const std::size_t first_files = files();
        const std::uint64_t first_bytes = common::spill_bytes().live;
        std::size_t most_files = 0;
        std::uint64_t most_bytes = 0;
        std::int64_t rows = 0;
        each_part(*join, [&](const DataFrame& part) {
            rows += part.num_rows();
            most_files = std::max(most_files, files());
            most_bytes = std::max(most_bytes, common::spill_bytes().live);
        });
        CHECK(rows == want);
        CHECK(before.since().indexes >= BLOCKS);
        CHECK(pages.written() >= BLOCKS * (ROWS / 8 / PAGE));
        CHECK(most_files == first_files + 2);
        CHECK(most_bytes - first_bytes <= 2 * (ROWS / 8 + 1));
    }
}

TEST_CASE("the marks of many left rows stay near the budget") {
    constexpr std::uint64_t BUDGET = 1 << 17;
    // The bits are over a page of the real size.
    constexpr std::int64_t PAGE_ROWS = 8 << 16;
    constexpr std::int64_t ROWS = 5 * BUDGET;
    constexpr std::size_t KEYS = 20;
    const auto keys = one_hash_keys();
    const DataFrame right = in_turns(
        dstd::Span<const std::int64_t>(keys).first(KEYS), BUDGET / 12, "r");
    const DataFrame left = few_met(keys, KEYS, ROWS, 6101, PAGE_ROWS);
    for (const JoinHow how : MARKING) {
        CAPTURE(static_cast<int>(how));
        const std::uint64_t writes = g_grace_mark_writes;
        const auto join =
            ok(cut_on_disk(left, right, how, BUDGET, PAGE_ROWS - 1));
        dstd::Vector<std::uint8_t> has_come(static_cast<std::size_t>(ROWS), 0);
        std::int64_t rows = 0;
        std::int64_t wrong = 0;
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            each_part(*join, [&](const DataFrame& part) {
                rows += part.num_rows();
                const Series k = part.columns[0].materialize();
                const Series l = part.columns[1].materialize();
                for (std::int64_t i = 0; i < part.num_rows(); ++i) {
                    const auto row =
                        static_cast<std::size_t>(l.data<std::int64_t>()[i]);
                    const std::int64_t key = k.data<std::int64_t>()[i];
                    const bool is_in = key > keys[KEYS];
                    has_come[row] = 1;
                    wrong += how != JoinHow::Nest &&
                             part.columns[2].is_null(i) == is_in;
                }
            });
        });
        CAPTURE(peak);
        // A nest holds the one list, which is over the budget. A byte for each
        // left row alone would pass both limits.
        CHECK(peak < (how == JoinHow::Nest ? ROWS : 3 * BUDGET));
        CHECK(wrong == 0);
        if (how == JoinHow::Nest) CHECK(rows == ROWS);
        CHECK(std::ranges::count(has_come, 1) == ROWS);
        CHECK(g_grace_mark_writes > writes);
    }
}

TEST_CASE("one key of both sides stays near the budget") {
    constexpr std::uint64_t BUDGET = 1 << 17;
    constexpr std::int64_t ROWS = 200;
    constexpr std::size_t WIDTH = 50 * BUDGET / ROWS;
    const DataFrame right = in_turns({{1}}, ROWS, "r", WIDTH);
    const DataFrame left = in_turns({{1}}, ROWS, "l", WIDTH);
    for (const JoinHow how :
         {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer}) {
        CAPTURE(static_cast<int>(how));
        const Counts before;
        const auto join = on_disk(left, right, how, BUDGET);
        std::int64_t rows = 0;
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            each_part(*join,
                      [&](const DataFrame& part) { rows += part.num_rows(); });
        });
        CAPTURE(peak);
        CHECK(peak < 3 * BUDGET);
        CHECK(rows == ROWS * ROWS);
        CHECK(before.since().blocks >= 50);
    }
}

TEST_CASE("a join of one key indexes each right block once") {
    constexpr std::uint64_t BUDGET = 1 << 15;
    constexpr std::size_t WIDTH = BUDGET / 20;
    for (const JoinHow how :
         {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer}) {
        CAPTURE(static_cast<int>(how));
        for (const std::int64_t lefts : {24, 2000}) {
            CAPTURE(lefts);
            const std::int64_t rights = 2024 - lefts;
            const DataFrame right = in_turns({{1}}, rights, "r", WIDTH);
            const DataFrame left = in_turns({{1}}, lefts, "l", WIDTH);
            const Counts before;
            const auto parts = ok(all_of(*on_disk(left, right, how, BUDGET)));
            std::int64_t rows = 0;
            for (const DataFrame& part : parts) rows += part.num_rows();
            CHECK(rows == lefts * rights);
            const Counts seen = before.since();
            CHECK(seen.splits == 0);
            CHECK(seen.blocks > 2);
            CHECK(seen.indexes == seen.blocks);
        }
    }
}

TEST_CASE("a split makes a dictionary FLAT a piece at a time") {
    // Few long texts that many rows share: FLAT they take 32 MiB.
    constexpr std::int64_t ROWS = 1 << 15;
    constexpr std::size_t WIDTH = std::size_t{1} << 10;
    constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
    dstd::Vector<dstd::String> texts;
    dstd::Vector<std::int32_t> codes;
    dstd::Vector<std::int64_t> keys;
    for (char c = 'a'; c < 'e'; ++c) texts.emplace_back(WIDTH, c);
    for (std::int64_t i = 0; i < ROWS; ++i) {
        codes.push_back(static_cast<std::int32_t>(i % 4));
        keys.push_back(i);
    }
    const DataFrame right =
        frame({"k", "r"}, i64s(keys),
              dictionary_from_codes(codes, Series::strings(texts), nullptr));
    const DataFrame left = frame({"k", "l"}, i64s({1, 6, -1}), i64s({0, 1, 2}));
    const auto join = ok(GraceJoin::make({"k", "l"}, {"k", "r"}, {"k"}, {"k"},
                                         JoinHow::Inner, "_right", 4 * MIB));
    {
        const cap_wait::CapRoom cap(12 * MIB);
        ok(join->add_right(right));
        ok(join->add_left(left));
        dstd::Vector<Series> templates;
        for (const Series& c : left.columns) templates.push_back(c.share());
        join->start(std::move(templates));
        CHECK(has_rows(ok(all_of(*join)),
                       joined_rows(left, right, JoinHow::Inner)));
    }
}

TEST_CASE("a join with no disk takes the memory that it needs") {
    constexpr std::int64_t ROWS = 1 << 17;
    constexpr std::uint64_t BUDGET = 256 << 10;
    // A plan starts with 3 MiB, and the index takes more than 6.
    constexpr std::size_t LITTLE = 4 * cap_wait::MIB;
    constexpr std::size_t ENOUGH = 64 * cap_wait::MIB;
    common::detail::g_no_spill_disk = true;
    const auto end =
        dstd::defer([] { common::detail::g_no_spill_disk = false; });
    const Spelling keys = std::move(spellings(ROWS, 4096)[0]);
    const DataFrame left = numbered(keys.same, "l");
    const DataFrame right = numbered(keys.right, "r");
    const dstd::String on[] = {dstd::String("k")};
    const std::uint64_t written = common::spill_bytes().written;
    for (const JoinHow how : HOWS) {
        CAPTURE(static_cast<int>(how));
        const auto want = joined_rows(left, right, how);
        const auto lazy = [&] {
            return dftu_utils_test::run_here(
                scan_of(left)
                    .memory_budget(BUDGET)
                    .join(scan_of(right), {"k"}, how)
                    .collect(4096));
        };
        const auto eager = [&] { return left.join(right, on, how); };
        // The result is over the budget too.
        CHECK(has_rows({{ok(lazy())}}, want));
        const auto check_refused = [](const dstd::Result<DataFrame>& got) {
            REQUIRE_FALSE(got);
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
            const dstd::StringView text = got.error().c_str();
            CAPTURE(text);
            CHECK(text.starts_with("join: "));
        };
        const auto within = [](auto join, std::size_t room) {
            const cap_wait::CapRoom cap(room);
            return join();
        };
        check_refused(within(lazy, LITTLE));
        check_refused(within(eager, LITTLE));
        CHECK(has_rows({{ok(within(lazy, ENOUGH))}}, want));
        CHECK(has_rows({{ok(within(eager, ENOUGH))}}, want));
    }
    CHECK(common::spill_bytes().written == written);
}

TEST_CASE("a join of a plan that is refused room loses no row and no file") {
    const dftu_utils_test::SpillDir folder;
    constexpr std::int64_t ROWS = 1 << 12;
    const Spelling keys = std::move(spellings(ROWS, 200)[0]);
    const DataFrame left = numbered(keys.same, "l");
    const DataFrame right = numbered(keys.right, "r");
    enum class Side { InMemory, OnDisk, Crossed };
    for (const Side side : {Side::InMemory, Side::OnDisk, Side::Crossed}) {
        CAPTURE(static_cast<int>(side));
        int split = 0;
        int failed = 0;
        for (const JoinHow how : HOWS) {
            const bool is_cross = side == Side::Crossed;
            if (is_cross && how != JoinHow::Inner) break;
            CAPTURE(static_cast<int>(how));
            const std::uint64_t whole =
                price(right, left.columns[0], how, 1024);
            const auto joined = [&](std::uint64_t budget) {
                const LazyFrame in = scan_of(left).memory_budget(budget);
                return dftu_utils_test::run_here(
                    (is_cross ? in.slice(0, 20).join(scan_of(right), {},
                                                     JoinHow::Cross)
                              : in.join(scan_of(right), {"k"}, how))
                        .collect(1024));
            };
            const auto want =
                sorted_rows({{ok(joined(memory::NO_SPILL_BUDGET))}});
            const std::uint64_t budget =
                side == Side::InMemory ? 4 * whole : whole / 8;
            for (int nth = 1;; nth += 1 + nth / 8) {
                CAPTURE(nth);
                const std::uint64_t written = common::spill_bytes().written;
                g_refused_ask = nth;
                auto got = joined(budget);
                const bool was_refused = g_refused_ask.exchange(0) == 0;
                if (got) {
                    CHECK(has_rows({&*got, 1}, want));
                    // It can be on disk itself.
                    *got = {};
                    split += was_refused && side == Side::InMemory &&
                             common::spill_bytes().written > written;
                } else {
                    const dstd::StringView text = got.error().c_str();
                    CAPTURE(text);
                    CHECK(got.error().is(dstd::Condition::OutOfMemory));
                    CHECK(text.starts_with("join: no memory for "));
                    ++failed;
                }
                CHECK(common::spill_bytes().live == 0);
                if (!was_refused) break;
            }
        }
        CHECK(failed > 0);
        // All right rows are on offer until the index is made.
        if (side == Side::InMemory) CHECK(split >= 2 * std::size(HOWS));
    }
    CHECK(dftu_utils_test::list_dir(folder.dir.path()).empty());
}

namespace {

// A cross join that reads both sides from a source. With `in_order` a later op
// takes its rows by their place.
LazyFrame crossed(const DataFrame& left, const DataFrame& right,
                  std::uint64_t budget, bool in_order) {
    const LazyFrame all = scan_of(left).memory_budget(budget).join(
        scan_of(right), {}, JoinHow::Cross);
    return in_order ? all.slice(0, left.num_rows() * right.num_rows()) : all;
}

// Compared here, as a failed CHECK of two texts prints them whole.
bool is_same(const DataFrame& got, const DataFrame& want) {
    return text_of(got) == text_of(want);
}

// Calls `each` with the rows that `plan` streams.
coro::CoroTask<dstd::Result<void>> stream_rows(
    LazyFrame plan, std::int64_t max_rows,
    dstd::Function<void(const DataFrame&)> each) {
    auto rows = plan.stream(max_rows);
    for (;;) {
        const auto part = co_await rows.next();
        if (!part) co_return dstd::Result<void>{};
        if (!*part) co_return part->error();
        each(**part);
    }
}

// Rows of a number and a text of `width`.
DataFrame wide_rows(std::int64_t rows, std::size_t width,
                    dstd::StringView name) {
    dstd::Vector<std::int64_t> row;
    dstd::Vector<dstd::String> wide;
    for (std::int64_t i = 0; i < rows; ++i) {
        row.push_back(i);
        wide.push_back(dstd::String(width, static_cast<char>('a' + i % 26)));
    }
    return frame({dstd::String(name), dstd::fmt<"{}_wide">(name)}, i64s(row),
                 Series::strings(wide));
}

}  // namespace

TEST_CASE("a cross join on disk stays near the budget") {
    constexpr std::uint64_t BUDGET = 1 << 17;
    constexpr std::int64_t LEFTS = 40;
    constexpr std::int64_t RIGHTS = 3000;
    const DataFrame left = wide_rows(LEFTS, 2 * BUDGET / LEFTS, "l");
    const DataFrame right = wide_rows(RIGHTS, 12 * BUDGET / RIGHTS, "r");
    for (const bool in_order : {false, true}) {
        CAPTURE(in_order);
        const std::uint64_t spooled = cross_join_spooled_rows();
        std::int64_t rows = 0;
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            ok(dftu_utils_test::run_here(stream_rows(
                crossed(left, right, BUDGET, in_order), 64,
                [&](const DataFrame& part) { rows += part.num_rows(); })));
        });
        CAPTURE(peak);
        CHECK(peak < 2 * BUDGET);
        CHECK(rows == LEFTS * RIGHTS);
        CHECK(cross_join_spooled_rows() - spooled == RIGHTS);
    }
}

TEST_CASE("a cross join with little room takes less at a time") {
    constexpr std::uint64_t BUDGET = 16 * cap_wait::MIB;
    constexpr std::int64_t LEFTS = 8;
    constexpr std::int64_t RIGHTS = 3000;
    const DataFrame left = wide_rows(LEFTS, 8, "l");
    const DataFrame right = wide_rows(RIGHTS, 3 * BUDGET / 2 / RIGHTS, "r");
    for (const bool in_order : {false, true}) {
        CAPTURE(in_order);
        std::int64_t rows = 0;
        // Under what the budget alone would let it hold.
        const cap_wait::CapRoom cap(5 * cap_wait::MIB);
        ok(dftu_utils_test::run_here(stream_rows(
            crossed(left, right, BUDGET, in_order), 64,
            [&](const DataFrame& part) { rows += part.num_rows(); })));
        CHECK(rows == LEFTS * RIGHTS);
    }
}

TEST_CASE("a cross join gives its rows in order from disk and with no disk") {
    const DataFrame left = wide_rows(9, 1500, "l");
    const DataFrame right = wide_rows(700, 60, "r");
    const auto rows_of = [&](std::uint64_t budget, bool in_order) {
        return ok(dftu_utils_test::run_here(
            crossed(left, right, budget, in_order).collect(32)));
    };
    const DataFrame want = rows_of(memory::NO_SPILL_BUDGET, true);
    REQUIRE(want.num_rows() == 9 * 700);
    const auto all = sorted_rows({&want, 1});
    for (const bool has_disk : {true, false}) {
        CAPTURE(has_disk);
        common::detail::g_no_spill_disk = !has_disk;
        const auto end =
            dstd::defer([] { common::detail::g_no_spill_disk = false; });
        const std::uint64_t written = common::spill_bytes().written;
        const std::uint64_t spooled = cross_join_spooled_rows();
        for (const std::uint64_t budget : {1 << 10, 1 << 14, 1 << 16}) {
            CAPTURE(budget);
            CHECK(is_same(rows_of(budget, true), want));
            CHECK(has_rows({{rows_of(budget, false)}}, all));
        }
        CHECK(cross_join_spooled_rows() - spooled == 6 * 700);
        CHECK((common::spill_bytes().written > written) == has_disk);
    }
}

TEST_CASE("a cross join that is refused any room loses no row and no file") {
    const dftu_utils_test::SpillDir folder;
    constexpr std::uint64_t BUDGET = 1 << 14;
    const DataFrame left = wide_rows(7, 1000, "l");
    const DataFrame right = wide_rows(300, 200, "r");
    const DataFrame few = wide_rows(8, 200, "r");
    struct Case {
        const DataFrame* right;
        bool in_order;
        dstd::Vector<dstd::StringView> asks;
    };
    const Case cases[] = {
        {&right,
         false,
         {"keep its right rows", "hold its left rows", "read its right rows",
          "make its rows"}},
        {&right,
         true,
         {"keep its right rows", "hold its left rows", "read its right rows",
          "make its rows"}},
        {&few, false, {"keep its right rows", "join its right rows"}}};
    for (const Case& c : cases) {
        CAPTURE(c.in_order);
        CAPTURE(c.right->num_rows());
        const DataFrame want = ok(dftu_utils_test::run_here(
            crossed(left, *c.right, memory::NO_SPILL_BUDGET, true)
                .collect(16)));
        const auto all = sorted_rows({&want, 1});
        dstd::Vector<int> refused(c.asks.size(), 0);
        for (int nth = 1;; ++nth) {
            CAPTURE(nth);
            g_refused_ask = nth;
            auto got = dftu_utils_test::run_here(
                crossed(left, *c.right, BUDGET, c.in_order).collect(16));
            const bool was_refused = g_refused_ask.exchange(0) == 0;
            if (got) {
                CHECK(has_rows({&*got, 1}, all));
                if (c.in_order) CHECK(is_same(*got, want));
                // It can be on disk itself.
                *got = {};
            } else {
                const dstd::StringView text = got.error().c_str();
                CAPTURE(text);
                CHECK(text.starts_with("join: no memory for "));
                CHECK(was_refused);
                for (std::size_t i = 0; i < c.asks.size(); ++i)
                    refused[i] += text.ends_with(c.asks[i]);
            }
            CHECK(common::spill_bytes().live == 0);
            CHECK(is_empty(folder));
            if (!was_refused) break;
        }
        for (std::size_t i = 0; i < c.asks.size(); ++i) {
            CAPTURE(c.asks[i]);
            CHECK(refused[i] > 0);
        }
    }
}

TEST_CASE("a cross join with a side of no rows gives its columns") {
    const DataFrame left = wide_rows(5, 40, "l");
    const DataFrame right = wide_rows(90, 40, "r");
    for (const std::uint64_t budget :
         {std::uint64_t{1} << 10, std::uint64_t{1} << 16}) {
        CAPTURE(budget);
        for (const bool is_right : {false, true}) {
            CAPTURE(is_right);
            const DataFrame none = (is_right ? right : left).slice(0, 0);
            const DataFrame& l = is_right ? left : none;
            const DataFrame& r = is_right ? none : right;
            for (const bool is_scan : {false, true}) {
                CAPTURE(is_scan);
                const auto plan = is_scan ? crossed(l, r, budget, false)
                                          : l.lazy().memory_budget(budget).join(
                                                r.lazy(), {}, JoinHow::Cross);
                const DataFrame got =
                    ok(dftu_utils_test::run_here(plan.collect(16)));
                CHECK(got.num_rows() == 0);
                CHECK(got.columns.size() == 4);
            }
        }
    }
}

namespace {

// Each cell that `plan` streams, row by row, whatever the parts are. `each`
// runs after each part.
dstd::Result<dstd::String> cells_of(
    const LazyFrame& plan, std::int64_t max_rows,
    dstd::Function<void()> each = [] {}) {
    dstd::String out;
    DFTRACER_UTILS_TRY_VOID(dftu_utils_test::run_here(
        stream_rows(plan, max_rows, [&](const DataFrame& part) {
            dstd::Vector<Series> columns;
            for (const Series& c : part.columns)
                columns.push_back(c.materialize());
            for (std::int64_t r = 0; r < part.num_rows(); ++r) {
                for (const Series& c : columns)
                    dstd::fmt_append<"{};">(out, c.is_null(r)
                                                     ? dstd::String("null")
                                                     : cell_to_string(c, r));
                out += '\n';
            }
            each();
        })));
    return out;
}

// The columns of both.
DataFrame beside(DataFrame out, const DataFrame& more) {
    for (std::size_t c = 0; c < more.columns.size(); ++c) {
        out.names.push_back(more.names[c]);
        out.columns.push_back(more.columns[c].share());
    }
    return out;
}

// Each by-group of an as-of and of an interval join: `points` left rows, and
// `rights` right rows with a text of `width` that start before the first point.
// Half of the intervals hold every point, the others end at the third.
struct Timed {
    std::int64_t groups = 2;
    std::int64_t points = 6;
    std::int64_t rights = 400;
    std::size_t width = 200;

    DataFrame left() const {
        dstd::Vector<std::int64_t> group, at, id;
        for (std::int64_t i = 0; i < groups * points; ++i) {
            group.push_back(i / points);
            at.push_back(rights + 10 * (i % points));
            id.push_back(i);
        }
        return frame({"g", "ts", "l"}, i64s(group), i64s(at), i64s(id));
    }
    DataFrame right() const {
        dstd::Vector<std::int64_t> group, lo, hi;
        for (std::int64_t i = 0; i < groups * rights; ++i) {
            group.push_back(i / rights);
            lo.push_back(i % rights);
            hi.push_back(rights + (i % 2 == 0 ? 20 : 10 * points));
        }
        return beside(frame({"g", "ts", "hi"}, i64s(group), i64s(lo), i64s(hi)),
                      wide_rows(groups * rights, width, "r"));
    }
};

LazyFrame nearest(const DataFrame& left, const DataFrame& right,
                  std::uint64_t budget) {
    return scan_of(left).memory_budget(budget).asof(
        scan_of(right), "ts", {"g"}, AsofDirection::Nearest, dstd::nullopt);
}

LazyFrame within(const DataFrame& left, const DataFrame& right,
                 std::uint64_t budget) {
    return scan_of(left).memory_budget(budget).interval(
        scan_of(right), "ts", "ts", "hi", {"g"}, true);
}

}  // namespace

TEST_CASE("the keys that a probe keeps for its next piece are counted") {
    // Integers beside real right keys are read as reals, which takes a copy.
    constexpr std::int64_t LEFTS = 1 << 16;
    constexpr std::int64_t MATCHES = 32;
    // With no match in the first rows the next probe takes many at once.
    constexpr std::int64_t FIRST = 64;
    dstd::Vector<std::int64_t> lefts(static_cast<std::size_t>(LEFTS), 1);
    std::fill_n(lefts.begin(), FIRST, 2);
    const DataFrame right = numbered(
        i64s(dstd::Vector<std::int64_t>(static_cast<std::size_t>(MATCHES), 1))
            .cast(TypeId::Float64),
        "r");
    const auto most_held = [&](const Series& key) {
        std::size_t most = 0;
        std::int64_t rows = 0;
        ok(dftu_utils_test::run_here(
            stream_rows(scan_of(numbered(key, "l"))
                            .memory_budget(std::uint64_t{1} << 23)
                            .join(scan_of(right), {"k"}),
                        LEFTS, [&](const DataFrame& part) {
                            rows += part.num_rows();
                            most = std::max(most, query_bytes());
                        })));
        CHECK(rows == (LEFTS - FIRST) * MATCHES);
        return most;
    };
    const Series key = i64s(lefts);
    const std::size_t as_is = most_held(key.cast(TypeId::Float64));
    CHECK(most_held(key) >= as_is + LEFTS / 4 * sizeof(double));
}

TEST_CASE("an as-of or interval join that is refused room loses no row") {
    const dftu_utils_test::SpillDir folder;
    Timed timed;
    timed.rights = 400;
    timed.points = 4;
    const DataFrame left = timed.left();
    const DataFrame right = timed.right();
    timed.points = 50;
    const DataFrame many_left = timed.left();
    struct Case {
        dstd::StringView name;
        LazyFrame (*plan)(const DataFrame&, const DataFrame&, std::uint64_t);
        const DataFrame& left;
        std::uint64_t budget;
        dstd::Vector<dstd::StringView> asks;
    };
    // The second one keeps its open rows in memory until it is refused.
    const Case cases[] = {
        {"asof", nearest, many_left, 1 << 16, {"make its rows"}},
        {"interval", within, left, 1 << 24, {"keep its open rows"}},
        {"interval",
         within,
         left,
         1 << 18,
         {"keep its open rows", "read its open rows"}}};
    enum class Refused { Ask, Request };
    for (const Case& c : cases) {
        CAPTURE(c.name);
        CAPTURE(c.budget);
        const dstd::String want =
            ok(cells_of(c.plan(c.left, right, memory::NO_SPILL_BUDGET), 64));
        for (const Refused what : {Refused::Ask, Refused::Request}) {
            CAPTURE(static_cast<int>(what));
            dstd::Vector<int> refused(c.asks.size(), 0);
            int recovered = 0;
            for (int nth = 1;; ++nth) {
                CAPTURE(nth);
                g_refused_ask = what == Refused::Ask ? nth : 0;
                // The requests that follow the two sorts.
                dstd::Optional<RefuseNth> hook;
                const auto got =
                    cells_of(c.plan(c.left, right, c.budget), 64, [&] {
                        if (what == Refused::Request && !hook)
                            hook.emplace(nth);
                    });
                const bool was_refused = what == Refused::Ask
                                             ? g_refused_ask.exchange(0) == 0
                                             : hook->was_refused();
                hook.reset();
                if (got) {
                    const bool is_same = *got == want;
                    CHECK(is_same);
                    recovered += was_refused;
                } else {
                    const dstd::StringView text = got.error().c_str();
                    CAPTURE(text);
                    CHECK(was_refused);
                    CHECK(got.error().is(dstd::Condition::OutOfMemory));
                    CHECK(text.starts_with(c.name));
                    for (std::size_t i = 0; i < c.asks.size(); ++i)
                        refused[i] += text.ends_with(c.asks[i]);
                }
                CHECK(common::spill_bytes().live == 0);
                CHECK(is_empty(folder));
                if (!was_refused) break;
            }
            if (what == Refused::Request) {
                CHECK(recovered > 0);
                continue;
            }
            for (std::size_t i = 0; i < c.asks.size(); ++i) {
                CAPTURE(c.asks[i]);
                CHECK(refused[i] > 0);
            }
        }
    }
}

TEST_CASE("a page of open rows that is refused writes those in memory") {
    // The rows that start at the second point are open beside those on disk.
    const dftu_utils_test::SpillDir folder;
    constexpr std::uint64_t BUDGET = 1 << 20;
    constexpr std::int64_t EARLY = 832;
    constexpr std::int64_t LATE = 128;
    dstd::Vector<std::int64_t> lo, hi;
    for (std::int64_t i = 0; i < EARLY + LATE; ++i) {
        lo.push_back(i < EARLY ? 0 : 15);
        hi.push_back(100);
    }
    const DataFrame right = beside(frame({"lo", "hi"}, i64s(lo), i64s(hi)),
                                   wide_rows(EARLY + LATE, 400, "r"));
    const DataFrame left = frame({"at"}, i64s({10, 20, 30}));
    const auto plan = [&](std::uint64_t budget) {
        return scan_of(left).memory_budget(budget).interval(
            scan_of(right), "at", "lo", "hi", {}, false);
    };
    constexpr std::int64_t MAX_ROWS = 64;
    const dstd::String want =
        ok(cells_of(plan(memory::NO_SPILL_BUDGET), MAX_ROWS));
    const auto& pages = lazy_internal::g_interval_pages_written;
    const std::uint64_t before = pages;
    CHECK((ok(cells_of(plan(BUDGET), MAX_ROWS)) == want));
    const std::uint64_t plain = pages - before;
    CHECK(plain > 0);
    int wrote = 0;
    for (int nth = 1;; ++nth) {
        CAPTURE(nth);
        std::int64_t parts = 0;
        dstd::Optional<RefuseNth> hook;
        const std::uint64_t at = pages;
        const auto got = cells_of(plan(BUDGET), MAX_ROWS, [&] {
            // From the last part of the first point on.
            if (++parts == (EARLY + MAX_ROWS - 1) / MAX_ROWS) hook.emplace(nth);
        });
        const bool was_refused = hook->was_refused();
        hook.reset();
        if (got) CHECK((*got == want));
        wrote += got.has_value() && pages - at > plain;
        CHECK(is_empty(folder));
        if (!was_refused) break;
    }
    CHECK(wrote > 0);
}

TEST_CASE("as-of and interval joins stay near the budget with many rows") {
    constexpr std::uint64_t BUDGET = 1 << 20;
    Timed timed;
    timed.points = 3;
    timed.width = 1000;
    timed.rights = 6 * BUDGET / timed.width;
    const DataFrame left = timed.left();
    const DataFrame right = timed.right();
    const auto& pages = lazy_internal::g_interval_pages_written;
    const std::uint64_t written = pages;
    for (const auto& plan : {nearest, within}) {
        std::int64_t rows = 0;
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            ok(dftu_utils_test::run_here(stream_rows(
                plan(left, right, BUDGET), 256,
                [&](const DataFrame& part) { rows += part.num_rows(); })));
        });
        CHECK(peak < 2 * BUDGET);
        CHECK(rows ==
              (plan == within ? 2 * 3 * timed.rights : left.num_rows()));
    }
    CHECK(pages > written);
}

namespace {

struct ProcessBudget {
    explicit ProcessBudget(std::size_t bytes) {
        memory::Config c;
        c.budget = bytes;
        memory::configure(c);
    }
    ~ProcessBudget() { memory::configure(memory::Config{}); }
    ProcessBudget(const ProcessBudget&) = delete;
    ProcessBudget& operator=(const ProcessBudget&) = delete;
};

// Asks for `more` than the process budget has left, as another query does.
memory::Status ask_past_budget(std::size_t more) {
    memory::detail::Manager& m = memory::detail::Manager::get();
    memory::PoolHandle pool = m.root().child("other");
    return memory::detail::PoolAccess::reserve(
               *pool, m.budget() - m.root().reserved() + more)
        .status();
}

}  // namespace

TEST_CASE("a request of another query takes the open rows of its by-group") {
    constexpr std::uint64_t BUDGET = 64 * cap_wait::MIB;
    constexpr std::size_t MORE = cap_wait::MIB;
    const ProcessBudget process(BUDGET);
    Timed timed;
    timed.points = 3;
    timed.rights = 4000;
    timed.width = 1000;
    const DataFrame left = timed.left();
    const DataFrame right = timed.right();
    const dstd::String want = ok(
        cells_of(within(left, right, memory::NO_SPILL_BUDGET), timed.rights));
    const auto& pages = lazy_internal::g_interval_pages_written;
    // A part has the rows of one point. It is asked after this one.
    for (const std::int64_t at : {1, 3, 4}) {
        CAPTURE(at);
        const bool ends_group = at == 3;
        const std::uint64_t before = pages;
        std::int64_t parts = 0;
        std::size_t held = 0;
        std::size_t left_over = SIZE_MAX;
        const dstd::String got = ok(cells_of(
            within(left, right, memory::NO_SPILL_BUDGET - 1), timed.rights,
            [&] {
                ++parts;
                if (parts == at) {
                    held = query_bytes();
                    CHECK(ask_past_budget(MORE) == memory::Status::Pending);
                } else if (parts == at + 1) {
                    left_over = query_bytes();
                }
            }));
        const bool is_same = got == want;
        CHECK(is_same);
        // The rows of a by-group that ended just go.
        CHECK((pages > before) == !ends_group);
        if (!ends_group) CHECK(left_over + MORE <= held);
    }
}

TEST_CASE("as-of and interval joins with no disk take the memory they need") {
    const Timed timed;
    const DataFrame left = timed.left();
    const DataFrame right = timed.right();
    for (const auto& plan : {nearest, within}) {
        const dstd::String want =
            ok(cells_of(plan(left, right, memory::NO_SPILL_BUDGET), 64));
        common::detail::g_no_spill_disk = true;
        const auto end =
            dstd::defer([] { common::detail::g_no_spill_disk = false; });
        const auto& pages = lazy_internal::g_interval_pages_written;
        const std::uint64_t written = pages;
        const auto got = cells_of(plan(left, right, 1 << 16), 64);
        CHECK((ok(got) == want));
        CHECK(pages == written);
    }
    // Each by-group has more open rows than the hard limit leaves.
    Timed wide;
    wide.rights = 4000;
    wide.width = 1000;
    const LazyFrame plan = within(wide.left(), wide.right(), 1 << 20);
    const cap_wait::CapRoom cap(3 * cap_wait::MIB);
    const auto run = [&] {
        return dftu_utils_test::run_here(
            stream_rows(plan, 64, [](const DataFrame&) {}));
    };
    ok(run());
    common::detail::g_no_spill_disk = true;
    const auto end =
        dstd::defer([] { common::detail::g_no_spill_disk = false; });
    const auto got = run();
    REQUIRE_FALSE(got);
    const dstd::StringView text = got.error().c_str();
    CAPTURE(text);
    CHECK(got.error().is(dstd::Condition::OutOfMemory));
    CHECK(text.starts_with("interval: "));
}

TEST_CASE("an as-of or interval join that is stopped leaves no file") {
    const dftu_utils_test::SpillDir folder;
    const Timed timed;
    const DataFrame left = timed.left();
    const DataFrame right = timed.right();
    const auto& pages = lazy_internal::g_interval_pages_written;
    for (const auto& plan : {nearest, within}) {
        const std::uint64_t written = pages;
        const std::size_t before = promised();
        {
            auto rows = plan(left, right, 1 << 16).stream(1);
            const auto first = [&]() -> coro::CoroTask<dstd::Result<void>> {
                const auto part = co_await rows.next();
                co_return !part || *part ? dstd::Result<void>{} : part->error();
            };
            ok(dftu_utils_test::run_here(first()));
            CHECK_FALSE(is_empty(folder));
            CHECK(promised() > before);
            if (plan == within) CHECK(pages > written);
        }
        default_runtime().wait_all();
        CHECK(is_empty(folder));
        CHECK(promised() == before);
    }
}

TEST_CASE("an as-of join counts its left rows and its candidate row") {
    // No point is as near as the tolerance says, so no output has the text.
    constexpr std::size_t WIDE = 8 * cap_wait::MIB;
    constexpr std::int64_t LEFTS = 1 << 20;
    dstd::Vector<std::int64_t> at(static_cast<std::size_t>(LEFTS));
    for (std::size_t i = 0; i < at.size(); ++i)
        at[i] = 10 + static_cast<std::int64_t>(i);
    const DataFrame left = frame({"ts"}, i64s(at));
    DataFrame right = wide_rows(1, WIDE, "r");
    right.names[0] = dstd::SharedString{"ts"};
    std::size_t least = SIZE_MAX;
    std::int64_t rows = 0;
    ok(dftu_utils_test::run_here(stream_rows(
        scan_of(left)
            .memory_budget(std::uint64_t{1} << 28)
            .asof(scan_of(right), "ts", {}, AsofDirection::Backward, 1.0),
        LEFTS / 4, [&](const DataFrame& part) {
            rows += part.num_rows();
            if (rows < LEFTS) least = std::min(least, query_bytes());
        })));
    CHECK(rows == LEFTS);
    CHECK(least >= WIDE + LEFTS / 4 * sizeof(std::int64_t));
}

namespace {

// A compare_agg of two plans of which the left one declares no types, so it
// keeps the rows of both first. `hook` runs before each right morsel. A key is
// in one row of each side, or in one of the left rows alone.
struct Late {
    std::int64_t morsels = 8;
    std::int64_t rows = 64;

    std::uint64_t side_bytes() const {
        return static_cast<std::uint64_t>(morsels * rows) * 3 *
               sizeof(std::int64_t);
    }
    LazyFrame compared(std::uint64_t budget,
                       test_types::HookedSource::Hook hook = nullptr) const {
        const auto side = [&](std::int64_t count,
                              test_types::HookedSource::Hook before,
                              bool typed) {
            return LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
                count, rows,
                std::initializer_list<dstd::StringView>{"k", "a", "b"},
                [](std::int64_t c, std::int64_t r) {
                    return c == 0 ? r ^ 0x55 : r * (c + 1);
                },
                std::move(before), typed));
        };
        return side(morsels + 1, nullptr, false)
            .memory_budget(budget)
            .compare_agg(side(morsels, std::move(hook), true), 1);
    }
};

}  // namespace

TEST_CASE("a compare_agg of late types that is refused room loses no row") {
    const dftu_utils_test::SpillDir folder;
    const Late late;
    constexpr std::uint64_t ON_DISK = 1 << 14;
    const dstd::String want =
        ok(cells_of(late.compared(memory::NO_SPILL_BUDGET), 64));
    enum class Refused { Ask, Request };
    for (const std::uint64_t budget : {std::uint64_t{1} << 24, ON_DISK}) {
        CAPTURE(budget);
        for (const Refused what : {Refused::Ask, Refused::Request}) {
            CAPTURE(static_cast<int>(what));
            int kept = 0;
            int recovered = 0;
            for (int nth = 1;; ++nth) {
                CAPTURE(nth);
                bool was_refused = false;
                dstd::Optional<RefuseNth> hook;
                const auto stop = [&] {
                    if (what == Refused::Request) {
                        was_refused =
                            was_refused || (hook && hook->was_refused());
                        hook.reset();
                    } else {
                        was_refused = was_refused || g_refused_ask.load() == 0;
                        g_refused_ask = 0;
                    }
                };
                if (what == Refused::Request)
                    hook.emplace(nth);
                else
                    g_refused_ask = nth;
                bool has_stopped = false;
                const auto got =
                    cells_of(late.compared(budget,
                                           [&](std::int64_t i) {
                                               // The join from disk that
                                               // follows has tests of its own.
                                               if (budget != ON_DISK ||
                                                   i != late.morsels - 1)
                                                   return;
                                               stop();
                                               has_stopped = true;
                                           }),
                             64);
                if (!has_stopped) stop();
                if (got) {
                    CHECK((*got == want));
                    recovered += was_refused;
                } else {
                    const dstd::StringView text = got.error().c_str();
                    CAPTURE(text);
                    CHECK(was_refused);
                    CHECK(got.error().is(dstd::Condition::OutOfMemory));
                    CHECK(text.starts_with("compare_agg: "));
                    kept += text.ends_with("to keep its rows");
                }
                CHECK(common::spill_bytes().live == 0);
                CHECK(is_empty(folder));
                if (!was_refused) break;
            }
            CHECK(recovered + kept > 0);
            if (what == Refused::Ask) CHECK(kept > 0);
        }
    }
}

TEST_CASE("a compare_agg of late types stays near the budget") {
    constexpr std::uint64_t BUDGET = 1 << 20;
    Late late;
    late.rows = 1024;
    late.morsels = 8 * BUDGET / (Late{1, late.rows}.side_bytes());
    const std::uint64_t written = common::spill_bytes().written;
    std::int64_t rows = 0;
    const std::size_t peak = dftu_utils_test::peak_of([&] {
        ok(dftu_utils_test::run_here(stream_rows(
            late.compared(BUDGET), 1024,
            [&](const DataFrame& part) { rows += part.num_rows(); })));
    });
    CHECK(peak < 3 * BUDGET);
    CHECK(rows == (late.morsels + 1) * late.rows);
    CHECK(common::spill_bytes().written - written > BUDGET);
}

TEST_CASE("a compare_agg of late types counts the places of its morsels") {
    // Each morsel is one write, whose place in the file stays in memory.
    Late late;
    late.rows = 1;
    late.morsels = 4000;
    std::size_t held = 0;
    ok(dftu_utils_test::run_here(
        stream_rows(late.compared(1 << 14,
                                  [&](std::int64_t i) {
                                      if (i == late.morsels - 1)
                                          held = query_bytes();
                                  }),
                    1024, [](const DataFrame&) {})));
    CHECK(held >= 2 * late.morsels * sizeof(std::uint64_t));
}

TEST_CASE("a compare_agg of late types gives its rows to the plan under it") {
    Late late;
    late.rows = 4096;
    late.morsels = 32;
    constexpr std::uint64_t BUDGET = 1 << 28;
    std::int64_t rows = 0;
    std::size_t at_end = SIZE_MAX;
    ok(dftu_utils_test::run_here(
        stream_rows(late.compared(BUDGET), 4096, [&](const DataFrame& part) {
            rows += part.num_rows();
            at_end = query_bytes();
        })));
    CHECK(rows == (late.morsels + 1) * late.rows);
    // The sort holds the key and the columns of both sides.
    const std::uint64_t sorted =
        static_cast<std::uint64_t>(rows) * 5 * sizeof(std::int64_t);
    CHECK(at_end < sorted + late.side_bytes());
}

TEST_CASE("a request of another query takes the late rows of both sides") {
    constexpr std::uint64_t BUDGET = 64 * cap_wait::MIB;
    const ProcessBudget process(BUDGET);
    Late late;
    late.rows = 4096;
    late.morsels = 32;
    const std::int64_t at = late.morsels / 2;
    const dstd::String want =
        ok(cells_of(late.compared(memory::NO_SPILL_BUDGET), 4096));
    const std::uint64_t written = common::spill_bytes().written;
    std::uint64_t before = 0;
    std::uint64_t after = 0;
    std::size_t held = 0;
    std::size_t rest = SIZE_MAX;
    const dstd::String got = ok(cells_of(
        late.compared(memory::NO_SPILL_BUDGET - 1,
                      [&](std::int64_t i) {
                          if (i == at) {
                              before = common::spill_bytes().written;
                              held = query_bytes();
                              CHECK(ask_past_budget(2 * cap_wait::MIB) ==
                                    memory::Status::Pending);
                          } else if (i == at + 1) {
                              after = common::spill_bytes().written;
                              rest = query_bytes();
                          }
                      }),
        4096));
    CHECK((got == want));
    CHECK(before == written);
    CHECK(after > before);
    CHECK(rest < held / 4);
}

TEST_CASE("a compare_agg of late types with no disk keeps its rows") {
    const Late late;
    const dstd::String want =
        ok(cells_of(late.compared(memory::NO_SPILL_BUDGET), 64));
    for (const bool has_disk : {true, false}) {
        CAPTURE(has_disk);
        common::detail::g_no_spill_disk = !has_disk;
        const auto end =
            dstd::defer([] { common::detail::g_no_spill_disk = false; });
        // The step that joins the types of the left columns writes before.
        std::uint64_t first = 0;
        std::uint64_t last = 0;
        const auto got =
            cells_of(late.compared(1 << 14,
                                   [&](std::int64_t i) {
                                       last = common::spill_bytes().written;
                                       if (i == 0) first = last;
                                   }),
                     64);
        CHECK((ok(got) == want));
        CHECK((last > first) == has_disk);
    }
}

TEST_CASE("a compare_agg of late types that is stopped leaves no file") {
    const dftu_utils_test::SpillDir folder;
    const Late late;
    const std::size_t before = promised();
    for (const bool has_rows : {false, true}) {
        CAPTURE(has_rows);
        bool had_file = false;
        {
            auto rows = late.compared(1 << 14,
                                      [&](std::int64_t) {
                                          had_file =
                                              had_file || !is_empty(folder);
                                      })
                            .stream(1);
            const auto first = [&]() -> coro::CoroTask<dstd::Result<void>> {
                const auto part = co_await rows.next();
                co_return !part || *part ? dstd::Result<void>{} : part->error();
            };
            if (has_rows) ok(dftu_utils_test::run_here(first()));
            CHECK(had_file == has_rows);
        }
        default_runtime().wait_all();
        CHECK(is_empty(folder));
        CHECK(promised() == before);
    }
}
