// SPDX-License-Identifier: MIT
// After a refused call, a reader or a writer gives the same error again, or it
// goes on as if the call never came. It never leaves rows out or gives them
// twice.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/op_inputs.h>
#include <dataframe/plan_inputs.h>
#include <dataframe/refuse_steps.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazy/hash_arena.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/plain_blocks.h>
#include <doctest/doctest.h>
#include <sys/mman.h>
#include <task_result.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::op_inputs;

namespace {

/// The plans that plan_inputs.h does not have.
constexpr PlanCase MORE_PLANS[] = {
    {"drop_nans", [](const DataFrame& t) { return t.lazy().drop_nans(); }},
    {"fill_null", [](const DataFrame& t) { return t.lazy().fill_null(1.0); }},
    {"with_row_index",
     [](const DataFrame& t) { return t.lazy().with_row_index("at"); }},
    {"filter_mask",
     [](const DataFrame& t) {
         return t.lazy().filter_mask(most_rows(t.num_rows()));
     }},
    {"filter_after_drop",
     [](const DataFrame& t) {
         return t.lazy().drop_nulls().filter(col(2) > std::int64_t{2});
     }},
    {"is_duplicated",
     [](const DataFrame& t) { return t.lazy().is_duplicated(); }},
    {"null_count", [](const DataFrame& t) { return t.lazy().null_count(); }},
    {"describe",
     [](const DataFrame& t) {
         return t.lazy().select({"id", "k", "few"}).describe();
     }},
    {"pivot",
     [](const DataFrame& t) { return t.lazy().pivot("k", "few", "id"); }},
    {"group_by",
     [](const DataFrame& t) {
         return t.lazy().group_by("k", {{Agg::Sum, "id", "sum"}});
     }},
};

/// What a caller gets that goes on after an error.
struct Calls {
    dstd::Vector<DataFrame> parts;
    dstd::Optional<dstd::Error> first;
    /// Whether a later call gave something else than `first`.
    bool went_on = false;
    /// The text of an error that is not `first`.
    dstd::Optional<dstd::String> other;
};

/// Calls `next()`, a Result of an optional morsel or frame, to the end, or
/// until it gave one error three times.
template <class Next>
Calls call_on(Next next) {
    constexpr int SAME = 3;
    Calls out;
    for (int errors = 0; errors < SAME;) {
        auto got = next();
        if (!got) {
            ++errors;
            if (!out.first)
                out.first = got.error();
            else if (got.error().message() != out.first->message())
                out.other.emplace(got.error().message());
            continue;
        }
        out.went_on = out.first.has_value();
        if (!*got) break;
        if constexpr (requires { (*got)->num_rows(); })
            out.parts.push_back(std::move(**got));
        else
            out.parts.push_back(DataFrame{
                dstd::Vector<dstd::SharedString>((*got)->columns.size()),
                std::move((*got)->columns)});
    }
    return out;
}

enum class Pull { Next, TryNext };

Calls read_on(Cursor& cursor, std::int64_t max_rows, Pull pull = Pull::Next) {
    return call_on([&]() -> MorselResult {
        MorselResult out;
        if (pull == Pull::TryNext && cursor.try_next(max_rows, out)) return out;
        return default_runtime().submit(cursor.next(max_rows)).get();
    });
}

/// Checks a reader whose request was refused against the rows of one with room.
void check_calls(const Calls& got, dstd::Span<const dstd::String> want) {
    CHECK_FALSE(got.other);
    if (got.first) {
        CHECK(got.first->is(dstd::Condition::OutOfMemory));
        if (!got.went_on) return;
    }
    const auto rows = sorted_rows(got.parts);
    CHECK(std::equal(rows.begin(), rows.end(), want.begin(), want.end()));
}

/// Refuses each request of `run()` in turn, which gives the Calls of a reader.
/// With a `spread` above 0 the later ones are ever further apart. Gives the
/// number of readers that had an error.
template <class Run>
int refuse_reads(Run run, int spread = 0) {
    const Calls whole = run();
    REQUIRE_FALSE(whole.first);
    const auto want = sorted_rows(whole.parts);
    int refused = 0;
    for (int nth = 0;; nth += 1 + (spread == 0 ? 0 : nth / spread)) {
        CAPTURE(nth);
        bool was_refused = false;
        const Calls got = [&] {
            const RefuseNth hook(nth);
            Calls out = run();
            was_refused = hook.was_refused();
            return out;
        }();
        refused += got.first ? 1 : 0;
        check_calls(got, want);
        if (!was_refused) return refused;
    }
}

int refuse_plans(dstd::Span<const PlanCase> plans, const Kind& kind,
                 std::uint64_t budget, int spread, Pull pull) {
    constexpr std::int64_t TABLE_ROWS = 600;
    constexpr std::int64_t MORSEL = 101;
    const Input in(kind, TABLE_ROWS);
    int refused = 0;
    for (const PlanCase& each : plans) {
        CAPTURE(each.name);
        const LazyFrame plan = each.make(in.table).memory_budget(budget);
        refused += refuse_reads(
            [&] {
                Calls out;
                {
                    auto cursor = plan.open_cursor();
                    if (cursor)
                        out = read_on(**cursor, MORSEL, pull);
                    else
                        out.first = cursor.error();
                }
                default_runtime().wait_all();
                return out;
            },
            spread);
    }
    return refused;
}

dstd::Vector<Series> column_of(Series c) {
    dstd::Vector<Series> out;
    out.push_back(std::move(c));
    return out;
}

constexpr std::int64_t PART_ROWS = 50;

/// The part number `part` of a column whose rows are all different.
Series numbers_of(std::int64_t part) {
    return test_types::i64s(each_row<std::int64_t>(
        PART_ROWS, [&](std::int64_t i) { return part * PART_ROWS + i; }));
}

}  // namespace

TEST_CASE("each cursor of a plan holds its first error") {
    int refused = 0;
    for (const Pull pull : {Pull::Next, Pull::TryNext}) {
        CAPTURE(static_cast<int>(pull));
        refused +=
            refuse_plans(PLANS, KINDS[2], memory::NO_SPILL_BUDGET, 8, pull);
        refused += refuse_plans(MORE_PLANS, KINDS[2], memory::NO_SPILL_BUDGET,
                                0, pull);
    }
    MESSAGE("refused readers ", refused);
    CHECK(refused > 1000);
}

TEST_CASE("each cursor of a plan that spills holds its first error") {
    int refused = 0;
    for (const dstd::Span<const PlanCase> plans :
         {dstd::Span<const PlanCase>(PLANS),
          dstd::Span<const PlanCase>(MORE_PLANS)}) {
        refused += refuse_plans(plans, KINDS[3], 4096, 8, Pull::Next);
        refused += refuse_plans(plans, KINDS[2], 16384, 8, Pull::Next);
    }
    MESSAGE("refused readers ", refused);
    CHECK(refused > 1000);
}

TEST_CASE("a cursor of one error gives it on each call") {
    lazy_internal::ErrorCursor cursor(dstd::no_memory(7));
    const Calls got = read_on(cursor, 0);
    REQUIRE(got.first);
    CHECK_FALSE(got.went_on);
    CHECK_FALSE(got.other);
}

TEST_CASE("an error of a grown container gets the name of its step") {
    class Growing : public lazy_internal::EndingCursor {
        coro::CoroTask<MorselResult> pull(std::int64_t) override {
            co_return dstd::Error(dstd::Condition::OutOfMemory,
                                  "cannot allocate 7 bytes");
        }
        void close() override {}
        dstd::StringView step_name() const override { return "grow"; }
    } cursor;
    const Calls got = read_on(cursor, 0);
    REQUIRE(got.first);
    CHECK(got.first->message() == "grow: cannot allocate 7 bytes");
}

TEST_CASE("a refused read of a spool can be called again") {
    constexpr std::int64_t PARTS = 4;
    enum class Order { Forward, Blocks, Pieces };
    for (const std::uint64_t budget : {std::uint64_t{0}, std::uint64_t{600}}) {
        for (const Order order :
             {Order::Forward, Order::Blocks, Order::Pieces}) {
            CAPTURE(budget);
            CAPTURE(static_cast<int>(order));
            spill::Spool spool(budget);
            for (std::int64_t p = 0; p < PARTS; ++p)
                dftu_utils_test::ok(
                    spool.add(column_of(numbers_of(p)), PART_ROWS));
            const auto run = [&] {
                using Reverse = spill::Spool::Reverse;
                auto reader = order == Order::Forward ? spool.reader()
                              : order == Order::Blocks
                                  ? spool.reverse_reader(Reverse::Blocks)
                                  : spool.reverse_reader(Reverse::Pieces);
                Calls out;
                if (reader)
                    out = read_on(**reader, 0);
                else
                    out.first = reader.error();
                return out;
            };
            CHECK(refuse_reads(run) > 0);
        }
    }
}

TEST_CASE("a refused write of a run can be called again") {
    constexpr std::int64_t PARTS = 3;
    int refused = 0;
    for (int nth = 0;; ++nth) {
        CAPTURE(nth);
        bool was_refused = false;
        auto writer = dftu_utils_test::ok(spill::Writer::create());
        for (std::int64_t p = 0; p < PARTS; ++p) {
            dstd::Vector<Series> part = column_of(numbers_of(p));
            part.push_back(KINDS[2].make(PART_ROWS));
            const auto write = [&] { return writer.write(part, PART_ROWS); };
            const std::uint64_t bytes = writer.bytes();
            const auto put = [&] {
                const RefuseNth hook(nth);
                auto out = write();
                was_refused |= hook.was_refused();
                return out;
            }();
            if (put) continue;
            ++refused;
            CHECK(put.error().is(dstd::Condition::OutOfMemory));
            CHECK(writer.bytes() == bytes);
            CHECK(writer.morsel_count() == static_cast<std::uint64_t>(p));
            dftu_utils_test::ok(write());
        }
        dftu_utils_test::ok(writer.close());
        CHECK(writer.morsel_count() == PARTS);
        const auto reader =
            dftu_utils_test::ok(spill::Reader::open(writer.file()));
        const Calls got = read_on(*reader, 0);
        CHECK_FALSE(got.first);
        REQUIRE(got.parts.size() == PARTS);
        for (std::int64_t p = 0; p < PARTS; ++p) {
            dstd::String rows;
            dstd::String want;
            append_rows(rows, got.parts[static_cast<std::size_t>(p)]);
            append_rows(want, numbers_of(p));
            append_rows(want, KINDS[2].make(PART_ROWS));
            CHECK(rows == want);
        }
        if (!was_refused) break;
    }
    CHECK(refused > 0);
}

TEST_CASE("a reader of an aggregate run holds its first error") {
    constexpr std::int64_t GROUPS = 3;
    constexpr int TIMES = 3;
    const Series keys = ints(GROUPS);
    const Series* const columns[] = {&keys};
    AggStatePtr state = agg_new({AggSpec{AggOp::Count, -1, "n"}});
    dftu_utils_test::ok(agg_accumulate(*state, columns, columns));
    const dstd::SharedPtr<common::SpillFile> file =
        dstd::to_shared_ptr(dftu_utils_test::ok(common::SpillFile::create()));
    spill::AggRun run =
        dftu_utils_test::ok(spill::write_agg_run(*state, *file));
    // The last group is cut.
    --run.end;
    const auto reader = dftu_utils_test::ok(spill::AggRunReader::open(
        dftu_utils_test::ok(common::SpillFile::Reader::open(file)), run,
        std::size_t{0}));
    dftu_utils_test::ok(reader->advance());
    const auto first = reader->advance();
    REQUIRE_FALSE(first);
    for (int i = 0; i < TIMES; ++i) {
        const auto again = reader->advance();
        REQUIRE_FALSE(again);
        CHECK(again.error().message() == first.error().message());
    }
}

TEST_CASE("a spool holds the error of a refused add") {
    constexpr std::int64_t PARTS = 4;
    // In memory at first, on disk at once, and in a file of many spools, with
    // and without morsels that wait.
    enum class Kept { Memory, Disk, Shared, Waiting };
    for (const Kept kept :
         {Kept::Memory, Kept::Disk, Kept::Shared, Kept::Waiting}) {
        CAPTURE(static_cast<int>(kept));
        int refused = 0;
        for (int nth = 0;; ++nth) {
            CAPTURE(nth);
            auto spool =
                kept == Kept::Memory ? dstd::make_unique<spill::Spool>(600)
                : kept == Kept::Disk
                    ? dstd::make_unique<spill::Spool>(0)
                    : dstd::make_unique<spill::Spool>(
                          0, dstd::make_shared<spill::RunFiles>(
                                 1, 0, kept == Kept::Shared ? 0 : 16384));
            dstd::Vector<dstd::Vector<Series>> parts;
            for (std::int64_t p = 0; p < PARTS; ++p)
                parts.push_back(column_of(numbers_of(p)));
            dstd::Optional<dstd::Error> first;
            std::int64_t added = 0;
            bool was_refused = false;
            {
                // A write tries again in smaller pieces, so all of them are
                // refused. There is room again after the first error.
                dstd::Optional<RefuseNth> hook;
                hook.emplace(nth, RefuseNth::Which::AndLater);
                for (auto& part : parts) {
                    const auto put = spool->add(std::move(part), PART_ROWS);
                    if (put) {
                        CHECK_FALSE(first);
                        ++added;
                    } else if (first) {
                        CHECK(put.error().message() == first->message());
                    } else {
                        first = put.error();
                        was_refused = true;
                        hook.reset();
                    }
                }
            }
            CHECK(spool->rows() == added * PART_ROWS);
            CHECK(spool->total_bytes() ==
                  static_cast<std::uint64_t>(added * PART_ROWS) *
                      sizeof(std::int64_t));
            const auto reader = spool->reader();
            REQUIRE(reader.has_value() == !first);
            if (first) {
                ++refused;
                CHECK(first->is(dstd::Condition::OutOfMemory));
                CHECK(reader.error().message() == first->message());
                const auto moved = spool->spill();
                REQUIRE_FALSE(moved);
                CHECK(moved.error().message() == first->message());
            }
            if (!was_refused) break;
        }
        CHECK(refused > 0);
    }
}

TEST_CASE("a spilled join holds the error of a refused add") {
    constexpr std::int64_t N = 300;
    const DataFrame table = table_of(ints(N));
    DataFrame right;
    for (const std::size_t c : {std::size_t{0}, std::size_t{5}}) {
        right.names.push_back(table.names[c]);
        right.columns.push_back(table.columns[c].share());
    }
    // The caller puts a refused frame in again, or goes on with the next one.
    int times = 1;
    const auto run = [&] {
        auto join = dftu_utils_test::ok(GraceJoin::make(
            dstd::to_strings(table.names), dstd::to_strings(right.names),
            {"id"}, {"id"}, JoinHow::Left, "_r", 4096));
        bool has_failed = false;
        const auto put = [&](auto add) {
            for (int i = 0; i < times; ++i) {
                const bool is_added = add();
                CHECK_FALSE((has_failed && is_added));
                if (is_added) break;
                has_failed = true;
            }
        };
        put([&] { return join->add_right(right).has_value(); });
        put([&] { return join->add_left(table).has_value(); });
        if (has_failed) CHECK_FALSE(join->write_waiting());
        dstd::Vector<Series> templates;
        for (const Series& c : table.columns) templates.push_back(c.share());
        join->start(std::move(templates));
        return call_on([&] {
            return default_runtime().submit(join->next(PART_ROWS)).get();
        });
    };
    CHECK(refuse_reads(run, 32) > 0);
    times = 3;
    CHECK(refuse_reads(run, 32) > 0);
}

TEST_CASE("the short keys after a long text key take no plain block") {
    constexpr std::size_t TEXT = std::size_t{4} << 20;
    constexpr int SHORT_KEYS = 20;
    for (const bool is_null : {false, true}) {
        CAPTURE(is_null);
        dstd::Vector<dstd::String> names{"text"};
        DataFrame rows;
        rows.columns.push_back(Series::strings(
            dstd::Vector<dstd::String>{dstd::String(TEXT, 'x')}));
        for (int c = 0; c < SHORT_KEYS; ++c) {
            names.push_back(dstd::fmt<"k{}">(c));
            rows.columns.push_back(is_null ? Series::nulls(TypeId::Int64, 1)
                                           : ints(1));
        }
        rows.names = dstd::make_shared_strings(names);
        const auto join = dftu_utils_test::ok(GraceJoin::make(
            names, names, names, names, JoinHow::Inner, "_r", 1 << 20, true));
        memory::detail::PlainBlocks blocks;
        dftu_utils_test::ok(join->add_right(rows));
        blocks.stop();
        // dstd::try_reserve() asks the heap first. The text key itself goes
        // through it, so no name at all means that the linker kept none (ELF
        // with hidden names), and then a site says nothing.
        bool has_names = false;
        for (const memory::detail::PlainSite& s : blocks.sites())
            has_names = has_names || is_within(s, "try_reserve");
        if (!has_names) {
            MESSAGE("no function names in this build: not checked");
            continue;
        }
        for (const memory::detail::PlainSite& s : blocks.sites())
            if (s.largest >= TEXT && !is_within(s, "try_reserve"))
                FAIL_CHECK(memory::detail::describe(s));
    }
}

TEST_CASE("a key past the length of a record is refused") {
    constexpr std::size_t LONG = std::size_t{1} << 32;
    // Pages that nobody writes take no memory.
    void* const pages = ::mmap(nullptr, LONG, PROT_READ,
                               MAP_PRIVATE | MAP_ANON | MAP_NORESERVE, -1, 0);
    REQUIRE(pages != MAP_FAILED);
    {
        lazy_internal::HashArena keys;
        const dstd::StringView key(static_cast<const char*>(pages), LONG);
        CHECK(keys.insert(7, key) == keys.REFUSED);
        CHECK(keys.size() == 0);
        CHECK(keys.find(7, key) < 0);
        const dstd::StringView start = key.substr(0, 3);
        CHECK(keys.insert(7, start) == keys.NEW);
        CHECK(keys.find(7, key) < 0);
    }
    ::munmap(pages, LONG);
}
