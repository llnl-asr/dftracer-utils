// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/ints_series.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/reshape.h>
#include <dftracer/utils/dataframe/internal/rest_column.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <scoped_env.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <algorithm>
#include <barrier>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

constexpr std::size_t KIB = std::size_t{1} << 10;
constexpr std::size_t MIB = std::size_t{1} << 20;
constexpr std::int64_t STEP = 7919;

using Parts = dstd::Vector<DataFrame>;
using Hook = dstd::Function<void(std::int64_t)>;

// Gives each part as one morsel, after a call of the hook with its number.
class HookedParts : public test_types::FramePartsCursor {
   public:
    HookedParts(dstd::SharedPtr<const Parts> parts, Hook hook)
        : FramePartsCursor(std::move(parts)), hook_(std::move(hook)) {}
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (hook_) hook_(at_++);
        co_return co_await FramePartsCursor::next(max_rows);
    }

   private:
    Hook hook_;
    std::int64_t at_ = 0;
};

// Ends with an error in place of the part `failing`, a negative one for never.
class FailingParts : public test_types::FramePartsCursor {
   public:
    FailingParts(dstd::SharedPtr<const Parts> parts, std::int64_t failing)
        : FramePartsCursor(std::move(parts)), left_(failing) {}
    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        if (left_-- == 0)
            co_return common::make_error<"a bad part">(common::ErrorCode::Io);
        co_return co_await FramePartsCursor::next(max_rows);
    }

   private:
    std::int64_t left_;
};

// Makes each morsel when it is asked for and keeps none.
class MadeParts : public Cursor {
   public:
    using Make = dstd::Function<dstd::Optional<DataFrame>(std::int64_t)>;
    explicit MadeParts(Make make) : make_(std::move(make)) {}
    coro::CoroTask<MorselResult> next(std::int64_t) override {
        auto part = make_(at_++);
        if (!part) co_return MorselResult(dstd::nullopt);
        Morsel m;
        m.rows = part->num_rows();
        m.columns = std::move(part->columns);
        co_return MorselResult(std::move(m));
    }

   private:
    Make make_;
    std::int64_t at_ = 0;
};

dstd::SharedPtr<const Parts> shared_parts(Parts parts) {
    return dstd::make_shared<const Parts>(std::move(parts));
}

struct SortPlan {
    dstd::Vector<dstd::String> keys{"key"};
    dstd::Vector<bool> descending{false};
    dstd::Vector<bool> nulls_last{true};
    std::uint64_t budget = 0;
    std::int64_t batch = 1024;
};

using Take = dstd::Function<void(DataFrame)>;

// Sorts `parts` on this thread and hands each block of rows to `take`.
dstd::Result<void> read_sorted(const dstd::SharedPtr<const Parts>& parts,
                               const SortPlan& plan, const Take& take,
                               Hook hook = {}) {
    dstd::Vector<dstd::String> names;
    for (const auto& name : parts->front().names)
        names.emplace_back(name.view());
    auto sorted = lazy_internal::make_sort_merge(
        dstd::make_unique<HookedParts>(parts, std::move(hook)), names,
        plan.keys, plan.descending, plan.budget, plan.nulls_last);
    if (!sorted) return sorted.error();
    while (true) {
        auto pulled = dftu_utils_test::run_here((*sorted)->next(plan.batch));
        if (!pulled) return pulled.error();
        if (!*pulled) return {};
        DataFrame block;
        block.names = parts->front().names;
        block.columns = std::move((**pulled).columns);
        take(std::move(block));
    }
}

// The numbers of the rows, column "row", in the order of the sort.
dstd::Result<dstd::Vector<std::int64_t>> order_of(
    const dstd::SharedPtr<const Parts>& parts, const SortPlan& plan,
    Hook hook = {}) {
    dstd::Vector<std::int64_t> rows;
    // The caps are for the sort, and not for how the vector grows.
    std::int64_t count = 0;
    for (const DataFrame& part : *parts) count += part.num_rows();
    rows.reserve(static_cast<std::size_t>(count));
    auto read = read_sorted(
        parts, plan,
        [&](const DataFrame& block) {
            const Series part = block.column("row").materialize();
            const auto values = part.values<std::int64_t>();
            rows.insert(rows.end(), values.begin(), values.end());
        },
        std::move(hook));
    if (!read) return read.error();
    return rows;
}

// `count` morsels of `rows` rows with a mixed key and the number of the row.
Parts numbered_parts(std::int64_t count, std::int64_t rows) {
    Parts parts;
    for (std::int64_t m = 0; m < count; ++m) {
        dstd::Vector<std::int64_t> key, row;
        for (std::int64_t i = m * rows; i < (m + 1) * rows; ++i) {
            key.push_back(i * STEP % (count * rows));
            row.push_back(i);
        }
        parts.push_back(
            test_types::frame({"key", "row"}, ints(key), ints(row)));
    }
    return parts;
}

}  // namespace

TEST_CASE("two sorts at once share one hard limit") {
    if (memory::config().backend == memory::Backend::System) return;
    constexpr std::int64_t MORSELS = 24;
    constexpr std::int64_t ROWS = 65536;
    const auto parts = shared_parts(numbered_parts(MORSELS, ROWS));
    const SortPlan plan{.batch = 8192};
    heap_base();
    const auto want = dftu_utils_test::ok(order_of(parts, plan));
    const CapGuard cap(cap_with(64 * MIB));
    REQUIRE(dftu_utils_test::ok(order_of(parts, plan)) == want);
    // Both hold as many rows when they ask for more.
    std::barrier<> meet(2);
    dstd::Result<dstd::Vector<std::int64_t>> got[2];
    {
        dstd::Vector<dstd::Thread> threads;
        for (auto& one : got)
            threads.emplace_back([&] {
                one = order_of(parts, plan, [&](std::int64_t at) {
                    if (at <= 4) meet.arrive_and_wait();
                });
            });
        for (dstd::Thread& thread : threads) thread.join();
    }
    for (auto& one : got) CHECK(dftu_utils_test::ok(std::move(one)) == want);
}

TEST_CASE("a key that changes its number type between runs still merges") {
    constexpr std::int64_t ROWS = 4096;
    Parts parts = numbered_parts(8, ROWS);
    for (std::size_t m = 0; m < parts.size(); ++m)
        if (m >= parts.size() / 2)
            parts[m].columns[0] =
                parts[m].columns[0].cast(TypeId::Float64) + 0.5;
    const auto shared = shared_parts(std::move(parts));
    const auto want = dftu_utils_test::ok(order_of(shared, {}));
    const auto got =
        dftu_utils_test::ok(order_of(shared, {.budget = 128 * KIB}));
    CHECK(got == want);
}

namespace {

// The numbers of the rows in the order of `keys`, sorted in memory and spilled.
void check_spilled_order(Parts parts, SortPlan plan) {
    const auto shared = shared_parts(std::move(parts));
    const auto want = dftu_utils_test::ok(order_of(shared, plan));
    const std::uint64_t before = common::spill_bytes().written;
    for (const std::uint64_t budget : {64 * KIB, 256 * KIB}) {
        CAPTURE(budget);
        plan.budget = budget;
        const auto got = dftu_utils_test::ok(order_of(shared, plan));
        REQUIRE(got.size() == want.size());
        const auto wrong = std::ranges::mismatch(got, want).in1 - got.begin();
        CHECK(wrong == static_cast<std::ptrdiff_t>(want.size()));
    }
    CHECK(common::spill_bytes().written > before);
}

}  // namespace

TEST_CASE("integers that meet floats after their run tie as in memory") {
    constexpr std::int64_t EXACT = std::int64_t{1} << 53;
    constexpr std::int64_t ROWS = 4096;
    constexpr std::int64_t MORSELS = 8;
    TypeId type = TypeId::Int64;
    SUBCASE("signed") {}
    SUBCASE("unsigned") { type = TypeId::Uint64; }
    for (const bool is_multi : {false, true})
        for (const bool is_descending : {false, true}) {
            CAPTURE(is_multi);
            CAPTURE(is_descending);
            Parts parts;
            for (std::int64_t m = 0; m < MORSELS; ++m) {
                dstd::Vector<std::int64_t> key, second, row;
                for (std::int64_t i = 0; i < ROWS; ++i) {
                    key.push_back(EXACT + i * STEP % 64);
                    second.push_back(i * STEP % 13);
                    row.push_back(m * ROWS + i);
                }
                Series whole = ints(key).cast(type);
                // The float part comes when the runs before it are on disk.
                parts.push_back(test_types::frame(
                    {"key", "second", "row"},
                    m == MORSELS - 1 ? whole.cast(TypeId::Float64)
                                     : std::move(whole),
                    ints(second), ints(row)));
            }
            SortPlan plan;
            plan.descending = {is_descending};
            if (is_multi) {
                plan.keys.emplace_back("second");
                plan.descending.push_back(false);
                plan.nulls_last.push_back(true);
            }
            check_spilled_order(std::move(parts), plan);
        }
}

TEST_CASE("two integers that are one float order by the second key") {
    constexpr std::int64_t EXACT = std::int64_t{1} << 53;
    constexpr std::int64_t PAIRS = 8192;
    Parts parts = numbered_parts(4, PAIRS);
    for (std::size_t m = 0; m < parts.size(); ++m) {
        dstd::Vector<std::int64_t> key, second;
        for (std::int64_t i = 0; i < PAIRS; ++i) {
            key.push_back(EXACT + (i + 1) % 2);
            second.push_back(i);
        }
        Series whole = ints(key);
        parts[m].columns[0] = m == parts.size() - 1
                                  ? whole.cast(TypeId::Float64)
                                  : std::move(whole);
        parts[m].names.emplace_back("second");
        parts[m].columns.push_back(ints(second));
    }
    check_spilled_order(std::move(parts), {.keys = {"key", "second"},
                                           .descending = {false, false},
                                           .nulls_last = {true, true}});
}

TEST_CASE("a second key that stays an integer orders the ties of a float") {
    constexpr std::int64_t EXACT = std::int64_t{1} << 53;
    constexpr std::int64_t ROWS = 8192;
    SortPlan plan{.keys = {"key", "second"},
                  .descending = {false, false},
                  .nulls_last = {true, true}};
    std::int64_t least = EXACT;
    SUBCASE("that is large too") {}
    SUBCASE("between the same key twice") {
        least = 0;
        plan.keys.emplace_back("key");
        plan.descending.push_back(false);
        plan.nulls_last.push_back(true);
    }
    Parts parts = numbered_parts(4, ROWS);
    for (std::size_t m = 0; m < parts.size(); ++m) {
        dstd::Vector<std::int64_t> key, second;
        // As floats the first keys of all rows are equal.
        for (std::int64_t i = 0; i < ROWS; ++i) {
            const std::int64_t is_late = i < ROWS / 3 ? 0 : 1;
            key.push_back(EXACT + is_late);
            second.push_back(least + 1 - is_late);
        }
        Series whole = ints(key);
        parts[m].columns[0] = m == parts.size() - 1
                                  ? whole.cast(TypeId::Float64)
                                  : std::move(whole);
        parts[m].names.emplace_back("second");
        parts[m].columns.push_back(ints(second));
    }
    check_spilled_order(std::move(parts), std::move(plan));
}

TEST_CASE("text that meets JSON after its run orders as in memory") {
    constexpr std::int64_t ROWS = 4096;
    constexpr std::int64_t MORSELS = 6;
    Parts parts;
    for (std::int64_t m = 0; m < MORSELS; ++m) {
        dstd::Vector<dstd::String> key;
        dstd::Vector<std::int64_t> row;
        for (std::int64_t i = 0; i < ROWS; ++i) {
            // A quote ends the shorter one in JSON, and '!' is before it.
            const std::int64_t mixed = i * STEP % 512;
            key.push_back(mixed % 2 == 0 ? dstd::fmt<"k{}">(mixed / 2)
                                         : dstd::fmt<"k{}!">(mixed / 2));
            if (m == MORSELS - 1) key.back() = dstd::fmt<"\"{}\"">(key.back());
            row.push_back(m * ROWS + i);
        }
        Series text = Series::strings(key);
        parts.push_back(test_types::frame(
            {"key", "row"}, m == MORSELS - 1 ? text.as_json() : text.share(),
            ints(row)));
    }
    check_spilled_order(std::move(parts), {});
}

TEST_CASE("short slices of large dictionaries fit a sort of their rows") {
    if (memory::config().backend == memory::Backend::System) return;
    constexpr std::int64_t ENTRIES = 1 << 20;
    constexpr std::int64_t ROWS = 1000;
    bool is_nested = false;
    SUBCASE("in a column") {}
    SUBCASE("in lists") { is_nested = true; }
    Parts parts = numbered_parts(4, ROWS);
    for (std::size_t m = 0; m < parts.size(); ++m) {
        dstd::Vector<dstd::String> entries;
        for (std::int64_t i = 0; i < ENTRIES; ++i)
            entries.push_back(dstd::fmt<"{} {}">(m, i));
        const dstd::Vector<std::int32_t> codes(ROWS, 7);
        Series labels = dftu_utils_test::ok(
            dictionary_of(Series::flat(TypeId::Int32, codes.data(), ROWS),
                          Series::strings(entries)));
        if (is_nested) {
            dstd::Vector<std::int32_t> offsets(ROWS + 1);
            for (std::size_t i = 0; i < offsets.size(); ++i)
                offsets[i] = static_cast<std::int32_t>(i);
            labels = Series::list(offsets, std::move(labels));
        }
        parts[m].names.emplace_back("label");
        parts[m].columns.push_back(std::move(labels));
    }
    const auto shared = shared_parts(std::move(parts));
    const auto want = dftu_utils_test::ok(order_of(shared, {}));
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { CHECK(dftu_utils_test::ok(order_of(shared, {})) == want); });
    CHECK(peak < 8 * MIB);
}

namespace {

// Runs a sort over `make` and hands `look` what it counts and what is live
// beyond the start, before each morsel that it reads and after each block.
void watch_sort(
    MadeParts::Make make, dstd::Vector<dstd::String> names,
    const SortPlan& plan,
    const dstd::Function<void(std::uint64_t, std::uint64_t)>& look) {
    default_runtime().wait_all();
    const std::size_t before = dftu_utils_test::live();
    Cursor* sort = nullptr;
    const auto see = [&] {
        const std::size_t now = dftu_utils_test::live();
        look(sort->resident_bytes(), now > before ? now - before : 0);
    };
    auto sorted = dftu_utils_test::ok(lazy_internal::make_sort_merge(
        dstd::make_unique<MadeParts>([&](std::int64_t at) {
            see();
            return make(at);
        }),
        std::move(names), plan.keys, plan.descending, plan.budget,
        plan.nulls_last));
    sort = sorted.get();
    while (dftu_utils_test::ok(
        dftu_utils_test::run_here(sorted->next(plan.batch))))
        see();
}

}  // namespace

TEST_CASE("the tail of a cut morsel counts for what it keeps") {
    constexpr std::int64_t SMALL_ROWS = 4096;
    constexpr std::size_t WIDE = 8 * MIB;
    bool is_first = true;
    SUBCASE("the wide row comes first") {}
    SUBCASE("the wide row comes last") { is_first = false; }
    Encoding encoding = Encoding::Flat;
    SUBCASE("flat") {}
    SUBCASE("views") { encoding = Encoding::View; }
    SUBCASE("a dictionary") { encoding = Encoding::Dictionary; }
    CAPTURE(is_first);
    CAPTURE(static_cast<int>(encoding));
    const auto make = [&](std::int64_t at) -> dstd::Optional<DataFrame> {
        if (at >= 4) return dstd::nullopt;
        dstd::Vector<std::int64_t> key;
        dstd::Vector<dstd::String> text;
        for (std::int64_t i = 0; i <= SMALL_ROWS; ++i) {
            const bool is_wide = i == (is_first ? 0 : SMALL_ROWS);
            key.push_back(i * STEP % SMALL_ROWS);
            text.push_back(dstd::String(is_wide ? WIDE : 100, 't'));
        }
        Series column = Series::strings(text);
        if (encoding == Encoding::Dictionary)
            column = column.dictionary_encode();
        if (encoding == Encoding::View) {
            const Series* const two[] = {&column, &column};
            column = dftu_utils_test::ok(concat_columns(two))
                         .slice(0, SMALL_ROWS + 1);
        }
        return test_types::frame({"key", "text"}, ints(key), std::move(column));
    };
    std::uint64_t most_missing = 0;
    std::uint64_t least_live = UINT64_MAX;
    int looks = 0;
    watch_sort(make, {"key", "text"}, {.budget = MIB},
               [&](std::uint64_t counted, std::uint64_t live) {
                   if (++looks == 1) return;
                   most_missing = std::max(most_missing,
                                           live > counted ? live - counted : 0);
                   if (looks <= 5) least_live = std::min(least_live, live);
               });
    CHECK(most_missing < 3 * MIB);
    // A small tail lets go of the wide row before it.
    if (is_first) CHECK(least_live < 4 * MIB);
}

TEST_CASE("a merge lets go of a run that is at its end") {
    // A spill on a network disk is compressed.
    const dftu_utils_test::ScopedEnv raw(common::constants::SPILL_COMPRESS_ENV,
                                         "off");
    constexpr std::int64_t ROWS = 65536;
    constexpr std::int64_t MORSELS = 48;
    const auto make = [&](std::int64_t at) -> dstd::Optional<DataFrame> {
        if (at >= MORSELS) return dstd::nullopt;
        // Each morsel has keys of its own, so the runs end one by one.
        dstd::Vector<std::int64_t> key(ROWS);
        for (std::int64_t i = 0; i < ROWS; ++i)
            key[static_cast<std::size_t>(i)] = at * ROWS + i;
        return test_types::frame({"key", "row"}, ints(key), ints(key));
    };
    const std::uint64_t on_disk = common::spill_bytes().live;
    std::uint64_t most_disk = 0;
    std::uint64_t last_disk = 0;
    std::int64_t looks = 0;
    std::uint64_t most_missing = 0;
    watch_sort(make, {"key", "row"}, {.budget = 8 * MIB, .batch = ROWS / 4},
               [&](std::uint64_t counted, std::uint64_t live) {
                   const std::uint64_t now =
                       common::spill_bytes().live - on_disk;
                   most_disk = std::max(most_disk, now);
                   last_disk = now;
                   ++looks;
                   most_missing = std::max(most_missing,
                                           live > counted ? live - counted : 0);
               });
    REQUIRE(most_disk > 16 * MIB);
    CHECK(last_disk < most_disk / 2);
    CHECK(most_missing < 3 * MIB);
}

TEST_CASE("morsels without rows leave nothing behind") {
    constexpr std::int64_t ROWS = 65536;
    std::int64_t with_rows = 0;
    SUBCASE("alone") {}
    SUBCASE("beside rows") { with_rows = 3; }
    const auto make = [&](std::int64_t at) -> dstd::Optional<DataFrame> {
        if (at >= 64) return dstd::nullopt;
        const dstd::Vector<std::int64_t> values(ROWS, at);
        const DataFrame whole =
            test_types::frame({"key"}, ints(values).cast(TypeId::Uint64));
        return whole.slice(0, at < with_rows ? ROWS : 0);
    };
    std::uint64_t most = 0;
    watch_sort(make, {"key"}, {}, [&](std::uint64_t, std::uint64_t live) {
        most = std::max(most, live);
    });
    CHECK(most < 8 * MIB);
    auto sorted = dftu_utils_test::ok(
        lazy_internal::make_sort_merge(dstd::make_unique<MadeParts>(make),
                                       {"key"}, {"key"}, {false}, 0, {true}));
    const auto block =
        dftu_utils_test::ok(dftu_utils_test::run_here(sorted->next(64)));
    REQUIRE(block);
    CHECK(block->rows == (with_rows == 0 ? 0 : 64));
    CHECK(block->columns[0].type() == TypeId::Uint64);
}

TEST_CASE("a merge that is refused names the bytes that it lacks") {
    if (memory::config().backend == memory::Backend::System) return;
    const auto parts = shared_parts(numbered_parts(16, 65536));
    const ConfigGuard cap(CapGuard::with(cap_with(256 * MIB), 0));
    auto sorted = dftu_utils_test::ok(lazy_internal::make_sort_merge(
        dstd::make_unique<test_types::FramePartsCursor>(parts), {"key", "row"},
        {"key"}, {false}, 8 * MIB, {true}));
    const auto pull = [&] {
        return dftu_utils_test::run_here(sorted->next(512));
    };
    REQUIRE(dftu_utils_test::ok(pull()));
    const ConfigGuard low(CapGuard::with(full_cap(), 0));
    const auto got = pull();
    REQUIRE_FALSE(got);
    const dstd::StringView text = got.error().message();
    CAPTURE(text);
    constexpr dstd::StringView BEFORE = "sort: no memory for ";
    REQUIRE(text.find("to merge a row") != dstd::StringView::npos);
    REQUIRE(text.starts_with(BEFORE));
    // One row takes the picks, the columns and a read of each run.
    CHECK(std::strtoull(text.data() + BEFORE.size(), nullptr, 10) > 4 * KIB);
}

TEST_CASE("a large morsel is cut under a hard limit far below its size") {
    if (memory::config().backend == memory::Backend::System) return;
    constexpr std::int64_t ROWS = 20 * MIB / 16;
    const auto parts = shared_parts(numbered_parts(1, ROWS));
    const CapGuard cap(cap_with(8 * MIB));
    std::int64_t rows = 0;
    dftu_utils_test::ok(
        read_sorted(parts, {.batch = 8192},
                    [&](const DataFrame& block) { rows += block.num_rows(); }));
    CHECK(rows == ROWS);
}

#ifndef _WIN32
TEST_CASE("a sort with few open files merges in small groups") {
    // A spill on a network disk is compressed.
    const dftu_utils_test::ScopedEnv raw(common::constants::SPILL_COMPRESS_ENV,
                                         "off");
    constexpr std::int64_t ROWS = 2048;
    Parts parts = numbered_parts(64, ROWS);
    for (DataFrame& part : parts) {
        const dstd::Vector<dstd::String> text(ROWS, dstd::String(1000, 's'));
        part.names.emplace_back("text");
        part.columns.push_back(Series::strings(text));
    }
    const auto shared = shared_parts(std::move(parts));
    const auto want = dftu_utils_test::ok(order_of(shared, {}));
    const dftu_utils_test::FewFiles few(16);
    const std::uint64_t before = common::spill_bytes().written;
    CHECK(dftu_utils_test::ok(order_of(shared, {.budget = 4 * MIB})) == want);
    // More than one pass over the rows.
    CHECK(common::spill_bytes().written - before > 64 * ROWS * 1000);
}
#endif

TEST_CASE("a row of 8 MiB before many small rows fits a small sort") {
    if (memory::config().backend == memory::Backend::System) return;
    constexpr std::int64_t ROWS = 4096;
    constexpr std::size_t WIDE = 8 * MIB;
    Parts parts = numbered_parts(32, ROWS);
    for (std::size_t m = 0; m < parts.size(); ++m) {
        dstd::Vector<dstd::String> text(ROWS, dstd::String(1000, 's'));
        if (m == 0) text[0] = dstd::String(WIDE, 'w');
        parts[m].names.emplace_back("text");
        parts[m].columns.push_back(Series::strings(text));
    }
    const auto shared = shared_parts(std::move(parts));
    heap_base();
    const auto want = dftu_utils_test::ok(order_of(shared, {}));
    SortPlan plan;
    std::size_t limit = 0;
    SUBCASE("in a budget of one MiB") { plan.budget = MIB; }
    SUBCASE("under a hard limit") { limit = 48 * MIB; }
    SUBCASE("in both") {
        plan.budget = MIB;
        limit = 48 * MIB;
    }
    const ConfigGuard cap(CapGuard::with(limit == 0 ? 0 : cap_with(limit), 0));
    CHECK(dftu_utils_test::ok(order_of(shared, plan)) == want);
}

TEST_CASE("a sort under a hard limit keeps a struct with no fields") {
    // A scan gives one for the fields that no plan column names.
    constexpr std::int64_t ROWS = 100;
    constexpr std::int64_t TAKE = 64;
    dstd::Vector<dstd::String> no_names;
    Parts parts = numbered_parts(1, ROWS);
    parts[0].names.emplace_back("other");
    parts[0].columns.push_back(struct_of_length(no_names, {}, ROWS));
    const CapGuard cap(cap_with(64 * MIB));
    auto sorted = dftu_utils_test::ok(lazy_internal::make_sort_merge(
        dstd::make_unique<test_types::FramePartsCursor>(
            shared_parts(std::move(parts))),
        {"key", "row", "other"}, {"key"}, {false}, 0, {true}));
    for (const std::int64_t rows : {TAKE, ROWS - TAKE}) {
        const auto got =
            dftu_utils_test::ok(dftu_utils_test::run_here(sorted->next(TAKE)));
        REQUIRE(got.has_value());
        REQUIRE(got->columns.size() == 3);
        REQUIRE(got->columns[2].valid());
        CHECK(got->columns[2].length() == rows);
    }
}

TEST_CASE("a sort leaves room for the other steps of its plan") {
    if (memory::config().backend == memory::Backend::System) return;
    constexpr std::int64_t ROWS = std::int64_t{1} << 21;
    dstd::Vector<std::int64_t> key(ROWS);
    for (std::int64_t i = 0; i < ROWS; ++i)
        key[static_cast<std::size_t>(i)] = i * STEP % ROWS;
    const LazyFrame plan = test_types::frame({"key"}, ints(key))
                               .lazy()
                               .filter(col(0) > std::int64_t{100})
                               .sort_by("key");
    const ConfigGuard limits(CapGuard::with(heap_base() + 512 * MIB, 16 * MIB));
    for (const std::uint64_t budget :
         {std::uint64_t{0}, std::uint64_t{64 * MIB}}) {
        CAPTURE(budget);
        const DataFrame got = dftu_utils_test::ok(
            (budget == 0 ? plan : plan.memory_budget(budget)).collect().get());
        CHECK(got.num_rows() == ROWS - 101);
        CHECK(got.columns[0].is_sorted());
    }
}

namespace {

// Six columns of keys with few values each, some null, and the row number, in
// morsels of 1000 rows. The type of "whole" changes with the morsel.
Parts keyed_parts(std::int64_t count) {
    constexpr std::int64_t ROWS = 1000;
    constexpr double NOT_A_NUMBER = std::numeric_limits<double>::quiet_NaN();
    Parts parts;
    for (std::int64_t m = 0; m < count; ++m) {
        dstd::Vector<std::int64_t> whole, row;
        dstd::Vector<double> real;
        dstd::Vector<dstd::String> text;
        dstd::Vector<bool> flag, valid;
        for (std::int64_t i = m * ROWS; i < (m + 1) * ROWS; ++i) {
            const std::int64_t mixed = i * STEP % 1009;
            whole.push_back(mixed % 97 - 40);
            real.push_back(mixed % 11 == 0 ? NOT_A_NUMBER
                           : mixed % 11 == 1
                               ? -0.0
                               : 0.5 * static_cast<double>(mixed % 53 - 11));
            text.push_back(
                mixed % 3 == 0
                    ? dstd::fmt<"k{}">(mixed % 31)
                    : dstd::fmt<"a key past twelve bytes {}">(mixed % 41));
            flag.push_back(mixed % 2 == 0);
            valid.push_back(mixed % 13 != 0);
            row.push_back(i);
        }
        const auto bits = test_types::bits_of(valid);
        const Series words = Series::strings(text);
        const Series wide = test_types::i64s(whole, bits);
        parts.push_back(test_types::frame(
            {"whole", "real", "text", "label", "flag", "row"},
            m % 2 == 0 ? wide.share() : wide.cast(TypeId::Int32),
            test_types::f64s(real, bits), words.share(),
            words.dictionary_encode(), test_types::bool_column(flag),
            ints(row)));
    }
    return parts;
}

// The order of the rows when a stable sort in memory reads them as one frame.
dstd::Vector<std::int64_t> order_in_memory(const Parts& parts,
                                           const SortPlan& plan) {
    Parts all;
    for (const DataFrame& part : parts) {
        all.push_back(part.share());
        all.back().columns[0] = all.back().columns[0].cast(TypeId::Int64);
    }
    const DataFrame whole =
        dftu_utils_test::ok(exec::join_parts_now(std::move(all)));
    const dstd::Vector<std::uint8_t> descending(plan.descending.begin(),
                                                plan.descending.end());
    const dstd::Vector<std::uint8_t> nulls_last(plan.nulls_last.begin(),
                                                plan.nulls_last.end());
    return test_types::ints(
        dftu_utils_test::ok(
            whole.sort_by_multi(plan.keys, descending, nulls_last))
            .column("row"));
}

}  // namespace

TEST_CASE("a sort has the order of one in memory at each budget and limit") {
    const auto parts = shared_parts(keyed_parts(10));
    const std::size_t cap = cap_with(64 * MIB);
    SortPlan plan;
    for (const dstd::StringView key :
         {"whole", "real", "text", "label", "flag"})
        for (const bool is_descending : {false, true})
            for (const bool is_nulls_last : {false, true})
                for (const bool is_multi : {false, true}) {
                    CAPTURE(key);
                    CAPTURE(is_descending);
                    CAPTURE(is_nulls_last);
                    CAPTURE(is_multi);
                    plan.keys = {dstd::String(key)};
                    plan.descending = {is_descending};
                    plan.nulls_last = {is_nulls_last};
                    if (is_multi) {
                        plan.keys.emplace_back(plan.keys[0] == "flag" ? "text"
                                                                      : "flag");
                        plan.keys.emplace_back(plan.keys[0] == "real" ? "whole"
                                                                      : "real");
                        plan.descending = {is_descending, true, false};
                        plan.nulls_last = {is_nulls_last, true, false};
                    }
                    const auto want = order_in_memory(*parts, plan);
                    for (const std::size_t limit : {std::size_t{0}, cap}) {
                        const ConfigGuard limits(CapGuard::with(limit, 0));
                        for (const std::uint64_t budget :
                             {std::uint64_t{0}, std::uint64_t{1},
                              std::uint64_t{64 * KIB}, std::uint64_t{MIB},
                              std::uint64_t{16 * MIB}}) {
                            CAPTURE(limit);
                            CAPTURE(budget);
                            plan.budget = budget;
                            CHECK(dftu_utils_test::ok(order_of(parts, plan)) ==
                                  want);
                        }
                    }
                }
}

TEST_CASE("a hard limit below the budget rules a sort") {
    if (memory::config().backend == memory::Backend::System) return;
    const auto parts = shared_parts(numbered_parts(64, 65536));
    SortPlan plan{.budget = 256 * MIB, .batch = 8192};
    const auto want = dftu_utils_test::ok(order_of(parts, plan));
    const std::uint64_t before = common::spill_bytes().written;
    const CapGuard cap(cap_with(48 * MIB));
    CHECK(dftu_utils_test::ok(order_of(parts, plan)) == want);
    CHECK(common::spill_bytes().written > before);
}

TEST_CASE("sorts of one plan share a budget of one byte") {
    const DataFrame left =
        dftu_utils_test::ok(exec::join_parts_now(numbered_parts(8, 1000)));
    const DataFrame right =
        dftu_utils_test::ok(exec::join_parts_now(numbered_parts(4, 2000)));
    const auto plan = left.lazy()
                          .asof(right.lazy(), "key", {},
                                AsofDirection::Backward, dstd::nullopt)
                          .sort_by("row", true);
    const DataFrame want = dftu_utils_test::ok(plan.collect().get());
    REQUIRE(want.num_rows() == 8000);
    test_types::check_cell_texts(
        dftu_utils_test::ok(plan.memory_budget(1).collect().get()), want);
}

TEST_CASE("a sort feeds a group by and a join under one budget") {
    const DataFrame left =
        dftu_utils_test::ok(exec::join_parts_now(numbered_parts(16, 8192)));
    const DataFrame right =
        dftu_utils_test::ok(exec::join_parts_now(numbered_parts(4, 8192)));
    const LazyFrame sorted = left.lazy().sort_by("key").with_row_index("at");
    LazyFrame plan = sorted;
    SUBCASE("group by") {
        plan = sorted.group_by("key", {GroupAgg{Agg::Sum, "at", "sum"}});
    }
    SUBCASE("join") {
        plan = sorted.join(right.lazy(), {"key"}, JoinHow::Inner);
    }
    plan = plan.sort_by("key");
    const DataFrame want = dftu_utils_test::ok(plan.collect().get());
    REQUIRE(want.num_rows() > 0);
    test_types::check_cell_texts(
        dftu_utils_test::ok(plan.memory_budget(2 * MIB).collect().get()), want);
}

TEST_CASE("a sort that ends early leaves no promise and no file") {
    const auto parts = shared_parts(numbered_parts(32, 4096));
    const auto open = [&](std::int64_t failing) {
        return dftu_utils_test::ok(lazy_internal::make_sort_merge(
            dstd::make_unique<FailingParts>(parts, failing), {"key", "row"},
            {"key"}, {false}, 256 * KIB, {true}));
    };
    const std::size_t reserved = memory::root_pool().reserved();
    const std::uint64_t on_disk = common::spill_bytes().live;
    for (const std::int64_t failing : {0, 1, 9, 31}) {
        CAPTURE(failing);
        auto sorted = open(failing);
        dftu_utils_test::expect_error(
            dftu_utils_test::run_here(sorted->next(64)), common::ErrorCode::Io);
        sorted.reset();
        CHECK(memory::root_pool().reserved() == reserved);
        CHECK(common::spill_bytes().live == on_disk);
    }
    for (const int blocks : {0, 1, 5}) {
        CAPTURE(blocks);
        auto sorted = open(-1);
        for (int i = 0; i < blocks; ++i) {
            const auto got = dftu_utils_test::ok(
                dftu_utils_test::run_here(sorted->next(64)));
            REQUIRE(got.has_value());
            CHECK(common::spill_bytes().live > on_disk);
        }
        sorted.reset();
        CHECK(memory::root_pool().reserved() == reserved);
        CHECK(common::spill_bytes().live == on_disk);
    }
}
