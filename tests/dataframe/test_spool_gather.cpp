// SPDX-License-Identifier: MIT
// Small morsels of the parts of a split go to disk together, and a spilled join
// writes each row as few times as its budget allows.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/frame_values.h>
#include <dataframe/hooked_source.h>
#include <dataframe/morsel_stream.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/grace_join.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/kernels/dictionary.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/file_probe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/block.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <numeric>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

constexpr std::uint64_t KIB = 1024;
constexpr std::uint64_t MIB = KIB * KIB;

LazyFrame scan_of(std::int64_t rows, std::int64_t rows_per_morsel,
                  std::initializer_list<dstd::StringView> names,
                  test_types::HookedSource::Cell cell) {
    return LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
        rows / rows_per_morsel, rows_per_morsel, names, cell,
        [](std::int64_t) {}));
}

std::uint64_t writes_of(const LazyFrame& plan) {
    const std::uint64_t before = spill::g_spill_write_count.load();
    test_types::morsels(plan);
    return spill::g_spill_write_count.load() - before;
}

dstd::Vector<dstd::Vector<dstd::String>> ordered_cells(const LazyFrame& plan) {
    const DataFrame out = test_types::run(plan.collect());
    dstd::Vector<dstd::Vector<dstd::String>> cells;
    for (const Series& c : out.columns) cells.push_back(cell_texts(c));
    return cells;
}

Series ints_from(std::int64_t from, std::int64_t rows) {
    dstd::Vector<std::int64_t> v;
    for (std::int64_t i = 0; i < rows; ++i) v.push_back(from + i);
    return test_types::i64s(std::move(v));
}

dstd::Vector<Series> column_of(Series c) {
    dstd::Vector<Series> out;
    out.push_back(std::move(c));
    return out;
}

dstd::SharedPtr<spill::Dir> make_dir() {
    return dftu_utils_test::ok(spill::Dir::create());
}

// A spool of WAITING_MORSELS morsels of WAITING_ROWS rows, which all wait.
constexpr std::int64_t WAITING_ROWS = 2048;
constexpr std::int64_t WAITING_MORSELS = 6;
dstd::UniquePtr<spill::Spool> spool_that_waits() {
    const auto real = spill::g_spool_write_bytes.exchange(1 * MIB);
    auto parts = spill::make_part_spools(make_dir(), 1, 64 * MIB);
    spill::g_spool_write_bytes = real;
    for (std::int64_t m = 0; m < WAITING_MORSELS; ++m)
        dftu_utils_test::ok(
            parts[0]->add(column_of(ints_from(m * WAITING_ROWS, WAITING_ROWS)),
                          WAITING_ROWS));
    memory::detail::trim(memory::detail::Mode::All);
    return std::move(parts[0]);
}

// The hard cap that leaves `run` steps of room for one more allocation.
std::size_t cap_of_run(int run) {
    constexpr std::size_t STEP = 32 * KIB;
    return cap_for(memory::detail::backed_total() +
                   static_cast<std::size_t>(run) * STEP);
}

Series one_yes() {
    const std::uint8_t yes = 1;
    return Series::flat(TypeId::Bool, &yes, 1);
}

// The same rows in buffers of their own.
Series copy(const Series& c) {
    dstd::Vector<std::int64_t> rows(static_cast<std::size_t>(c.length()));
    std::iota(rows.begin(), rows.end(), std::int64_t{0});
    return c.take(rows);
}

// The most memory that `work` adds at the points where it calls its argument.
template <class Work>
std::size_t most_backed(const Work& work) {
    memory::detail::trim(memory::detail::Mode::All);
    const std::size_t before = memory::detail::backed_total();
    std::size_t most = before;
    const CapGuard cap(cap_for(before + 16 * MIB));
    work([&] { most = std::max(most, memory::detail::backed_total()); });
    return most - before;
}

// The cells of the first column of each morsel that `cursor` gives.
dstd::Result<dstd::Vector<dstd::Vector<dstd::String>>> drain(Cursor& cursor) {
    dstd::Vector<dstd::Vector<dstd::String>> out;
    for (;;) {
        auto next = default_runtime().submit(cursor.next(0)).get();
        if (!next) return next.error();
        if (!*next) return out;
        out.push_back(cell_texts((**next).columns[0]));
    }
}

dstd::Vector<dstd::String> flat(
    dstd::Span<const dstd::Vector<dstd::String>> pieces) {
    dstd::Vector<dstd::String> out;
    for (const auto& piece : pieces)
        out.insert(out.end(), piece.begin(), piece.end());
    return out;
}

}  // namespace

TEST_SUITE("spool gather") {
    TEST_CASE("small morsels of a part wait and keep their order") {
        constexpr std::uint64_t BUDGET = 256 * KIB;
        constexpr std::size_t PARTS = 4;
        // An eighth of the budget for all parts.
        constexpr std::uint64_t WRITE_BYTES = BUDGET / 8 / PARTS;
        constexpr std::int64_t ROWS = 100;
        constexpr std::int64_t MORSELS = 50;
        const auto dir = make_dir();
        const auto parts = spill::make_part_spools(dir, PARTS, BUDGET);
        const std::uint64_t before = spill::g_spill_write_count.load();
        std::uint64_t most = 0;
        for (std::int64_t m = 0; m < MORSELS; ++m)
            for (const auto& part : parts) {
                dftu_utils_test::ok(
                    part->add(column_of(ints_from(m * ROWS, ROWS)), ROWS));
                std::uint64_t held = 0;
                for (const auto& p : parts) held += p->memory_bytes();
                most = std::max(most, held);
            }
        CHECK(most > WRITE_BYTES);
        CHECK(most <= BUDGET / 8);
        const auto want = cell_texts(ints_from(0, MORSELS * ROWS));
        const auto reversed = [](dstd::Vector<dstd::Vector<dstd::String>> v) {
            std::reverse(v.begin(), v.end());
            return flat(v);
        };
        for (const auto& part : parts) {
            const auto forward = dftu_utils_test::ok(part->reader());
            const auto pieces = dftu_utils_test::ok(drain(*forward));
            CHECK(flat(pieces) == want);
            // The room also holds the objects of the morsels, so the values
            // of a write fill half of it at least.
            CHECK(pieces.size() <=
                  MORSELS * ROWS * sizeof(ROWS) / (WRITE_BYTES / 2) + 1);
            const auto backward = dftu_utils_test::ok(
                part->reverse_reader(spill::Spool::Reverse::Pieces));
            CHECK(reversed(dftu_utils_test::ok(drain(*backward))) == want);
            CHECK(part->memory_bytes() == 0);
        }
        CHECK(spill::g_spill_write_count.load() - before <=
              PARTS * (MORSELS * ROWS * sizeof(ROWS) / (WRITE_BYTES / 2) + 1));
    }

    TEST_CASE("a large morsel and one of another type keep the order") {
        const auto dir = make_dir();
        const auto parts = spill::make_part_spools(dir, 1, 8 * MIB);
        spill::Spool& part = *parts.front();
        constexpr std::int64_t SMALL = 10;
        constexpr std::int64_t LARGE = 64 * 1024 / 8;
        dstd::Vector<dstd::String> want;
        const auto add = [&](Series c) {
            const auto cells = cell_texts(c);
            want.insert(want.end(), cells.begin(), cells.end());
            const std::int64_t rows = c.length();
            dftu_utils_test::ok(part.add(column_of(std::move(c)), rows));
        };
        const std::uint64_t before = spill::g_spill_write_count.load();
        const auto writes = [&] {
            return spill::g_spill_write_count.load() - before;
        };
        add(ints_from(0, SMALL));
        add(ints_from(SMALL, SMALL));
        CHECK(writes() == 0);
        add(ints_from(2 * SMALL, LARGE));
        CHECK(writes() == 2);
        CHECK(part.memory_bytes() == 0);
        const dstd::Vector<dstd::String> words{"a", "", "<null>"};
        const std::uint8_t valid = 0b101;
        add(test_types::i64s({7, 8, 9}, {valid}));
        add(Series::strings(words));
        CHECK(writes() == 3);
        add(Series::strings(words));
        // Encoded text is written as it comes.
        const dstd::Vector<std::int32_t> codes{1, 0, 1};
        add(dictionary_from_codes(codes, Series::strings(words), nullptr));
        CHECK(writes() == 5);
        add(ints_from(0, SMALL));
        const auto reader = dftu_utils_test::ok(part.reader());
        CHECK(writes() == 6);
        CHECK(flat(dftu_utils_test::ok(drain(*reader))) == want);
    }

    TEST_CASE("morsels of one row wait within the budget") {
        constexpr std::uint64_t BUDGET = 2 * MIB;
        constexpr std::size_t PARTS = 4;
        constexpr std::int64_t MORSELS = 60'000;
        const auto dir = make_dir();
        const auto parts = spill::make_part_spools(dir, PARTS, BUDGET);
        const Series one = one_yes();
        const Series none = one.take(dstd::Vector<std::int64_t>{});
        CHECK(most_backed([&](const auto& note) {
                  for (std::int64_t m = 0; m < MORSELS; ++m) {
                      // Every third morsel has no row, so no value either.
                      const bool is_empty = m % 3 == 0;
                      dftu_utils_test::ok(
                          parts[static_cast<std::size_t>(m) % PARTS]->add(
                              column_of(copy(is_empty ? none : one)),
                              is_empty ? 0 : 1));
                      note();
                  }
              }) < 2 * BUDGET);
        std::size_t rows = 0;
        const dstd::String yes_text = cell_texts(one).front();
        for (const auto& part : parts) {
            const auto reader = dftu_utils_test::ok(part->reader());
            const auto cells = flat(dftu_utils_test::ok(drain(*reader)));
            rows += cells.size();
            CHECK(std::ranges::all_of(cells, [&](dstd::StringView cell) {
                return cell == yes_text;
            }));
        }
        CHECK(rows == MORSELS - MORSELS / 3);
    }

    TEST_CASE("many spools filled in turn keep to the budget") {
        constexpr std::uint64_t BUDGET = 2 * MIB;
        constexpr std::size_t PARTS = 128;
        constexpr std::int64_t MORSELS = 500;
        const auto parts = spill::make_part_spools(make_dir(), PARTS, BUDGET);
        const Series one = one_yes();
        CHECK(most_backed([&](const auto& note) {
                  for (const auto& part : parts)
                      for (std::int64_t m = 0; m < MORSELS; ++m) {
                          dftu_utils_test::ok(
                              part->add(column_of(copy(one)), 1));
                          note();
                      }
              }) < BUDGET);
    }

    TEST_CASE("morsels of no row do not stay in memory") {
        constexpr std::uint64_t BUDGET = 2 * MIB;
        constexpr std::int64_t MORSELS = 20'000;
        const Series none = one_yes().take(dstd::Vector<std::int64_t>{});
        const auto dir = make_dir();
        dstd::UniquePtr<spill::Spool> part;
        SUBCASE("of a spool with no memory") {
            part = std::move(spill::make_part_spools(dir, 1, BUDGET).front());
        }
        SUBCASE("of a spool that keeps its first morsel") {
            part = dstd::make_unique<spill::Spool>(
                std::uint64_t{0},
                dstd::make_shared<spill::RunFiles>(
                    dir, std::size_t{1},
                    std::numeric_limits<std::uint64_t>::max(), BUDGET));
        }
        CHECK(most_backed([&](const auto& note) {
                  for (std::int64_t m = 0; m < MORSELS; ++m) {
                      dftu_utils_test::ok(part->add(column_of(copy(none)), 0));
                      note();
                  }
              }) < BUDGET);
        dftu_utils_test::ok(part->add(column_of(one_yes()), 1));
        const auto reader = dftu_utils_test::ok(part->reader());
        CHECK(flat(dftu_utils_test::ok(drain(*reader))) ==
              cell_texts(one_yes()));
    }

    TEST_CASE("the joins of tiny morsels copy each row a few times") {
        constexpr std::uint64_t BUDGET = 2 * MIB;
        // A join takes a piece again for a sixteenth of its rows or more.
        constexpr std::int64_t MOST_COPIES = 32;
        for (const std::size_t columns : {std::size_t{10}, std::size_t{100}})
            for (const std::int64_t morsels : {5'000, 10'000, 20'000}) {
                CAPTURE(columns);
                CAPTURE(morsels);
                const auto parts =
                    spill::make_part_spools(make_dir(), 1, BUDGET);
                const Series one = one_yes();
                const std::uint64_t before = spill::g_spool_joined_rows.load();
                const std::uint64_t writes = spill::g_spill_write_count.load();
                for (std::int64_t m = 0; m < morsels; ++m) {
                    dstd::Vector<Series> row;
                    for (std::size_t c = 0; c < columns; ++c)
                        row.push_back(copy(one));
                    dftu_utils_test::ok(parts[0]->add(std::move(row), 1));
                }
                CHECK(spill::g_spool_joined_rows.load() - before <
                      static_cast<std::uint64_t>(morsels * MOST_COPIES));
                CHECK(spill::g_spill_write_count.load() - writes <
                      static_cast<std::uint64_t>(morsels / 100));
            }
    }

    TEST_CASE("morsels of no row do not copy the rows before them again") {
        const auto parts = spill::make_part_spools(make_dir(), 1, 16 * KIB);
        const Series none = one_yes().take(dstd::Vector<std::int64_t>{});
        const std::uint64_t before = spill::g_spool_joined_rows.load();
        dftu_utils_test::ok(parts[0]->add(column_of(one_yes()), 1));
        for (int m = 0; m < 60'000; ++m)
            dftu_utils_test::ok(parts[0]->add(column_of(copy(none)), 0));
        CHECK(spill::g_spool_joined_rows.load() - before < 100);
    }

    TEST_CASE("very many tiny morsels are written with little room") {
        constexpr std::int64_t MORSELS = 200'000;
        const auto real = spill::g_spool_write_bytes.exchange(1 * MIB);
        const auto restore =
            dstd::defer([real] { spill::g_spool_write_bytes = real; });
        // All of them fit in the room for waiting morsels.
        const auto parts = spill::make_part_spools(make_dir(), 1, 2048 * MIB);
        const Series one = one_yes();
        for (std::int64_t m = 0; m < MORSELS; ++m)
            dftu_utils_test::ok(parts[0]->add(column_of(copy(one)), 1));
        memory::detail::trim(memory::detail::Mode::All);
        const auto reader = [&] {
            // Not cap_for(): only 1 MiB is left for memory that is not asked.
            const CapGuard cap(memory::detail::backed_total() + MIB);
            return parts[0]->reader();
        }();
        if (!reader)
            dftu_utils_test::expect_condition(reader,
                                              dstd::Condition::OutOfMemory);
    }

    TEST_CASE("the names of waiting columns count") {
        constexpr std::uint64_t BUDGET = 2 * MIB;
        const auto parts = spill::make_part_spools(make_dir(), 1, BUDGET);
        const dstd::String name(16 * KIB, 'n');
        CHECK(most_backed([&](const auto& note) {
                  for (int m = 0; m < 400; ++m) {
                      Series c = copy(one_yes());
                      c.handle()->name = dstd::SharedString{name};
                      dftu_utils_test::ok(
                          parts[0]->add(column_of(std::move(c)), 1));
                      note();
                  }
              }) < BUDGET);
    }

    TEST_CASE("a join with no part has nothing to write") {
        const auto join = dftu_utils_test::ok(
            GraceJoin::make({"k", "l"}, {"k", "r"}, {"k"}, {"k"}, JoinHow::Left,
                            "_r", 2 * MIB));
        const CapGuard cap(cap_of_run(1024));
        dftu_utils_test::ok(join->write_waiting());
        const DataFrame none =
            test_types::frame({"k", "r"}, ints_from(0, 0), ints_from(0, 0));
        dftu_utils_test::ok(join->add_right(none));
        dftu_utils_test::ok(join->write_waiting());
        const DataFrame left =
            test_types::frame({"k", "l"}, ints_from(0, 9), ints_from(0, 9));
        dftu_utils_test::ok(join->add_left(left));
        dstd::Vector<Series> templates;
        for (const Series& c : left.columns) templates.push_back(c.share());
        join->start(std::move(templates));
        CHECK(join->waiting_bytes() == 0);
        dftu_utils_test::ok(join->write_waiting());
        std::int64_t rows = 0;
        for (;;) {
            const auto out = dftu_utils_test::ok(
                default_runtime().submit(join->next(0)).get());
            if (!out) break;
            rows += out->num_rows();
        }
        CHECK(rows == left.num_rows());
    }

    TEST_CASE("only owned flat morsels of the same columns wait") {
        const auto dir = make_dir();
        const auto parts = spill::make_part_spools(dir, 1, 8 * MIB);
        spill::Spool& part = *parts.front();
        const std::uint64_t before = spill::g_spill_write_count.load();
        const auto writes = [&] {
            return spill::g_spill_write_count.load() - before;
        };
        const auto add = [&](Series c) {
            const std::int64_t rows = c.length();
            dftu_utils_test::ok(part.add(column_of(std::move(c)), rows));
        };
        SUBCASE("a slice of a large text column holds all of it") {
            const Series text = Series::strings(
                dstd::Vector<dstd::String>(100, dstd::String(4096, 'x')));
            for (std::int64_t r = 0; r < 100; ++r) add(text.slice(r, 1));
            CHECK(part.memory_bytes() == 0);
            CHECK(writes() == 100);
        }
        SUBCASE("a lent buffer is read when it is added") {
            dstd::Vector<std::int64_t> values{1, 2, 3};
            const std::uint8_t valid = 0b111;
            add(Series::from_borrowed(TypeId::Int64, values.data(), 3));
            const auto text = cell_texts(ints_from(1, 3));
            values = {7, 8, 9};
            // Of owned values, but with a lent bitmap.
            Series c = ints_from(4, 3);
            c.handle()->validity =
                borrow_buffer(&valid, 1, nullptr, memory::Block::Kind::Lent);
            add(std::move(c));
            CHECK(part.memory_bytes() == 0);
            CHECK(writes() == 2);
            const auto reader = dftu_utils_test::ok(part.reader());
            const auto pieces = dftu_utils_test::ok(drain(*reader));
            CHECK(pieces.front() == text);
        }
        SUBCASE("a column with an index holds the buffers of the index") {
            const dstd::Vector<std::int64_t> labels{1, 2, 3};
            const dstd::Vector<Series> levels = column_of(
                Series::from_borrowed(TypeId::Int64, labels.data(), 3));
            const dstd::Vector<dstd::StringView> names{"i"};
            add(ints_from(0, 3).with_index(names, levels));
            CHECK(part.memory_bytes() == 0);
            CHECK(writes() == 1);
        }
        SUBCASE("a nested column") {
            const auto fields = [] { return column_of(ints_from(0, 2)); };
            const dstd::Vector<dstd::String> names{"a"};
            add(Series::structs(names, fields()));
            CHECK(part.memory_bytes() == 0);
            CHECK(writes() == 1);
        }
        SUBCASE("columns of other names") {
            for (const char* const name : {"a", "a", "b"}) {
                Series c = ints_from(0, 2);
                c.handle()->name = dstd::SharedString{name};
                add(std::move(c));
            }
            CHECK(writes() == 1);
            const auto reader = dftu_utils_test::ok(part.reader());
            CHECK(dftu_utils_test::ok(drain(*reader)).size() == 2);
        }
    }

    TEST_CASE("a write that fails on the way keeps the count of what waits") {
        int partly = 0;
        for (int run = 0; run < 8; ++run) {
            CAPTURE(run);
            const auto part = spool_that_waits();
            const std::uint64_t all = part->memory_bytes();
            const std::uint64_t one = all / WAITING_MORSELS;
            {
                // The disk takes about half of the morsels.
                const CapGuard cap(cap_of_run(run));
                dstd::detail::set_disk_room(WAITING_MORSELS * WAITING_ROWS * 8 /
                                            2);
                const auto restore =
                    dstd::defer([] { dstd::detail::set_disk_room(-1); });
                CHECK_FALSE(part->reader().has_value());
            }
            const std::uint64_t left = part->memory_bytes();
            CHECK(left > 0);
            if (left > all - one) continue;  // none went, or all as one
            ++partly;
            CHECK(left % one == 0);
        }
        CHECK(partly > 0);
    }

    TEST_CASE("blocks of a spool that gathers end the process" *
              doctest::skip()) {
        fresh_process::announce_abort();
        const auto parts = spill::make_part_spools(make_dir(), 1, MIB);
        (void)parts.front()->reverse_reader();
    }

    TEST_CASE("a spool that gathers has no blocks to read backwards") {
        CHECK(
            fresh_process::run("blocks of a spool that gathers end the process")
                .aborted_with("spool: blocks that were written together"));
        // No spools at all is no division by zero.
        CHECK(spill::make_part_spools(make_dir(), 0, MIB).empty());
    }

    TEST_CASE("a joined copy that finds no room leaves the morsels apart") {
        constexpr int RUNS = 13;
        const auto want =
            cell_texts(ints_from(0, WAITING_MORSELS * WAITING_ROWS));
        int apart = 0;
        for (int run = 0; run < RUNS; ++run) {
            CAPTURE(run);
            const auto part = spool_that_waits();
            dstd::Result<dstd::UniquePtr<Cursor>> reader = [&] {
                const CapGuard cap(cap_of_run(run));
                return part->reader();
            }();
            if (!reader) {
                dftu_utils_test::expect_condition(reader,
                                                  dstd::Condition::OutOfMemory);
                // The same rows go to disk once there is room.
                reader = part->reader();
            }
            const auto cursor = dftu_utils_test::ok(std::move(reader));
            const auto pieces = dftu_utils_test::ok(drain(*cursor));
            CHECK(flat(pieces) == want);
            // No half of the joined rows has the length of a morsel.
            apart += std::ranges::any_of(pieces, [](const auto& piece) {
                return piece.size() == static_cast<std::size_t>(WAITING_ROWS);
            });
        }
        CHECK(apart > 0);
        CHECK(apart < RUNS);
    }

    TEST_CASE("a spilled join of small morsels writes few pieces") {
        // Under this budget a side of a part gathers about 4 KiB.
        constexpr std::uint64_t BUDGET = 2 * MIB;
        constexpr std::uint64_t WRITE_BYTES = 3 * KIB;
        constexpr std::int64_t ROWS = 160'000;
        constexpr std::int64_t MORSEL = 200;
        const LazyFrame left = scan_of(
            ROWS / 4, MORSEL, {"k", "l"}, [](std::int64_t c, std::int64_t r) {
                return c == 0 ? r * 7 % (ROWS + ROWS / 8) : r;
            });
        const LazyFrame right = scan_of(ROWS, MORSEL, {"k", "r"},
                                        [](std::int64_t c, std::int64_t r) {
                                            return c == 0 ? r * 7919 % ROWS : r;
                                        });
        const auto joined = [&](std::uint64_t budget, JoinHow how) {
            return left.memory_budget(budget).join(
                right, {"k"}, how, how == JoinHow::Nest ? "m" : "_r");
        };
        const std::uint64_t bytes = (ROWS + ROWS / 4) * 2 * sizeof(ROWS);
        for (const JoinHow how :
             {JoinHow::Inner, JoinHow::Left, JoinHow::Right, JoinHow::Outer,
              JoinHow::Semi, JoinHow::Anti, JoinHow::Lookup, JoinHow::Nest}) {
            CAPTURE(static_cast<int>(how));
            const std::uint64_t writes = writes_of(joined(BUDGET, how));
            CHECK(writes > 0);
            CHECK(writes < bytes / WRITE_BYTES);
            CHECK(ordered_cells(joined(BUDGET, how).head(2 * ROWS)) ==
                  ordered_cells(
                      joined(memory::NO_SPILL_BUDGET, how).head(2 * ROWS)));
        }
    }

    TEST_CASE("a spilled unique of small morsels writes few pieces") {
        constexpr std::uint64_t BUDGET = 4 * MIB;
        constexpr std::uint64_t WRITE_BYTES = 32 * KIB;
        constexpr std::int64_t ROWS = 320'000;
        constexpr std::int64_t MORSEL = 200;
        const LazyFrame rows =
            scan_of(ROWS, MORSEL, {"k"}, [](std::int64_t, std::int64_t r) {
                return r * 7919 % (ROWS * 3 / 4);
            });
        const auto plan = [&](std::uint64_t budget) {
            return rows.memory_budget(budget).unique();
        };
        // A row id and the text of a key a row, and the ids that stay. The
        // input itself is written a morsel at a time.
        constexpr std::uint64_t MOST_ROW_BYTES = 40;
        const std::uint64_t writes = writes_of(plan(BUDGET));
        CHECK(writes > 0);
        CHECK(writes < ROWS / MORSEL + ROWS / 512 +
                           ROWS * MOST_ROW_BYTES / WRITE_BYTES + 64);
        CHECK(ordered_cells(plan(BUDGET)) ==
              ordered_cells(plan(memory::NO_SPILL_BUDGET)));
    }

    TEST_CASE("a spilled join under a tight hard cap never aborts") {
        constexpr std::int64_t ROWS = 60'000;
        constexpr std::size_t STEP = MIB / 2;
        constexpr int RUNS = 24;
        const auto cell = [](std::int64_t c, std::int64_t r) {
            return c == 0 ? r * 7919 % ROWS : r;
        };
        const LazyFrame plan =
            scan_of(ROWS, 200, {"k", "l"}, cell)
                .memory_budget(MIB)
                .join(scan_of(ROWS, 200, {"k", "r"}, cell), {"k"})
                .reduce(Agg::CountValid);
        int fitted = 0;
        int refused = 0;
        for (int run = 0; run < RUNS; ++run) {
            CAPTURE(run);
            default_runtime().wait_all();
            memory::detail::trim(memory::detail::Mode::All);
            const CapGuard cap(cap_for(memory::detail::backed_total() +
                                       static_cast<std::size_t>(run) * STEP));
            const auto out = default_runtime().submit(plan.collect()).get();
            if (!out) {
                ++refused;
                dftu_utils_test::expect_condition(out,
                                                  dstd::Condition::OutOfMemory);
                continue;
            }
            ++fitted;
            CHECK(cell_texts(out->columns[0]) ==
                  dstd::Vector<dstd::String>{"60000"});
        }
        CHECK(fitted > 0);
        CHECK(refused > 0);
    }

    TEST_CASE("a small right side of known size gets fewer parts") {
        // The write size stands for a budget of 128 MiB, so 128 parts fit.
        constexpr std::uint64_t BUDGET = 256 * KIB;
        const auto real = spill::g_spool_write_bytes.exchange(128);
        const auto restore =
            dstd::defer([real] { spill::g_spool_write_bytes = real; });
        constexpr std::int64_t RIGHTS = 3 * BUDGET / 16;
        const auto cell = [](std::int64_t c, std::int64_t r) {
            return c == 0 ? r * 7919 % RIGHTS : r;
        };
        const LazyFrame left = scan_of(4096, 1024, {"k", "l"}, cell);
        const LazyFrame streamed = scan_of(RIGHTS, 1024, {"k", "r"}, cell);
        const LazyFrame resident = test_types::run(streamed.collect()).lazy();
        const auto parts_of = [&](const LazyFrame& right) {
            const std::uint64_t before = g_grace_disk_part_count.load();
            std::int64_t rows = 0;
            for (const DataFrame& f : test_types::morsels(
                     left.memory_budget(BUDGET).join(right, {"k"})))
                rows += f.num_rows();
            CHECK(rows == 4096);
            return g_grace_disk_part_count.load() - before;
        };
        CHECK(parts_of(streamed) == 128);
        CHECK(parts_of(resident) == 32);
    }

    TEST_CASE("a right side of many budgets is written once") {
        // The write size stands for a budget of 128 MiB.
        constexpr std::uint64_t BUDGET = 256 * KIB;
        const auto real = spill::g_spool_write_bytes.exchange(128);
        const auto restore =
            dstd::defer([real] { spill::g_spool_write_bytes = real; });
        constexpr std::int64_t RIGHTS = 16 * BUDGET / 16;
        constexpr std::int64_t LEFTS = 4096;
        const auto cell = [](std::int64_t c, std::int64_t r) {
            return c == 0 ? r * 7919 % RIGHTS : r;
        };
        const LazyFrame left = scan_of(LEFTS, 1024, {"k", "l"}, cell);
        const LazyFrame streamed = scan_of(RIGHTS, 1024, {"k", "r"}, cell);
        const LazyFrame resident = test_types::run(streamed.collect()).lazy();
        for (const LazyFrame* right : {&streamed, &resident}) {
            CAPTURE(right == &resident);
            const std::uint64_t before = g_grace_rows_read.load();
            std::int64_t rows = 0;
            for (const DataFrame& f : test_types::morsels(
                     left.memory_budget(BUDGET).join(*right, {"k"})))
                rows += f.num_rows();
            CHECK(rows == LEFTS);
            CHECK(g_grace_rows_read.load() - before == RIGHTS);
        }
    }
}
