// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/item_reader.h>
#include <dftracer/utils/artifact/piece_encoder.h>
#include <dftracer/utils/artifact/prune.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/artifact/start_page.h>
#include <dftracer/utils/artifact/value_filter.h>
#include <dftracer/utils/artifact/verify.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <compare>
#include <mutex>
#include <thread>
#include <utility>

namespace dftracer::utils::artifact {

namespace detail {

namespace {

constexpr std::size_t MOST_PROBLEMS = 20;
/// Many tables that take less than this run side by side. A larger one runs its
/// parts side by side.
constexpr std::uint64_t SMALL_TABLE = std::uint64_t{32} << 20;
/// The bytes of one read of filters, and of all that are held.
constexpr std::uint64_t SLICE_BYTES = std::uint64_t{32} << 20;
constexpr std::uint64_t HELD_SLICES = std::uint64_t{256} << 20;
constexpr std::size_t OPEN_TABLES_PER_THREAD = 4;
/// The most that @ref facts_of takes for a value: its text, and its hash.
constexpr std::uint64_t FACT_BYTES =
    sizeof(dstd::StringView) + sizeof(std::uint64_t);

/// Where in an item a problem is. Each number is one more than it is in the
/// file, and 0 stands for the whole.
struct ProblemPlace {
    std::uint64_t partition = 0;
    std::uint64_t part = 0;
    std::uint64_t column = 0;

    auto operator<=>(const ProblemPlace&) const = default;
};

/// The problems of each item, of which it keeps the first by their place.
/// Thread safe.
class Problems {
   public:
    explicit Problems(std::size_t items) : items_(items) {}

    void add(std::size_t item, const ProblemPlace& place, dstd::String text) {
        const std::lock_guard lock(mutex_);
        OfItem& of = items_[item];
        ++of.count;
        const auto after = std::upper_bound(
            of.first.begin(), of.first.end(), place,
            [](const ProblemPlace& p, const Kept& k) { return p < k.place; });
        if (of.first.size() == MOST_PROBLEMS) {
            if (after == of.first.end()) return;
            of.first.insert(after, {place, std::move(text)});
            of.first.pop_back();
            return;
        }
        of.first.insert(after, {place, std::move(text)});
    }

    /// Moves those of @p item to @p out.
    void take(std::size_t item, dstd::StringView name,
              dstd::Vector<Problem>& out) {
        OfItem& of = items_[item];
        for (Kept& k : of.first)
            out.push_back({dstd::String(name), std::move(k.text)});
        if (of.count > of.first.size())
            out.push_back(
                {dstd::String(name),
                 dstd::fmt<"and {} more">(of.count - of.first.size())});
    }

   private:
    struct Kept {
        ProblemPlace place;
        dstd::String text;
    };
    struct OfItem {
        dstd::Vector<Kept> first;
        std::uint64_t count = 0;
    };

    std::mutex mutex_;
    dstd::Vector<OfItem> items_;
};

/// Whether @p error says that something in an item is bad, and not that it
/// could not be read.
bool is_damage(const dstd::Error& error) {
    return error.is(dstd::Condition::Parse) ||
           error.is(dstd::Condition::Unsupported) ||
           error.is(dstd::Condition::NotFound);
}

/// Some rows of a filter group.
struct Slice {
    std::uint32_t group = 0;
    std::uint32_t first_row = 0;
    std::uint32_t rows = 0;
    memory::BufferView bytes;
    /// A flag for each row; empty when all are right.
    dstd::Vector<std::uint8_t> is_bad;
};

/// A whole table or a partition while it is checked.
struct OpenTable {
    std::size_t item = 0;
    /// Null for a whole table.
    const PartitionSet* set = nullptr;
    std::size_t partition = 0;
    /// Null when it could not be opened, which is a problem already.
    dstd::UniquePtr<Table> table;
    /// Those that a query believes, by their piece.
    dstd::Vector<StatisticRecord> bounds;
    dstd::Vector<FilterGroup> groups;
    /// For each column of each part, whether a query asks a filter for it. Such
    /// a column is read with its filters.
    dstd::Vector<std::uint8_t> is_filtered;
    /// Whether it was said that a value is not in the filter.
    dstd::Vector<std::atomic<bool>> is_said;
    Room room;
    /// What the check of one part takes at most, and that of all of them.
    std::uint64_t part_bytes = 0;
    std::uint64_t all_bytes = 0;

    const Directory& directory() const { return table->directory; }
    std::size_t place_of(std::size_t part, std::size_t column) const {
        return part * directory().roots().size() + column;
    }
};

/// Gives a text for each damaged start page of @p file to @p say, when the
/// file has a good one.
dstd::Result<void> check_pages(const dstd::File& file,
                               dstd::FunctionRef<void(dstd::StringView)> say) {
    // A change can be writing a page now, which takes no longer than this.
    constexpr int LOOKS = 5;
    constexpr std::chrono::milliseconds PAUSE{20};
    for (const std::uint64_t at : {PAGE_A, PAGE_B}) {
        // A new file has only the first page.
        const auto is_good = [&](PageState s) {
            return s == PageState::Valid ||
                   (s == PageState::Empty && at == PAGE_B);
        };
        DFTRACER_UTILS_TRY(PageState state, page_state(file, at));
        for (int look = 1; look < LOOKS && !is_good(state); ++look) {
            {
                coro::BlockingRegion blocking;
                std::this_thread::sleep_for(PAUSE);
            }
            DFTRACER_UTILS_TRY(state, page_state(file, at));
        }
        if (!is_good(state))
            say(dstd::fmt<
                "the start page at {} is damaged, so the file shows the "
                "state of the other one, which can be older">(at));
    }
    return {};
}

class Checker {
   public:
    Checker(dstd::SharedPtr<const dstd::File> file, dstd::PathView beside,
            const ItemList& list, coro::CancelView cancel)
        : file_(std::move(file)),
          beside_(beside),
          entries_(list.entries),
          cancel_(cancel),
          problems_(list.entries.size()),
          budget_(common::compute_memory_budget()),
          threads_(default_runtime().threads()) {}

    dstd::Result<void> run(Report& report) {
        dstd::Vector<std::size_t> contents;
        dstd::Vector<std::size_t> wholes;
        dstd::Vector<std::size_t> partitioned;
        for (std::size_t i = 0; i < entries_.size(); ++i) {
            const Entry& e = entries_[i];
            if (e.table)
                partitioned.push_back(i);
            else if (e.item.kind == Kind::Table)
                wholes.push_back(i);
            else if (e.content)
                contents.push_back(i);
        }
        DFTRACER_UTILS_TRY_VOID(check_contents(contents));
        DFTRACER_UTILS_TRY_VOID(
            check_tables(wholes.size(), [&](std::size_t i, OpenTable& t) {
                const Entry& e = entries_[wholes[i]];
                t.item = wholes[i];
                return open_bytes(e.content->stored, e.content->decoded,
                                  e.item.columns, 0, e.item.rows);
            }));
        for (const std::size_t i : partitioned)
            DFTRACER_UTILS_TRY_VOID(check_partitions(i));
        for (std::size_t i = 0; i < entries_.size(); ++i) {
            const Entry& e = entries_[i];
            if (!e.table && !e.content) continue;
            report.items.push_back(e.item.name);
            problems_.take(i, e.item.name, report.problems);
        }
        return {};
    }

   private:
    /// The memory that the jobs can take now. What they ask for goes past a
    /// full budget, so only the hard limit makes it less.
    std::uint64_t free_memory() const {
        return std::min<std::uint64_t>(
            budget_, memory::detail::PoolAccess::free_room(
                         memory::detail::AdmitMode::PastBudget));
    }

    /// Runs @p job for each number below @p count on so many threads that jobs
    /// of @p most bytes stay below @p budget and half of @ref free_memory
    /// together, and at least on one. The first error ends it.
    dstd::Result<void> for_each_job(
        std::size_t count, std::uint64_t most, std::uint64_t budget,
        dstd::FunctionRef<dstd::Result<void>(std::size_t)> job) {
        const std::uint64_t room = std::min(budget, free_memory() / 2);
        const auto workers = static_cast<std::size_t>(std::clamp<std::uint64_t>(
            room / std::max<std::uint64_t>(most, 1), 1,
            std::min(threads_, std::max<std::size_t>(count, 1))));
        std::atomic<std::size_t> next{0};
        std::atomic<bool> is_ended{false};
        std::mutex mutex;
        dstd::Result<void> first;
        const auto end_with = [&](dstd::Error error) {
            is_ended.store(true, std::memory_order_relaxed);
            const std::lock_guard lock(mutex);
            if (first.has_value()) first = std::move(error);
        };
        const auto work = [&](std::int64_t, std::int64_t) {
            while (!is_ended.load(std::memory_order_relaxed)) {
                const std::size_t i =
                    next.fetch_add(1, std::memory_order_relaxed);
                if (i >= count) return;
                if (cancel_.requested())
                    return end_with(
                        dstd::Error{dstd::Condition::Cancelled,
                                    "artifact verify: the check was stopped"});
                if (auto done = job(i); !done) return end_with(done.error());
            }
        };
        DFTRACER_UTILS_TRY_VOID(default_runtime().parallel_for(
            static_cast<std::int64_t>(workers), 1, work));
        return first;
    }

    dstd::Result<void> check_contents(dstd::Span<const std::size_t> items) {
        std::uint64_t most = 0;
        for (const std::size_t i : items)
            most = std::max(most,
                            dstd::bits::add_sat(entries_[i].content->stored,
                                                entries_[i].content->decoded));
        return for_each_job(items.size(), most, budget_ / 2,
                            [&](std::size_t i) -> dstd::Result<void> {
                                const auto read =
                                    read_content(*file_, entries_[items[i]]);
                                if (read) return {};
                                return note(items[i], {}, read.error());
                            });
    }

    dstd::Result<void> check_partitions(std::size_t item) {
        const Entry& e = entries_[item];
        if (const auto whole = check_complete(e.item, e.table->partitions);
            !whole)
            DFTRACER_UTILS_TRY_VOID(note(item, {}, whole.error()));
        const auto set = partition_set(file_, beside_, e);
        if (!set) return note(item, {}, set.error());
        DFTRACER_UTILS_TRY_VOID(check_types(item, (*set)->tree));
        return check_tables((*set)->list.partitions.size(),
                            [&](std::size_t i, OpenTable& t) {
                                t.item = item;
                                t.set = set->get();
                                t.partition = i;
                                return open_bytes(**set, i);
                            });
    }

    /// Checks @p count tables. @p start says which one the table of a number is
    /// and gives about what it takes to open it.
    dstd::Result<void> check_tables(
        std::size_t count,
        dstd::FunctionRef<std::uint64_t(std::size_t, OpenTable&)> start) {
        std::size_t next = 0;
        while (next < count) {
            const std::uint64_t budget = free_memory();
            const std::uint64_t open_budget = budget / 4;
            const std::uint64_t part_budget = budget / 2;
            const std::uint64_t small =
                std::min(SMALL_TABLE, part_budget / threads_);
            dstd::Vector<OpenTable> open;
            std::uint64_t most = 0;
            std::uint64_t sum = 0;
            while (next < count &&
                   open.size() < threads_ * OPEN_TABLES_PER_THREAD) {
                OpenTable t;
                const std::uint64_t bytes = start(next, t);
                sum = dstd::bits::add_sat(sum, bytes);
                if (!open.empty() && sum > open_budget) break;
                most = std::max(most, bytes);
                open.push_back(std::move(t));
                ++next;
            }
            DFTRACER_UTILS_TRY_VOID(
                for_each_job(open.size(), most, open_budget,
                             [&](std::size_t i) { return open_one(open[i]); }));
            dstd::Vector<OpenTable*> smalls;
            std::uint64_t most_small = 0;
            for (OpenTable& t : open) {
                if (t.table == nullptr || t.all_bytes > small) continue;
                smalls.push_back(&t);
                most_small = std::max(most_small, t.all_bytes);
            }
            DFTRACER_UTILS_TRY_VOID(for_each_job(
                smalls.size(), most_small, part_budget, [&](std::size_t i) {
                    return check_rows(*smalls[i], small, small);
                }));
            for (OpenTable& t : open)
                if (t.table != nullptr && t.all_bytes > small)
                    DFTRACER_UTILS_TRY_VOID(check_rows(
                        t, part_budget, std::min(HELD_SLICES, budget / 4)));
        }
        return {};
    }

    /// Notes @p error at @p place of @p item when it is damage, and gives it
    /// back when it is not. @p where stands before its text.
    dstd::Result<void> note(std::size_t item, const ProblemPlace& place,
                            const dstd::Error& error,
                            dstd::StringView where = "") {
        if (!is_damage(error)) return error;
        problems_.add(item, place, dstd::fmt<"{}{}">(where, error.message()));
        return {};
    }

    static ProblemPlace place_in(const OpenTable& t, std::uint64_t part = 0,
                                 std::uint64_t column = 0) {
        return {t.set == nullptr ? 0 : t.partition + 1, part, column};
    }

    static dstd::String partition_text(const OpenTable& t) {
        if (t.set == nullptr) return {};
        return dstd::fmt<"the partition {}: ">(
            t.set->list.partitions[t.partition].number);
    }

    static dstd::StringView name_of(const OpenTable& t, std::size_t column) {
        const Directory& d = t.directory();
        return d.nodes()[d.roots()[column]].name;
    }

    /// Notes that the column @p column of @p part is not what the file says.
    void note_column(const OpenTable& t, std::uint32_t part, std::size_t column,
                     dstd::StringView what) {
        problems_.add(t.item, place_in(t, part + 1, column + 1),
                      dstd::fmt<"{}the part {}: the column '{}' {}">(
                          partition_text(t), part, name_of(t, column), what));
    }

    dstd::Result<TablePlace> find(const OpenTable& t) const {
        if (t.set != nullptr) return find_partition(*t.set, t.partition);
        const Entry& e = entries_[t.item];
        return TablePlace{file_, e.offset, e.item.size, *e.content};
    }

    /// Opens @p t and checks all that needs no rows.
    dstd::Result<void> open_one(OpenTable& t) {
        auto place = find(t);
        if (!place) {
            // Damage of a part file names the partition already.
            const bool is_named =
                !place.error().is(dstd::Condition::Unsupported);
            return note(t.item, place_in(t), place.error(),
                        is_named ? dstd::String() : partition_text(t));
        }
        if (place->file != file_)
            DFTRACER_UTILS_TRY_VOID(
                check_pages(*place->file, [&](dstd::StringView text) {
                    problems_.add(t.item, place_in(t),
                                  dstd::fmt<"{}{}">(partition_text(t), text));
                }));
        auto table = open_table(std::move(*place), entries_[t.item].item.name);
        if (!table)
            return note(t.item, place_in(t), table.error(), partition_text(t));
        t.table = dstd::make_unique<Table>(std::move(*table));
        DFTRACER_UTILS_TRY_VOID(check_list(t));
        DFTRACER_UTILS_TRY_VOID(read_facts(t));
        const Directory& d = t.directory();
        for (std::uint32_t p = 0; p < d.part_count(); ++p) {
            const auto blocks = blocks_of(d, p, d.roots());
            dstd::Vector<ByteRange> ranges;
            add_ranges(d, blocks, ranges);
            std::uint64_t bytes = decoded_bytes(d, p, d.roots(), blocks);
            for (const ByteRange& r : RangeReads::join(std::move(ranges)))
                bytes = dstd::bits::add_sat(bytes, r.size);
            bytes = dstd::bits::add_sat(
                bytes, dstd::bits::mul_sat(d.part_rows(p), FACT_BYTES));
            t.part_bytes = std::max(t.part_bytes, bytes);
            t.all_bytes = dstd::bits::add_sat(t.all_bytes, bytes);
        }
        // The types of a partition are in the list.
        if (t.set == nullptr && d.part_count() == 0)
            DFTRACER_UTILS_TRY_VOID(check_types(t.item, d.tree()));
        for (const FilterGroup& g : t.groups)
            t.all_bytes = dstd::bits::add_sat(
                t.all_bytes, dstd::bits::mul_sat<std::uint64_t>(g.row_bytes(),
                                                                g.block_count));
        return {};
    }

    /// Checks that this build knows each type of @p tree, which a read of no
    /// rows and one of a partition with only nulls need too.
    dstd::Result<void> check_types(std::size_t item, const NodeTree& tree) {
        for (std::size_t c = 0; c < tree.roots.size(); ++c) {
            const std::uint32_t root = tree.roots[c];
            const auto column = decode_column(tree.nodes, root,
                                              null_pieces(tree.nodes, root, 0));
            if (!column)
                DFTRACER_UTILS_TRY_VOID(
                    note(item, {0, 0, c + 1}, column.error()));
        }
        return {};
    }

    /// Checks what the list says about @p t.
    dstd::Result<void> check_list(OpenTable& t) {
        const Directory& d = t.directory();
        const auto counts = t.set == nullptr
                                ? check_counts(entries_[t.item], d)
                                : check_counts(*t.set, t.partition, d);
        if (!counts)
            DFTRACER_UTILS_TRY_VOID(note(t.item, place_in(t), counts.error()));
        if (t.set == nullptr || d.roots().size() != t.set->tree.roots.size())
            return {};
        for (std::size_t c = 0; c < d.roots().size(); ++c) {
            const auto is_same = has_table_type(*t.set, t.partition, d, c);
            if (!is_same.has_value()) {
                DFTRACER_UTILS_TRY_VOID(
                    note(t.item, place_in(t, 0, c + 1), is_same.error()));
                continue;
            }
            const auto say = [&](dstd::StringView what) {
                problems_.add(
                    t.item, place_in(t, 0, c + 1),
                    dstd::fmt<
                        "{}the column '{}' has {}, and the list says that it "
                        "has none">(partition_text(t), name_of(t, c), what));
            };
            if (has_hidden_nulls(t, c, *is_same)) say("nulls");
            if (t.set->list.schema[t.set->tree.roots[c]].is_empty &&
                has_values(d, d.roots()[c]))
                say("values");
        }
        return {};
    }

    static bool has_values(const Directory& d, std::uint32_t node) {
        for (std::uint32_t p = 0; p < d.part_count(); ++p) {
            const PieceRecord r = d.piece(p, node);
            if (r.nulls != r.values) return true;
        }
        return false;
    }

    /// Whether a node of the column @p column has nulls where the list says
    /// that it has none. With another type than there the column is made of
    /// nulls.
    static bool has_hidden_nulls(const OpenTable& t, std::size_t column,
                                 bool is_same_type) {
        const Directory& d = t.directory();
        const NodeTree& tree = t.set->tree;
        const std::uint32_t declared = tree.roots[column];
        const std::uint32_t root = d.roots()[column];
        const auto is_never_null = [&](std::size_t below) {
            return (tree.nodes[declared + below].flags & NODE_NEVER_NULL) != 0;
        };
        if (!is_same_type) {
            const auto pieces = null_pieces(tree.nodes, declared, d.rows());
            for (std::size_t i = 0; i < pieces.size(); ++i)
                if (is_never_null(i) && pieces[i].record.nulls != 0)
                    return true;
            return false;
        }
        for (std::uint32_t n = root; n < d.nodes()[root].end; ++n) {
            if (!is_never_null(n - root)) continue;
            for (std::uint32_t p = 0; p < d.part_count(); ++p)
                if (d.piece(p, n).nulls != 0) return true;
        }
        return false;
    }

    /// Fills the bounds and the filter groups of @p t.
    dstd::Result<void> read_facts(OpenTable& t) {
        const Directory& d = t.directory();
        const std::size_t nodes = d.nodes().size();
        const auto columns = static_cast<std::uint32_t>(d.roots().size());
        auto bounds = d.statistics();
        if (bounds) {
            std::erase_if(*bounds, [&](const StatisticRecord& s) {
                const auto node = static_cast<std::uint32_t>(s.piece % nodes);
                return !std::binary_search(d.roots().begin(), d.roots().end(),
                                           node) ||
                       !is_believed(d.nodes()[node].type, s);
            });
            std::sort(bounds->begin(), bounds->end(),
                      [](const StatisticRecord& a, const StatisticRecord& b) {
                          return a.piece < b.piece;
                      });
            t.bounds = std::move(*bounds);
        } else {
            DFTRACER_UTILS_TRY_VOID(
                note(t.item, place_in(t), bounds.error(), partition_text(t)));
        }
        auto groups = d.filter_groups();
        if (groups)
            t.groups = std::move(*groups);
        else
            DFTRACER_UTILS_TRY_VOID(
                note(t.item, place_in(t), groups.error(), partition_text(t)));
        const std::size_t flags =
            t.groups.empty() ? 0 : d.part_count() * columns;
        DFTRACER_UTILS_TRY_VOID(t.room.need(
            t.bounds.capacity() * sizeof(StatisticRecord) +
                t.groups.capacity() * sizeof(FilterGroup) + 2 * flags,
            "the bounds and filters"));
        t.is_filtered.assign(flags, 0);
        t.is_said = dstd::Vector<std::atomic<bool>>(flags);
        for (const FilterGroup& g : t.groups) {
            const auto column = column_asked(d, g);
            if (!column) continue;
            for (std::uint32_t k = 0; k < g.part_count; ++k)
                t.is_filtered[t.place_of(d.group_part(g, k), *column)] = 1;
        }
        return {};
    }

    /// The column whose values a query looks for in @p group, if there is one.
    static dstd::Optional<std::size_t> column_asked(const Directory& d,
                                                    const FilterGroup& group) {
        if (group.hash_version != dstd::hash::VALUE_HASH_VERSION ||
            !asks_filter(d.nodes()[group.node].type))
            return dstd::nullopt;
        const auto found =
            std::lower_bound(d.roots().begin(), d.roots().end(), group.node);
        if (found == d.roots().end() || *found != group.node)
            return dstd::nullopt;
        return static_cast<std::size_t>(found - d.roots().begin());
    }

    dstd::Result<void> check_rows(OpenTable& t, std::uint64_t part_budget,
                                  std::uint64_t slice_budget) {
        const Directory& d = t.directory();
        DFTRACER_UTILS_TRY_VOID(for_each_job(
            d.part_count(), t.part_bytes, part_budget,
            [&](std::size_t part) -> dstd::Result<void> {
                dstd::Vector<std::uint32_t> columns;
                for (std::uint32_t c = 0; c < d.roots().size(); ++c)
                    if (t.is_filtered.empty() ||
                        t.is_filtered[t.place_of(part, c)] == 0)
                        columns.push_back(c);
                return check_columns(t, static_cast<std::uint32_t>(part),
                                     columns, nullptr, 0);
            }));
        return check_filters(t, part_budget, slice_budget);
    }

    dstd::Result<void> check_filters(OpenTable& t, std::uint64_t part_budget,
                                     std::uint64_t slice_budget) {
        const std::uint64_t slice_bytes = std::min(SLICE_BYTES, slice_budget);
        dstd::Vector<std::uint8_t> has_bad_row(t.groups.size(), 0);
        std::uint32_t group = 0;
        std::uint32_t row = 0;
        while (group < t.groups.size()) {
            dstd::Vector<Slice> slices;
            std::uint64_t sum = 0;
            std::uint64_t most = 0;
            while (group < t.groups.size()) {
                const FilterGroup& g = t.groups[group];
                const auto rows =
                    static_cast<std::uint32_t>(std::clamp<std::uint64_t>(
                        slice_bytes / g.row_bytes(), 1, g.block_count - row));
                const std::uint64_t bytes = rows * g.row_bytes();
                if (!slices.empty() && sum + bytes > slice_budget) break;
                sum += bytes;
                most = std::max(most, bytes);
                slices.push_back({group, row, rows, {}, {}});
                row += rows;
                if (row == g.block_count) {
                    ++group;
                    row = 0;
                }
            }
            DFTRACER_UTILS_TRY_VOID(for_each_job(
                slices.size(), most, slice_budget,
                [&](std::size_t i) { return read_slice(t, slices[i]); }));
            for (const Slice& s : slices) {
                if (s.is_bad.empty() || has_bad_row[s.group] != 0) continue;
                has_bad_row[s.group] = 1;
                note_group(t, t.groups[s.group]);
            }
            DFTRACER_UTILS_TRY_VOID(check_slices(t, slices, part_budget));
        }
        return {};
    }

    static dstd::Result<void> read_slice(const OpenTable& t, Slice& s) {
        const FilterGroup& g = t.groups[s.group];
        const auto row_bytes = static_cast<std::size_t>(g.row_bytes());
        DFTRACER_UTILS_TRY(s.bytes, room_for(s.rows * row_bytes, "a filter"));
        DFTRACER_UTILS_TRY_VOID(
            read_exact(*t.table->file,
                       t.table->base + g.offset + s.first_row * g.row_bytes(),
                       {dataframe::writable(s.bytes), s.rows * row_bytes}));
        for (std::uint32_t r = 0; r < s.rows; ++r) {
            if (is_whole_filter_row(
                    {s.bytes.data() + r * row_bytes, row_bytes}))
                continue;
            if (s.is_bad.empty()) s.is_bad.resize(s.rows, 0);
            s.is_bad[r] = 1;
        }
        return {};
    }

    void note_group(const OpenTable& t, const FilterGroup& g) {
        const Directory& d = t.directory();
        const std::uint32_t first = d.group_part(g, 0);
        const std::uint32_t last = d.group_part(g, g.part_count - 1);
        const dstd::String parts =
            first == last ? dstd::fmt<"the part {}">(first)
                          : dstd::fmt<"the parts {} to {}">(first, last);
        const auto next =
            std::upper_bound(d.roots().begin(), d.roots().end(), g.node);
        const auto column =
            static_cast<std::size_t>(next - d.roots().begin()) - 1;
        problems_.add(
            t.item, place_in(t, first + 1, column + 1),
            dstd::fmt<
                "{}{}: the column '{}': a filter: the checksum does not match">(
                partition_text(t), parts, name_of(t, column)));
    }

    /// Checks the columns of the filters in @p slices with them.
    dstd::Result<void> check_slices(OpenTable& t,
                                    dstd::Span<const Slice> slices,
                                    std::uint64_t part_budget) {
        const Directory& d = t.directory();
        dstd::Vector<std::size_t> ends;
        std::size_t jobs = 0;
        for (const Slice& s : slices) {
            const FilterGroup& g = t.groups[s.group];
            if (column_asked(d, g)) jobs += g.part_count;
            ends.push_back(jobs);
        }
        return for_each_job(
            jobs, t.part_bytes, part_budget,
            [&](std::size_t job) -> dstd::Result<void> {
                const auto at = static_cast<std::size_t>(
                    std::upper_bound(ends.begin(), ends.end(), job) -
                    ends.begin());
                const Slice& s = slices[at];
                const FilterGroup& g = t.groups[s.group];
                const auto k = static_cast<std::uint32_t>(
                    job - (at == 0 ? 0 : ends[at - 1]));
                const auto column =
                    static_cast<std::uint32_t>(*column_asked(d, g));
                return check_columns(
                    t, d.group_part(g, k),
                    dstd::Span<const std::uint32_t>(&column, 1), &s, k);
            });
    }

    /// Reads the columns @p columns of @p part and checks what the file says
    /// about their values. With a @p slice, @p place is that of the part in its
    /// group, and only the first slice of a group checks more than the filter.
    dstd::Result<void> check_columns(OpenTable& t, std::uint32_t part,
                                     dstd::Span<const std::uint32_t> columns,
                                     const Slice* slice, std::uint32_t place) {
        const Directory& d = t.directory();
        dstd::Vector<std::uint32_t> roots;
        for (const std::uint32_t c : columns) roots.push_back(d.roots()[c]);
        dstd::Vector<ByteRange> ranges;
        add_ranges(d, blocks_of(d, part, roots), ranges);
        DFTRACER_UTILS_TRY(
            const RangeReads reads,
            RangeReads::read(*t.table->file, t.table->base, std::move(ranges)));
        PartBlocks blocks(d, reads);
        const bool is_first = slice == nullptr || slice->first_row == 0;
        for (const std::uint32_t c : columns) {
            const auto column = blocks.column(part, d.roots()[c]);
            if (!column) {
                if (!is_first && is_damage(column.error())) continue;
                DFTRACER_UTILS_TRY_VOID(note(
                    t.item, place_in(t, part + 1, c + 1), column.error(),
                    dstd::fmt<"{}the part {}: ">(partition_text(t), part)));
                continue;
            }
            const StatisticRecord* bounds =
                is_first ? bounds_of(t, part, d.roots()[c]) : nullptr;
            if (bounds == nullptr && slice == nullptr) continue;
            // Bounds alone need a copy of the values that stand beside nulls.
            const std::uint64_t value_bytes = slice != nullptr ? FACT_BYTES
                                              : column->null_count() != 0
                                                  ? sizeof(std::uint64_t)
                                                  : 0;
            Room room;
            DFTRACER_UTILS_TRY_VOID(
                room.need(static_cast<std::size_t>(dstd::bits::mul_sat(
                              d.part_rows(part), value_bytes)),
                          "the values of a column"));
            const ValueFacts facts = facts_of(*column, slice != nullptr);
            if (!facts.has_values) continue;
            if (bounds != nullptr) check_bounds(t, part, c, *bounds, facts);
            if (slice != nullptr && !has_all(t, *slice, place, facts.hashes) &&
                !t.is_said[t.place_of(part, c)].exchange(true))
                note_column(t, part, c,
                            "has a value that its filter does not have");
        }
        return {};
    }

    void check_bounds(const OpenTable& t, std::uint32_t part,
                      std::size_t column, const StatisticRecord& bounds,
                      const ValueFacts& facts) {
        const Directory& d = t.directory();
        const dataframe::TypeId type = d.nodes()[d.roots()[column]].type.id;
        if (!can_have_bounds(type))
            note_column(t, part, column,
                        "has bounds, which its type cannot have");
        else if (!facts.bounds || !holds(type, bounds, *facts.bounds))
            note_column(t, part, column, "has a value outside its bounds");
    }

    static const StatisticRecord* bounds_of(const OpenTable& t,
                                            std::uint32_t part,
                                            std::uint32_t root) {
        const std::uint64_t piece =
            std::uint64_t{part} * t.directory().nodes().size() + root;
        const auto found =
            std::lower_bound(t.bounds.begin(), t.bounds.end(), piece,
                             [](const StatisticRecord& s, std::uint64_t p) {
                                 return s.piece < p;
                             });
        return found != t.bounds.end() && found->piece == piece ? &*found
                                                                : nullptr;
    }

    /// Whether the filter at @p place of the group has those of @p hashes whose
    /// row is in @p slice. A row that is damaged says nothing.
    static bool has_all(const OpenTable& t, const Slice& slice,
                        std::uint32_t place,
                        dstd::Span<const std::uint64_t> hashes) {
        const FilterGroup& g = t.groups[slice.group];
        for (const std::uint64_t hash : hashes) {
            const std::uint32_t row = filter_block_of(hash, g.block_count);
            if (row < slice.first_row || row - slice.first_row >= slice.rows)
                continue;
            const std::uint32_t r = row - slice.first_row;
            if (!slice.is_bad.empty() && slice.is_bad[r] != 0) continue;
            const std::uint8_t* block = slice.bytes.data() + r * g.row_bytes() +
                                        std::size_t{place} * FILTER_BLOCK_BYTES;
            if (!filter_block_has(block, hash)) return false;
        }
        return true;
    }

    dstd::SharedPtr<const dstd::File> file_;
    dstd::Path beside_;
    dstd::Span<const Entry> entries_;
    coro::CancelView cancel_;
    Problems problems_;
    std::uint64_t budget_ = 0;
    std::size_t threads_ = 1;
};

dstd::Result<Report> verify_file(dstd::PathView path, coro::CancelView cancel) {
    DFTRACER_UTILS_TRY(const dstd::Path resolved, resolve(path));
    DFTRACER_UTILS_TRY(dstd::File opened, dstd::File::open(resolved, {}));
    const auto file = dstd::make_shared<const dstd::File>(std::move(opened));
    Report report;
    const auto state = read_file_state(*file);
    if (!state) {
        if (!state.error().is(dstd::Condition::Parse))
            return common::make_error<"{}: {}">(
                state.error().condition(), path.str(), state.error().message());
        report.problems.push_back({{}, dstd::String(state.error().message())});
        return report;
    }
    DFTRACER_UTILS_TRY_VOID(check_pages(*file, [&](dstd::StringView text) {
        report.problems.push_back({{}, dstd::String(text)});
    }));
    Checker checker(file, resolved.view().parent(), state->list, cancel);
    DFTRACER_UTILS_TRY_VOID(checker.run(report));
    return report;
}

}  // namespace

coro::CoroTask<dstd::Result<Report>> verify_task(dstd::Path path) {
    const coro::CancelView cancel = co_await coro::this_coro::cancel_view;
    co_return verify_file(path, cancel);
}

}  // namespace detail

dstd::Result<Report> verify(dstd::PathView path) {
    return default_runtime().block_on(detail::verify_task(dstd::Path(path)));
}

}  // namespace dftracer::utils::artifact
