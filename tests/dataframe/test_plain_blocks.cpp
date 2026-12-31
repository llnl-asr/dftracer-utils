// SPDX-License-Identifier: MIT
// No operation asks for memory by its input in a way that ends the process
// when it is refused. data/plain_blocks.txt has, for each operation and layout,
// the number of places that still do. A number only gets smaller.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/morsel_stream.h>
#include <dataframe/op_inputs.h>
#include <dataframe/plain_blocks_list.h>
#include <dataframe/plan_inputs.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/plain_blocks.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::op_inputs;
using memory::detail::describe;
using memory::detail::PlainBlocks;
using memory::detail::PlainSite;

namespace {

/// More than one chunk of 65'536 rows, as the larger inputs have.
constexpr std::int64_t FEW_ROWS = 67'000;
constexpr std::int64_t SOME_ROWS = 200'000;
constexpr std::int64_t MANY_ROWS = 800'000;
constexpr std::int64_t MORSEL_ROWS = 65'536;
/// A block of this size is a mapped one, and the sum of the blocks that do not
/// follow the rows stays under it.
constexpr std::size_t LEAST_BYTES = std::size_t{64} << 10;

/// A bitmap grows by more than this from FEW_ROWS to SOME_ROWS.
constexpr std::size_t LEAST_BYTES_OF_SOME = std::size_t{16} << 10;

/// The slowest operations. They ask for memory at the same places with
/// SOME_ROWS as with MANY_ROWS, so they get the smaller input.
constexpr dstd::StringView SLOW[] = {
    "dftu.frame.asof",
    "dftu.frame.compare_agg",
    "dftu.frame.gap_fill",
    "dftu.frame.group_transform",
    "dftu.frame.interval",
    "dftu.frame.sort_by",
    "dftu.frame.topk",
    "dftu.frame.window",
    "dftu.series.argsort",
    "dftu.series.bottom_k",
    "dftu.series.is_in",
    "dftu.series.rank",
    "dftu.series.sort",
    "dftu.series.str_wrap",
    "dftu.series.top_k",
    "dftu.series.unique",
    "dftu_dataframe_gap_fill",
    "dftu_dataframe_join",
    "dftu_dataframe_window",
    "dftu_series_reindex",
    "dftu.plan.asof",
    "dftu.plan.compare_agg",
    "dftu.plan.interval",
    "dftu.plan.sort",
    "dftu.plan.topk",
    "dftu.plan.window_cume_dist",
    "dftu.plan.window_fill_forward",
    "dftu.plan.window_first_value",
    "dftu.plan.window_frame",
    "dftu.plan.window_lag",
    "dftu.plan.window_lead",
    "dftu.plan.window_nth_value",
    "dftu.plan.window_rank",
    "dftu.plan.window_row_number",
    "dftu.plan.window_running",
    "dftu.plan.window_sessionize",
};

bool is_slow(dstd::StringView name) {
    return std::any_of(
        std::begin(SLOW), std::end(SLOW),
        [&](dstd::StringView prefix) { return name.starts_with(prefix); });
}

/// Operations that this test cannot give an input.
struct Skipped {
    dstd::StringView prefix;
    dstd::StringView why;
};
constexpr Skipped SKIPPED[] = {
    {"dftu.lazy.", "makes a plan and reads no rows"},
    {"dftu.fs.", "reads the names of a directory"},
    {"dftu.file.", "reads a file"},
    {"dftu.text.", "a library above registers it"},
};

const Skipped* skipped(dstd::StringView name) {
    for (const Skipped& s : SKIPPED)
        if (name.starts_with(s.prefix)) return &s;
    return nullptr;
}

/// An operation outside the registry. Gives whether it took the input.
struct Entry {
    dstd::StringView name;
    bool (*run)(const Input& in);
};

bool took(dftu_series* out) {
    dftu_series_free(out);
    return out != nullptr;
}

bool took(dftu_dataframe* out) {
    dftu_dataframe_free(out);
    return out != nullptr;
}

template <class Run>
bool with_table(const Input& in, Run run) {
    dftu_dataframe* const table = dataframe_handle_wrap(in.table.share());
    const bool out = took(run(table));
    dftu_dataframe_free(table);
    return out;
}

template <class Build>
bool with_expr(const Input& in, Build build) {
    dftu_expr* const x = dftu_expr_col(0);
    dftu_expr* const root = build(x);
    const dftu_series* const inputs[] = {in.x.handle()};
    const bool out = took(dftu_expr_eval(root, inputs, 1));
    dftu_expr_free(root);
    dftu_expr_free(x);
    return out;
}

/// The registry runs an inner join only. The right side lacks half the rows and
/// the column x, whose one long text a cross join would repeat for each row.
bool join_each_kind(const Input& in) {
    constexpr const char* ON[] = {"id"};
    constexpr std::int64_t CROSS_ROWS = 3;
    const std::int64_t rows = in.table.num_rows();
    dftu_dataframe* const left = dataframe_handle_wrap(in.table.share());
    dftu_dataframe* const some = dftu_dataframe_slice(left, 0, rows / 4);
    dftu_dataframe* const all = dataframe_handle_wrap(test_types::frame(
        {"id", "more"}, in.table.columns[0].share(), in.words.share()));
    dftu_dataframe* const half = dftu_dataframe_slice(all, rows / 4, rows / 2);
    dftu_dataframe* const few = dftu_dataframe_slice(all, 0, CROSS_ROWS);
    bool out = true;
    for (dftu_join_how how = DFTU_JOIN_LEFT; how <= DFTU_JOIN_NEST; ++how)
        out &= how == DFTU_JOIN_CROSS
                   ? took(dftu_dataframe_join(some, few, nullptr, nullptr, 0,
                                              how, "_r", 0))
                   : took(dftu_dataframe_join(left, half, ON, ON, 1, how, "_r",
                                              0));
    for (dftu_dataframe* table : {left, few, some, all, half})
        dftu_dataframe_free(table);
    return out;
}

/// Each window function that is not an aggregate from outside.
bool run_each_window(const Input& in) {
    constexpr const char* PART[] = {"few"};
    constexpr const char* ORDER[] = {"ts"};
    constexpr std::int64_t BEFORE = 3;
    constexpr double GAP = 15;
    dstd::Vector<dstd::String> names;
    for (int f = 0; f < DFTU_WINDOW_FRAME_UDAF; ++f)
        names.push_back(dstd::fmt<"w{}">(f));
    dstd::Vector<dftu_window_spec> specs;
    for (dftu_window_func f = 0; f < DFTU_WINDOW_FRAME_UDAF; ++f) {
        dftu_window_spec w{};
        w.func = f;
        w.out = names[static_cast<std::size_t>(f)].c_str();
        w.value = "few";
        if (f == DFTU_WINDOW_LAG || f == DFTU_WINDOW_LEAD ||
            f == DFTU_WINDOW_NTILE || f == DFTU_WINDOW_NTH_VALUE) {
            w.param.offset = BEFORE;
        } else if (f == DFTU_WINDOW_RATE) {
            w.param.rate = {"ts", 0};
        } else if (f == DFTU_WINDOW_SESSIONIZE) {
            w.value = nullptr;
            w.param.session = {"ts", "end", GAP, 0};
        } else if (is_frame_func(static_cast<WindowFunc>(f))) {
            w.param.frame = {0, BEFORE, 0, DFTU_WINDOW_FRAME_ROWS, 0.5, "id"};
        }
        specs.push_back(w);
    }
    return with_table(in, [&](const dftu_dataframe* table) {
        return dftu_dataframe_window(table, PART, 1, ORDER, 1, specs.data(),
                                     static_cast<std::int32_t>(specs.size()));
    });
}

/// Labels of numbers and of text, and each way to fill a label with no row.
bool reindex_each_way(const Input& in) {
    const Series& ids = in.table.columns[0];
    const Series& starts = in.table.columns[3];
    const Series& ends = in.table.columns[4];
    const auto reversed = [](const Series& s) {
        return Series{dftu_series_reverse(s.handle())};
    };
    const auto run = [&](const Series& labels, const Series& wanted,
                         const ReindexOptions& options) {
        const Series keys[] = {wanted.share()};
        const auto out = test_types::labelled(ids.share(), labels.share())
                             .reindex(keys, options, Series{});
        return out && out->valid();
    };
    ReindexOptions near;
    near.method = FillMethod::Nearest;
    near.limit = 1;
    near.tolerance = 6;
    bool out = run(ids, reversed(ids), {}) && run(starts, ends, near);
    for (const FillMethod method : {FillMethod::Pad, FillMethod::Backfill}) {
        ReindexOptions fill;
        fill.method = method;
        out &= run(starts, ends, fill);
    }
    return out && run(in.words, reversed(in.words), {});
}

constexpr Entry ENTRIES[] = {
    {"dftu_dataframe_join.each_kind", &join_each_kind},
    {"dftu_dataframe_window.each_function", &run_each_window},
    {"dftu_dataframe_gap_fill.linear",
     [](const Input& in) {
         return with_table(in, [](const dftu_dataframe* table) {
             constexpr const char* PART[] = {"few"};
             constexpr const char* VALUES[] = {"id"};
             return dftu_dataframe_gap_fill(table, PART, 1, "ts", 10, VALUES, 1,
                                            DFTU_GAP_FILL_LINEAR, nullptr, 0);
         });
     }},
    {"dftu_series_reindex.each_way", &reindex_each_way},
    {"dftu_series_new_flat",
     [](const Input& in) {
         return took(dftu_series_new_flat(
             DFTU_TYPE_INT64, in.rows.data(),
             static_cast<std::int64_t>(in.rows.size()), nullptr));
     }},
    {"dftu_series_chunk",
     [](const Input& in) { return took(dftu_series_chunk(in.x.handle(), 0)); }},
    {"dftu_series_child",
     [](const Input& in) { return took(dftu_series_child(in.x.handle(), 0)); }},
    {"dftu_series_dictionary_codes",
     [](const Input& in) {
         return took(dftu_series_dictionary_codes(in.x.handle()));
     }},
    {"dftu_series_dictionary_values",
     [](const Input& in) {
         return took(dftu_series_dictionary_values(in.x.handle()));
     }},
    {"dftu_series_share",
     [](const Input& in) { return took(dftu_series_share(in.x.handle())); }},
    {"dftu_series_mark_json",
     [](const Input& in) {
         return took(dftu_series_mark_json(in.x.handle()));
     }},
    {"dftu_series_rename",
     [](const Input& in) {
         return took(dftu_series_rename(in.x.handle(), "y", 1));
     }},
    {"dftu_series_index_column",
     [](const Input& in) {
         return took(dftu_series_index_column(in.x.handle(), 0));
     }},
    {"dftu_series_with_index",
     [](const Input& in) {
         const char* const names[] = {"k"};
         const std::size_t sizes[] = {1};
         const dftu_series* const levels[] = {in.mask.handle()};
         return took(
             dftu_series_with_index(in.x.handle(), names, sizes, levels, 1));
     }},
    {"dftu_series_str_split_n",
     [](const Input& in) {
         return took(dftu_series_str_split_n(in.x.handle(), "a", 1, 1, 0));
     }},
    {"dftu_series_tz_localize",
     [](const Input& in) {
         return took(dftu_series_tz_localize(in.x.handle(), "UTC", 3, 0, 0, 0));
     }},
    {"dftu_series_group_by",
     [](const Input& in) {
         dftu_series* keys = nullptr;
         dftu_series* values[1] = {};
         const auto n =
             dftu_series_group_by(in.x.handle(), in.table.columns[0].handle(),
                                  DFTU_REDUCE_SUM, &keys, values, 1);
         dftu_series_free(keys);
         dftu_series_free(values[0]);
         return n > 0;
     }},
    {"dftu_dataframe_column",
     [](const Input& in) {
         return with_table(in, [](const dftu_dataframe* table) {
             return dftu_dataframe_column(table, "x");
         });
     }},
    {"dftu_dataframe_concat",
     [](const Input& in) {
         return with_table(in, [](const dftu_dataframe* table) {
             const dftu_dataframe* const parts[] = {table, table, table};
             return dftu_dataframe_concat(parts, 3, DFTU_CONCAT_VERTICAL);
         });
     }},
    {"dftu_expr_eval",
     [](const Input& in) {
         return with_expr(in, [](const dftu_expr* x) {
             return dftu_expr_binary(static_cast<int>(BinaryOp::Add), x, x);
         });
     }},
};

/// The plain blocks of one call.
struct Measured {
    bool was_run = false;
    std::size_t largest = 0;
    std::size_t total = 0;
    dstd::Vector<PlainSite> sites;

    /// What the place of @p site asked for in this call.
    std::size_t total_at(const PlainSite& site) const {
        for (const PlainSite& s : sites)
            if (s.is_ending == site.is_ending && s.depth == site.depth &&
                std::equal(s.frames, s.frames + s.depth, site.frames))
                return s.total;
        return 0;
    }
};

template <class Run>
Measured measure(Run run) {
    Measured out;
    const RefusalScope refusals;
    PlainBlocks blocks;
    out.was_run = run();
    default_runtime().wait_all();
    blocks.stop();
    out.largest = blocks.largest();
    out.total = blocks.total();
    out.sites.assign(blocks.sites().begin(), blocks.sites().end());
    return out;
}

/// Measures the first input, and the second one only when the first asks for
/// @p least bytes. One line makes both calls, so the frames of a place are the
/// same in both.
template <class Run>
DFTRACER_UTILS_NOINLINE dstd::Vector<Measured> measure_each(
    Run& run, dstd::Span<const Input* const> inputs, std::size_t least) {
    dstd::Vector<Measured> out;
    for (const Input* in : inputs) {
        out.push_back(measure([&] { return run(*in); }));
        if (out.back().total < least) break;
    }
    return out;
}

/// Another compiler or standard library can split or join the places by the
/// calls it inlines, so only the platform of the list compares their number.
#if defined(__APPLE__)
constexpr bool IS_EACH_PLACE_KNOWN = true;
#else
constexpr bool IS_EACH_PLACE_KNOWN = false;
#endif

/// How many places ask for a mapped block or open an EndingScope, at least one
/// for a call whose small blocks grow by @p least with the rows.
int place_count(const Measured& few, const Measured& many, std::size_t least) {
    int endings = 0;
    int blocks = 0;
    for (const PlainSite& s : many.sites) {
        endings += s.is_ending;
        blocks += s.total >= LEAST_BYTES || s.total >= few.total_at(s) + least;
    }
    const bool is_plain =
        many.largest >= LEAST_BYTES || many.total >= few.total + least;
    return endings + (is_plain ? std::max(blocks, 1) : 0);
}

/// The same for a plan, whose small blocks follow the number of its morsels:
/// only the mapped ones count.
int plan_place_count(const Measured& many) {
    int count = 0;
    for (const PlainSite& s : many.sites)
        count += s.is_ending || s.largest >= LEAST_BYTES;
    return count;
}

/// Writes the count of each call and its places to the file that
/// DFTRACER_UTILS_TEST_PLACES names, a place as image and offset, for atos or
/// addr2line.
class Places {
   public:
    void add(dstd::StringView name, int count) {
        if (path_)
            REQUIRE(dstd::fs::append_file(*path_,
                                          dstd::fmt<"= {} {}\n">(name, count)));
    }
    void add(dstd::StringView name, std::int64_t rows, const Measured& m) {
        if (!path_) return;
        dstd::String text;
        for (const PlainSite& s : m.sites)
            if (s.is_ending || s.total >= LEAST_BYTES / 16)
                dstd::fmt_append<"{} {} {} {}{}\n">(text, name, rows, s.largest,
                                                    s.total, describe(s));
        REQUIRE(dstd::fs::append_file(*path_, text));
    }

   private:
    dstd::Optional<dstd::String> path_{
        common::Env::get("DFTRACER_UTILS_TEST_PLACES")};
};

/// Runs every operation on one layout of the inputs.
class Walk {
   public:
    Walk(dstd::StringView kind, const Input& tiny, const Input& few,
         const Input& some, const Input& many)
        : kind_(kind), tiny_(tiny), few_(few), some_(some), many_(many) {}

    void run_registry(bool only_tables) {
        for (std::uint32_t i = 0; i < dftu_op_count(); ++i) {
            const dftu_op_desc* op = dftu_op_at(i);
            if (dftu_op_find(op->name) != op || skipped(op->name)) continue;
            if (only_tables && dftu_op_kind_of(op->sig) != DFTU_OP_KIND_FRAME)
                continue;
            check(op->name,
                  [op](const Input& in) { return OpCall(op, in).run(); });
        }
    }
    void run_entries() {
        for (const Entry& e : ENTRIES) check(e.name, e.run);
    }

    /// Streams each plan, with room for all of it and in `budget` bytes, half
    /// of that for an input of fewer rows.
    void run_plans(std::uint64_t budget) {
        for (const PlanCase& plan : PLANS) {
            const auto run = [&](const Input& in, std::uint64_t most) {
                const LazyFrame lazy = plan.make(in.table).memory_budget(most);
                return !test_types::morsels(lazy, MORSEL_ROWS).empty();
            };
            check(
                dstd::fmt<"dftu.plan.{}">(plan.name),
                [&](const Input& in) {
                    return run(in, memory::NO_SPILL_BUDGET);
                },
                true);
            check(
                dstd::fmt<"dftu.plan.{}.spilled">(plan.name),
                [&](const Input& in) {
                    return run(in, &in == &many_ ? budget : budget / 2);
                },
                true);
        }
    }

    /// Each operation in the list ran on this layout.
    void check_list() const {
        for (const auto& [name, places] : known_)
            if (name.ends_with(dstd::fmt<" {}">(kind_)))
                CHECK_MESSAGE(false, name << " is in the list and was not run");
    }

    int run_count() const { return run_count_; }

   private:
    template <class Run>
    void check(dstd::StringView op, Run run, bool is_plan = false) {
        const dstd::String name = dstd::fmt<"{} {}">(op, kind_);
        CAPTURE(name);
        // What a first call keeps for the later ones is not of the rows.
        if (!run(tiny_)) return;
        const Input& large = is_slow(op) ? some_ : many_;
        const std::size_t least =
            is_slow(op) ? LEAST_BYTES_OF_SOME : LEAST_BYTES;
        const Input* const inputs[] = {&large, &few_};
        const dstd::Vector<Measured> calls = measure_each(
            run, dstd::Span<const Input* const>(inputs, is_plan ? 1 : 2),
            least);
        for (const Measured& m : calls) CHECK(m.was_run);
        ++run_count_;
        const Measured& many = calls[0];
        const Measured none;
        const Measured& few = calls.size() > 1 ? calls[1] : none;
        const int count =
            is_plan ? plan_place_count(many) : place_count(few, many, least);
        places_.add(name, count);
        if (count != 0) {
            places_.add(name, few_.table.num_rows(), few);
            places_.add(name, large.table.num_rows(), many);
        }
        const auto listed = known_.find(name);
        const bool is_new = listed == known_.end();
        const int known = is_new ? 0 : listed->second;
        if (!is_new) known_.erase(listed);
        if (is_new && count == 0) {
            CHECK_MESSAGE(false, name << " is new: add it to the list with 0");
            return;
        }
        // A step for each partition comes less often on few processors.
        const bool is_near = (count != 0) == (known != 0) &&
                             (count < known || !IS_EACH_PLACE_KNOWN);
        if (count == known || is_near) return;
        if (count < known) {
            CHECK_MESSAGE(false, name << " has " << count << " places, not "
                                      << known << ": lower it in the list");
            return;
        }
        const PlainSite* worst = &many.sites[0];
        for (const PlainSite& s : many.sites)
            if (s.total > worst->total || (s.is_ending && !worst->is_ending))
                worst = &s;
        CHECK_MESSAGE(
            false, name << " has " << count << " places, not " << known
                        << ", that cannot hear a refusal, of " << many.largest
                        << " bytes at most, " << many.total
                        << " in all, most of them from" << describe(*worst));
    }

    dstd::StringView kind_;
    const Input& tiny_;
    const Input& few_;
    const Input& some_;
    const Input& many_;
    dstd::Map<dstd::String, int> known_ = known_places();
    Places places_;
    int run_count_ = 0;
};

constexpr std::int64_t TINY_ROWS = 100;

void check_kind(const Kind& kind) {
    default_runtime();
    const Input tiny(kind, TINY_ROWS);
    const Input few(kind, FEW_ROWS);
    const Input some(kind, SOME_ROWS);
    const Input many(kind, MANY_ROWS);
    Walk walk(kind.name, tiny, few, some, many);
    walk.run_registry(false);
    walk.run_entries();
    walk.check_list();
    CHECK(walk.run_count() > 20);
}

}  // namespace

// One case for each layout, so they run beside each other.
#define PLAIN_BLOCKS_CASE(at) \
    TEST_CASE("plain blocks of layout " #at) { check_kind(KINDS[at]); }

PLAIN_BLOCKS_CASE(0)
PLAIN_BLOCKS_CASE(1)
PLAIN_BLOCKS_CASE(2)
PLAIN_BLOCKS_CASE(3)
PLAIN_BLOCKS_CASE(4)
PLAIN_BLOCKS_CASE(5)
PLAIN_BLOCKS_CASE(6)
PLAIN_BLOCKS_CASE(7)
PLAIN_BLOCKS_CASE(8)
PLAIN_BLOCKS_CASE(9)
PLAIN_BLOCKS_CASE(10)
PLAIN_BLOCKS_CASE(11)
PLAIN_BLOCKS_CASE(12)
PLAIN_BLOCKS_CASE(13)
PLAIN_BLOCKS_CASE(14)
PLAIN_BLOCKS_CASE(15)
PLAIN_BLOCKS_CASE(16)
PLAIN_BLOCKS_CASE(17)
PLAIN_BLOCKS_CASE(18)
PLAIN_BLOCKS_CASE(19)
PLAIN_BLOCKS_CASE(20)
PLAIN_BLOCKS_CASE(21)
static_assert(std::size(KINDS) == 22, "each layout needs its case");

TEST_CASE("plain blocks of a table of 200 columns") {
    default_runtime();
    const Input tiny(wide_table(TINY_ROWS));
    const Input few(wide_table(FEW_ROWS));
    const Input some(wide_table(SOME_ROWS));
    const Input many(wide_table(MANY_ROWS));
    Walk walk("wide", tiny, few, some, many);
    walk.run_registry(true);
    walk.check_list();
    CHECK(walk.run_count() > 20);
}

namespace {

void check_plans(const Kind& kind, dstd::StringView name) {
    default_runtime();
    const Input tiny(kind, TINY_ROWS);
    const Input some(kind, SOME_ROWS);
    const Input many(kind, MANY_ROWS / 2);
    Walk walk(name, tiny, tiny, some, many);
    walk.run_plans(std::uint64_t{4} << 20);
    walk.check_list();
    CHECK(walk.run_count() > 20);
}

}  // namespace

TEST_CASE("plain blocks of a plan over floats") {
    check_plans(KINDS[2], "plan_floats");
}

TEST_CASE("plain blocks of a plan over texts") {
    check_plans(KINDS[3], "plan_texts");
}

TEST_CASE("each operation runs on one layout at least") {
    default_runtime();
    dstd::Vector<Input> inputs;
    for (const Kind& kind : KINDS) inputs.emplace_back(kind, TINY_ROWS);
    for (std::uint32_t i = 0; i < dftu_op_count(); ++i) {
        const dftu_op_desc* op = dftu_op_at(i);
        if (skipped(op->name)) continue;
        bool was_run = false;
        for (const Input& in : inputs) was_run |= OpCall(op, in).run();
        CHECK_MESSAGE(was_run, op->name << " took no input");
    }
    for (const Entry& e : ENTRIES) {
        bool was_run = false;
        for (const Input& in : inputs) was_run |= e.run(in);
        CHECK_MESSAGE(was_run, e.name << " took no input");
    }
}
