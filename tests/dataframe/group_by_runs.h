// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_GROUP_BY_RUNS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_GROUP_BY_RUNS_H

#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/peak_sampler.h>
#include <dftracer/utils/dataframe/internal/byte_writer.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <span_list.h>
#include <spill_folders.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <utility>

// Runs of the group-by operator on a chosen number of threads, with what the
// operator counted. For builds with DFTRACER_UTILS_TEST_PROBES.
namespace dftracer::utils::dataframe::group_runs {

/// The columns of `f`, FLAT, as a morsel.
inline Morsel flat_morsel(const DataFrame& f) {
    auto made = dftu_utils_test::ok(lazy_internal::morsel_of({}, f));
    return std::move(*made);
}

inline constexpr std::size_t MIB = std::size_t{1} << 20;

inline thread_local bool t_in_pool = false;

// A pool of `count` threads of its own, so that a fold runs on exactly as many
// threads as the case asks for.
struct Threads {
    explicit Threads(std::size_t threads) : count(threads) {
        set_parallel_backend(
            [](void* self, std::int64_t n, std::int64_t grain,
               void (*body)(void*, std::int64_t, std::int64_t), void* ctx) {
                const std::int64_t step = std::max<std::int64_t>(1, grain);
                auto& backend = *static_cast<Threads*>(self);
                if (backend.on_pass) backend.on_pass(n);
                const std::size_t want = backend.count;
                std::atomic<std::int64_t> next{0};
                auto work = [&] {
                    const bool before = t_in_pool;
                    t_in_pool = true;
                    for (std::int64_t b = next.fetch_add(step); b < n;
                         b = next.fetch_add(step))
                        body(ctx, b, std::min(n, b + step));
                    t_in_pool = before;
                };
                dstd::Vector<dstd::Thread> pool;
                if (!t_in_pool && n > step)
                    for (std::size_t t = 1; t < want; ++t)
                        pool.emplace_back(work);
                work();
                for (dstd::Thread& t : pool) t.join();
            },
            this,
            [](void* self) { return static_cast<Threads*>(self)->count; });
    }
    ~Threads() { install_runtime_parallel_backend(); }
    Threads(const Threads&) = delete;
    Threads& operator=(const Threads&) = delete;
    std::size_t count;
    dstd::Function<void(std::int64_t)> on_pass;
};

// The system heap takes no hard cap, so nothing is refused on it.
inline bool cap_holds() {
    if (memory::config().backend == memory::Backend::System) return false;
    REQUIRE(memory::explicit_hard_cap() != 0);
    return true;
}

// What the runs of this guard's life are made to do.
struct Forced {
    Forced() { ops::group_by_probe().most_asks = 0; }
    ~Forced() {
        ops::GroupByProbe& probe = ops::group_by_probe();
        probe.refuse_at = ops::GroupByProbe::NONE;
        probe.refusals = 0;
        probe.spill_at = ops::GroupByProbe::NONE;
        ops::group_by_probe().max_depth = -1;
        ops::group_by_probe().sort_bytes = 0;
        ops::group_by_probe().piece_limit = 0;
        ops::group_by_probe().refused_outputs = 0;
        ops::group_by_probe().refused_merges = 0;
        ops::group_by_probe().refused_samples = 0;
        ops::group_by_probe().output_room = 0;
    }
    Forced(const Forced&) = delete;
    Forced& operator=(const Forced&) = delete;
};

struct Counts {
    std::uint64_t runs = ops::group_by_probe().runs;
    std::uint64_t partials = ops::group_by_probe().partials;
    std::uint64_t written = ops::group_by_probe().states_written;
    std::uint64_t sliced = ops::group_by_probe().sliced_groups;
    std::uint64_t slices = ops::group_by_probe().slices;
    std::uint64_t sorted = ops::group_by_probe().sorted_parts;
    std::uint64_t sort_runs = ops::group_by_probe().sorted_runs;
    std::uint64_t folds = ops::group_by_probe().folds;
    std::uint64_t rows = ops::group_by_probe().rows;
    std::uint64_t splits = ops::group_by_probe().splits;
    std::uint64_t spills = ops::group_by_probe().spills;
    std::uint64_t blobs_written = ops::group_by_probe().blobs_written;
    std::uint64_t blobs_read = ops::group_by_probe().blobs_read;

    Counts since() const {
        Counts now;
        now.runs -= runs;
        now.partials -= partials;
        now.written -= written;
        now.sliced -= sliced;
        now.slices -= slices;
        now.sorted -= sorted;
        now.sort_runs -= sort_runs;
        now.folds -= folds;
        now.rows -= rows;
        now.splits -= splits;
        now.spills -= spills;
        now.blobs_written -= blobs_written;
        now.blobs_read -= blobs_read;
        return now;
    }
};

// A frame given in morsels of the sizes in `cuts`, the last one again and
// again. `hook` runs before each morsel, and its error ends the read.
class Cut final : public Source {
   public:
    using Hook = dstd::Function<dstd::Result<void>(std::int64_t)>;

    Cut(DataFrame frame, dstd::Vector<std::int64_t> cuts, Hook hook = {})
        : frame_(std::move(frame)),
          cuts_(std::move(cuts)),
          hook_(std::move(hook)) {}

    Schema schema() const override {
        Schema out;
        for (std::size_t c = 0; c < frame_.columns.size(); ++c)
            out.fields.push_back(Field{dstd::String(frame_.names[c].view()),
                                       frame_.columns[c].data_type(), true});
        return out;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult out;
        out.filters.assign(req.filters.size(), Pushed::No);
        dstd::Vector<std::size_t> pick;
        for (const dstd::String& name : req.projection)
            for (std::size_t c = 0; c < frame_.names.size(); ++c)
                if (frame_.names[c].view() == name) pick.push_back(c);
        if (req.projection.empty())
            for (std::size_t c = 0; c < frame_.names.size(); ++c)
                pick.push_back(c);
        out.cursor = dstd::make_unique<Rows>(*this, std::move(pick));
        return out;
    }

   private:
    class Rows final : public Cursor {
       public:
        Rows(const Cut& from, dstd::Vector<std::size_t> pick) : from_(from) {
            all_.rows = from.frame_.num_rows();
            for (const std::size_t c : pick)
                all_.columns.push_back(from.frame_.columns[c].share());
        }
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (from_.hook_) {
                auto let = from_.hook_(static_cast<std::int64_t>(morsel_));
                if (!let) co_return let.error();
            }
            if (at_ >= all_.rows) co_return MorselResult(dstd::nullopt);
            const std::int64_t rows = std::min(
                from_.cuts_[std::min(morsel_++, from_.cuts_.size() - 1)],
                all_.rows - at_);
            auto cut = lazy_internal::try_slice_morsel(all_, at_, rows);
            if (!cut) co_return cut.error();
            Morsel out = std::move(*cut);
            out.rows = rows;
            out.batch_index = -1;
            out.ids = RowIds::None;
            at_ += rows;
            co_return MorselResult(std::move(out));
        }

       private:
        const Cut& from_;
        Morsel all_;
        std::int64_t at_ = 0;
        std::size_t morsel_ = 0;
    };

    DataFrame frame_;
    dstd::Vector<std::int64_t> cuts_;
    Hook hook_;
};

inline LazyFrame scan(const DataFrame& frame, dstd::Vector<std::int64_t> cuts,
                      Cut::Hook hook = {}) {
    return LazyFrame::scan(dstd::make_shared<Cut>(
        frame.share(), std::move(cuts), std::move(hook)));
}

inline GroupAgg agg(Agg op, dstd::StringView column, dstd::StringView out,
                    double param = 0.0, dstd::StringView by = {}) {
    GroupAgg a;
    a.op = op;
    a.column = dstd::String(column);
    a.out = dstd::String(out);
    a.param = param;
    a.by = dstd::String(by);
    return a;
}

inline const dstd::Vector<dstd::String>& by_k() {
    static const dstd::Vector<dstd::String> KEYS{"k"};
    return KEYS;
}

inline dstd::Result<DataFrame> collected(const LazyFrame& plan,
                                         std::int64_t batch) {
    return default_runtime().submit(plan.collect(batch)).get();
}

inline DataFrame by_key(const DataFrame& f) {
    return dftu_utils_test::ok(f.sort_by("k", false));
}

// Every byte of every column, so also the order and the types.
inline void check_same(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.columns.size() == want.columns.size());
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        ByteWriter a, b;
        REQUIRE(spill::put_series(a, got.columns[c].materialize()).has_value());
        REQUIRE(
            spill::put_series(b, want.columns[c].materialize()).has_value());
        INFO("column " << want.names[c].view().data());
        CHECK(dftu_utils_test::text_of(a) == dftu_utils_test::text_of(b));
    }
}

// The spill directory of this guard's life.
struct SpillDir {
    dstd::TempDir dir;
    dftu_utils_test::ScopedEnv var;
    explicit SpillDir(dstd::PathView parent = dstd::fs::temp_directory())
        : dir(dftu_utils_test::make_temp_dir("dftu_group_op_", parent)),
          var("DFTRACER_UTILS_SPILL_DIR", dir.path()) {}
    SpillDir(const SpillDir&) = delete;
    SpillDir& operator=(const SpillDir&) = delete;
    bool empty() const { return dftu_utils_test::list_dir(dir.path()).empty(); }
};

// Takes all of the hard cap but `room` bytes.
inline dstd::Vector<memory::Reservation> leave_only(std::size_t room) {
    memory::Pool& pool = memory::detail::current_pool();
    // Freed pages that other threads keep are no free room.
    memory::detail::trim(memory::detail::Mode::All);
    auto left = pool.try_reserve(room);
    for (; !left && room != 0; room /= 2) left = pool.try_reserve(room / 2);
    dstd::Vector<memory::Reservation> taken;
    for (std::size_t bytes = 256 * MIB; bytes > MIB / 32;)
        if (auto hold = pool.try_reserve(bytes))
            taken.push_back(std::move(hold));
        else
            bytes /= 2;
    return taken;
}

// Its memory has the budget `settled` when that is given. With 0 it does not
// know of the operator, so each write asks for all its room.
inline dstd::UniquePtr<ops::GroupByOp> group_op(
    const DataFrame& in, dstd::Vector<GroupAgg> aggs, std::uint64_t budget,
    ops::KeyRange range = {}, dstd::Optional<std::uint64_t> settled = {}) {
    ops::GroupBySpec spec;
    for (const dstd::SharedString& name : in.names)
        spec.columns.emplace_back(name.view());
    spec.keys = by_k();
    spec.aggs = std::move(aggs);
    spec.range = range;
    const auto memory =
        dstd::make_shared<ops::GroupMemory>(settled ? *settled : budget, false);
    auto op = dftu_utils_test::ok(
        ops::GroupByOp::bind(std::move(spec), budget, memory));
    if (settled && *settled == 0) memory->remove(*op);
    return op;
}

// Folds `batch` into `op`, the rows of morsel z from the number row_base[z] on.
inline dstd::Result<void> fold_rows(ops::GroupByOp& op,
                                    dstd::Span<const Morsel> batch,
                                    dstd::Span<const std::int64_t> row_base) {
    for (std::size_t z = 0; z < batch.size(); ++z) {
        Morsel m;
        m.rows = batch[z].rows;
        for (const Series& c : batch[z].columns) m.columns.push_back(c.share());
        m.set_row_id(row_base[z]);
        if (op.take(std::move(m)) && z + 1 < batch.size()) continue;
        auto folded = op.advance(false);
        if (!folded.has_value()) return folded.error();
    }
    return {};
}

// A key whose group goes to disk in the same part as that of key 0. The caller
// has a SpillDir.
inline std::int64_t key_beside_zero() {
    const double values[] = {1.0, 2.0};
    for (std::int64_t other = 1;; ++other) {
        const std::int64_t keys[] = {0, other};
        const DataFrame in = test_types::frame(
            {"k", "v"}, Series::flat_i64(keys, 2), Series::flat_f64(values, 2));
        const auto op = group_op(in, {agg(Agg::Sum, "v", "s")}, MIB);
        Morsel rows;
        rows.rows = 2;
        for (const Series& c : in.columns) rows.columns.push_back(c.share());
        const std::int64_t base[] = {0};
        dftu_utils_test::ok(
            fold_rows(*op, dstd::Span<const Morsel>(&rows, 1), base));
        static_cast<void>(dftu_utils_test::ok(op->spill()));
        // A pull of one group reads one part.
        if (dftu_utils_test::ok(op->finish_next(1))->num_rows() == 2)
            return other;
    }
}

/// A part never splits, and its sort has the least room that it can go with.
struct OneLevel : Forced {
    explicit OneLevel(std::uint64_t sort_bytes = 1) {
        ops::group_by_probe().max_depth = 0;
        ops::group_by_probe().sort_bytes = sort_bytes;
    }
};

inline const dstd::Vector<dstd::String> NO_KEYS{};

/// The groups of a plan in the order of their keys.
inline dstd::Result<DataFrame> lazy_groups(const DataFrame& in,
                                           dstd::Span<const dstd::String> keys,
                                           dstd::Vector<GroupAgg> aggs,
                                           std::uint64_t budget) {
    dstd::Vector<dstd::String> by(keys.begin(), keys.end());
    auto got = collected(scan(in, {1000})
                             .group_by(std::move(by), std::move(aggs))
                             .memory_budget(budget),
                         4096);
    if (!got || keys.empty()) return got;
    return by_key(*got);
}

/// The same groups of the table in memory.
inline DataFrame table_groups(const DataFrame& in,
                              dstd::Span<const dstd::String> keys,
                              dstd::Span<const GroupAgg> aggs) {
    using dftu_utils_test::ok;
    return keys.empty() ? ok(in.reduce(aggs))
                        : by_key(ok(in.group_by(keys, aggs)));
}

/// Checks that the one group of all rows is sorted on disk one time, and keeps
/// to `budget` until it leaves.
inline void check_one_group_peak(const DataFrame& in,
                                 dstd::Span<const GroupAgg> aggs,
                                 std::int64_t morsel, std::size_t budget) {
    const DataFrame want = table_groups(in, NO_KEYS, aggs);
    const SpillDir dir;
    std::size_t start = 0;
    dstd::Optional<dftu_utils_test::PeakSampler> sampler;
    const LazyFrame plan = scan(in, {morsel},
                                [&](std::int64_t i) -> dstd::Result<void> {
                                    if (i == 0) {
                                        start = dftu_utils_test::live();
                                        sampler.emplace();
                                    }
                                    return {};
                                })
                               .group_by(NO_KEYS, {aggs.begin(), aggs.end()})
                               .memory_budget(budget);
    const Counts before;
    const DataFrame got = dftu_utils_test::ok(collected(plan, morsel));
    const std::size_t most = sampler->stop() - start;
    CAPTURE(most);
    CHECK(most <= budget * 5 / 4);
    CHECK(before.since().sorted == 1);
    check_same(got, want);
}

/// Fills the first folder, which sends the files of the one group to the next,
/// and lets the second one fail from then on.
inline void fill_folders(dftu_utils_test::SpillFolders& folders,
                         const DataFrame& in, dstd::Span<const GroupAgg> aggs,
                         std::uint64_t budget, const DataFrame& want) {
    folders.first.room = 16 << 10;
    check_same(dftu_utils_test::ok(lazy_groups(
                   in, NO_KEYS, {aggs.begin(), aggs.end()}, budget)),
               want);
    CHECK(folders.first.refused > 0);
    folders.second.error = EIO;
}

}  // namespace dftracer::utils::dataframe::group_runs

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_GROUP_BY_RUNS_H
