// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SUMMARY_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SUMMARY_H

#include <dftracer/utils/domains/server/viz/event_whole.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

namespace dftracer::utils::domains::server {

/// Activity summary ("mipmap") for the viz overview: one parallel scan folds
/// every event into per-lane time buckets, so density and counter queries need
/// no event scan and no cap. The buckets form a pyramid of levels, each 4x
/// finer than the one above; a request reads the coarsest level whose buckets
/// still fit inside one output pixel. Zooms below the finest level, and
/// filtered queries, scan live.
struct VizSummary {
    /// Level-0 (counter grid) budget: ~60 MB at 20 bytes/cell. Sizes the coarse
    /// time resolution (buckets per lane).
    static constexpr std::size_t MAX_CELLS = 3'000'000;
    static constexpr std::size_t MIN_BUCKETS_PER_LANE = 4'096;
    static constexpr std::size_t MAX_BUCKETS_PER_LANE = 65'536;

    /// Backstop only: memory is bounded by coarsening the time axis, not by
    /// dropping lanes, so this must stay well above any real process/thread
    /// count. Too low and whole hosts vanish from the overview; it bites only a
    /// pathological trace with a unique pid/tid per event.
    static constexpr std::size_t MAX_LANES = 16'384;

    /// Levels below level 0, each 4x finer. The build coarsens the pyramid
    /// rather than exceed MAX_FINE_CELLS. A build with less than a full share
    /// of the memory budget scales these limits down.
    static constexpr std::size_t EXTRA_LEVELS = 3;
    static constexpr std::size_t MAX_FINE_CELLS = 16'000'000;
    static constexpr std::size_t MAX_FINE_BUCKETS = MAX_BUCKETS_PER_LANE
                                                    << (2 * EXTRA_LEVELS);

    struct Cell {
        std::uint32_t count = 0;
        std::uint64_t total = 0;  ///< summed busy time (us)
        std::uint32_t max_dur = 0;
        std::uint32_t name_id = std::numeric_limits<std::uint32_t>::max();
    };

    /// Sparse: `buckets` holds the index of each occupied bucket, ascending,
    /// and is parallel to `cells`.
    struct Lane {
        EventWhole pid = 0;
        EventWhole tid = 0;
        dstd::Vector<std::uint32_t> buckets;
        dstd::Vector<Cell> cells;
    };

    struct Level {
        std::size_t nbuckets = 0;
        double bucket_us = 0;
        dstd::Vector<Lane> lanes;
        /// I/O counter tracks at this resolution, size == nbuckets. Dense and
        /// lane-independent.
        dstd::Vector<double> read_bytes;
        dstd::Vector<double> write_bytes;
        dstd::Vector<double> ops;
    };

    /// Whole-trace aggregate for one grouping key (Analyze panel), precomputed
    /// in the same scan so the panel needs no live scan. Sorted by total desc.
    struct GroupRow {
        dstd::String key;
        std::uint64_t count = 0;
        double total = 0;
        double min = 0;
        double max = 0;
    };

    /// The range [t_begin, t_end) the levels cover, in the trace's unit: the
    /// traced run when the trace has start records, else the whole trace.
    /// @ref long_events holds the records outside it.
    std::uint64_t t_begin = 0;
    std::uint64_t t_end = 0;
    std::size_t nbuckets = 0;   ///< level 0, also the counter grid
    double bucket_us = 0;       ///< level 0
    std::uint64_t max_dur = 0;  ///< longest event seen anywhere

    /// Real ph=2 counter series, sampled sparsely at the finest bucket
    /// resolution (`fine_bucket_us`). Each holds the occupied fine-bucket
    /// indices (ascending) with a per-bucket sum + sample count (mean =
    /// sum/cnt); a request re-buckets them onto its density columns. ph=2 is
    /// rare, so sparse storage keeps this small.
    struct CounterSeriesData {
        dstd::String name;
        dstd::String key;
        dstd::String cat;
        EventWhole pid = 0;  ///< emitting process (0 = node-level, e.g. cpu)
        EventWhole tid = 0;
        dstd::Vector<std::uint32_t> buckets;
        dstd::Vector<double> sum;
        dstd::Vector<std::uint32_t> cnt;
    };
    dstd::Vector<CounterSeriesData> counter_series;
    double fine_bucket_us = 0;  ///< width of a counter_series bucket

    /// Coarsest (== level 0, the counter grid) first, finest last.
    dstd::Vector<Level> levels;

    dstd::Vector<dstd::String> names;  ///< name_id -> name

    /// Precomputed Analyze aggregates, one per @ref
    /// dftracer::utils::dataframe::GroupBy "GroupBy" dimension.
    dstd::Vector<GroupRow> by_name;
    dstd::Vector<GroupRow> by_cat;
    dstd::Vector<GroupRow> by_pid;
    dstd::Vector<GroupRow> by_fhash;

    /// Operation name -> category (first seen), so the UI can label each
    /// operation with its real layer instead of guessing from the name.
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> name_cats;

    /// Every groupable column present in the trace (top-level scalar fields +
    /// args keys), harvested once per distinct event name. Sorted.
    dstd::Vector<dstd::String> columns;

    std::size_t total_files = 0;  ///< distinct files declared by FH metadata
    std::size_t io_files = 0;     ///< subset actually read from or written to

    /// Trace carries ph=3 SELECTIVE-aggregation records. Their individual
    /// events are gone, so the pyramid (built from durations) cannot represent
    /// them; a density request live-scans instead, which is cheap because an
    /// aggregated trace is physically tiny. agg_interval_us is the aggregation
    /// window, and agg_interval_by_pid the window each process declares.
    bool has_aggregated = false;
    double agg_interval_us = 0;
    dstd::Map<EventWhole, double> agg_interval_by_pid;

    /// The start of a process that has metadata only.
    static constexpr std::uint64_t NO_TIME =
        std::numeric_limits<std::uint64_t>::max();

    /// Whether a process that has records at @p a and @p b starts at @p a. A
    /// record without a clock has the time 0, which counts only when there is
    /// no other.
    static bool starts_before(std::uint64_t a, std::uint64_t b) {
        const auto rank = [](std::uint64_t ts) {
            return ts == 0 ? NO_TIME - 1 : ts;
        };
        return rank(a) < rank(b);
    }

    /// Per-process totals for the fork hierarchy. Exact (not bucketed), so the
    /// proctree answers from here identically to a live scan.
    struct ProcRow {
        EventWhole pid = 0;
        EventWhole ppid = NO_ID;           ///< args.ppid, NO_ID when absent
        std::uint64_t first_ts = NO_TIME;  ///< native
        std::uint64_t bytes = 0;
        std::uint64_t io_ops = 0;
        double io_busy = 0;                ///< native
        dstd::String host;                 ///< empty when no record names it
        dstd::String rank;
        /// A path schema's entity value when it is not a number (the pid is
        /// then a hash of it); empty otherwise.
        dstd::String label;
    };
    dstd::Vector<ProcRow> procs;

    /// fork/clone calls that made a process: child is the pid from args.ret, or
    /// NO_ID when the trace does not record it and the parent has to be
    /// inferred by time.
    struct ForkEdge {
        std::uint64_t ts = 0;
        EventWhole pid = 0;
        EventWhole child = NO_ID;
    };
    dstd::Vector<ForkEdge> forks;

    struct AppSpan {
        std::uint64_t begin = 0;
        std::uint64_t end = 0;
        EventWhole pid = 0;
        EventWhole tid = 0;
        /// Set for long_events so folding one back into a cell needs no parse.
        std::uint32_t name_id = std::numeric_limits<std::uint32_t>::max();
        dstd::String json;  ///< absolute ts; normalized per request
    };
    dstd::Vector<AppSpan> app_spans;

    /// Long events and events outside [@ref t_begin, @ref t_end), kept whole
    /// and excluded from every level's cells. The list has every event at
    /// least `long_threshold_us` wide, and can have narrower ones. A request
    /// serves the ones at least one pixel wide as real spans and folds the
    /// rest back into density blocks, which is what a live scan of the window
    /// would do. Whole-trace records past the outside cap fold into the first
    /// cell.
    dstd::Vector<AppSpan> long_events;  ///< ascending by begin
    /// In the trace's own time unit, as the summary reads ts and dur raw.
    double long_threshold_us = 0;

    /// The I/O calls outside [@ref t_begin, @ref t_end), which the counters of
    /// no level hold. A request counts each at its own time; one entry can hold
    /// many calls of the same time.
    struct OutsideIo {
        double ts = 0;
        double read_bytes = 0;
        double write_bytes = 0;
        double calls = 0;
    };
    dstd::Vector<OutsideIo> outside_io;
    static constexpr std::size_t MAX_LONG_EVENTS = 1'000'000;
    static constexpr std::size_t MAX_RESPONSE_SPANS = 100'000;

    /// Absolute-us spans between runs (no lane active, no process alive). Any
    /// present means a multi-run trace the viewer can timelapse-compress.
    dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> idle_gaps;

    std::int64_t bucket_of(double abs_ts) const {
        return bucket_of(abs_ts, bucket_us, nbuckets);
    }

    std::int64_t bucket_of(double abs_ts, double width,
                           std::size_t count) const {
        if (width <= 0) return -1;
        double rel = abs_ts - static_cast<double>(t_begin);
        if (rel < 0) return -1;
        const double b = rel / width;
        return b < static_cast<double>(count)
                   ? static_cast<std::int64_t>(b)
                   : static_cast<std::int64_t>(count) - 1;
    }

    /// A cell straddling a column boundary is split by overlap, which assumes
    /// its events are spread evenly; asking for several cells per column keeps
    /// what that assumption costs down to a few percent.
    static constexpr double CELLS_PER_PIXEL = 8;

    /// Coarsest level fine enough to answer at `threshold` (one output pixel),
    /// or null when even the finest is too coarse.
    const Level* level_for(double threshold) const {
        const Level* best = nullptr;
        const Level* fallback = nullptr;
        for (const auto& l : levels) {
            if (l.bucket_us <= 0 || l.bucket_us > threshold) continue;
            if (fallback == nullptr || l.bucket_us > fallback->bucket_us)
                fallback = &l;
            if (l.bucket_us <= threshold / CELLS_PER_PIXEL &&
                (best == nullptr || l.bucket_us > best->bucket_us))
                best = &l;
        }
        return best != nullptr ? best : fallback;
    }
};

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SUMMARY_H
