// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/domains/server/json_builder.h>
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/signal_handler.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz/density.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/domains/server/viz/summary_build.h>
#include <dftracer/utils/domains/server/viz_api.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/errc.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/view.h>
#include <simdjson.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <mutex>
#include <numeric>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

coro::CoroTask<dstd::Result<dstd::Vector<dstd::String>>> collect_records(
    const View& v, std::size_t slots) {
    using Records = dstd::Vector<dstd::String>;
    // Named callbacks, not temporaries in the co_await: GCC 11-12 destroy
    // such temporaries twice.
    dstd::Function<void(Records&, dstd::Span<const dstd::StringView>)> fold =
        [](Records& a, dstd::Span<const dstd::StringView> evs) {
            for (auto ev : evs) a.emplace_back(ev);
        };
    dstd::Function<Records(Records&&, Records&&)> combine = [](Records&& x,
                                                               Records&& y) {
        for (auto& e : y) x.push_back(std::move(e));
        return std::move(x);
    };
    auto mapped = co_await v.map_batches<Records>(std::move(fold),
                                                  std::move(combine), slots);
    if (!mapped) co_return mapped.error();
    co_return std::move(mapped->value);
}

// --- Activity summary ("mipmap") build -------------------------------------
// Cells are shared and updated with relaxed atomics with no per-event lock:
// workers scan disjoint checkpoint (time) ranges, so they touch mostly-disjoint
// buckets. Only first-time lane and name creation take a brief lock.

dstd::StringView file_hash_of(simdjson::dom::element root, dstd::String& hold) {
    auto value = find_path(root, "fhash");
    if (!value)
        if (auto args = find_args(root)) value = find_path(*args, "fhash");
    if (!value) return {};
    if (value->is_string()) return value->get_string().value_unsafe();
    hold = scalar_text(*value);
    return hold;
}

namespace {

template <class Parts, class Out>
void merge_parts(Parts& parts, Out& out) {
    dftracer::utils::dstd::StringViewMap<dstd::String> merged;
    for (auto& part : parts)
        for (auto& kv : part) merged.emplace(kv.first, kv.second);
    out.reserve(merged.size());
    for (auto& kv : merged) out.emplace_back(kv.first, kv.second);
}

void merge_cell(VizSummary::Cell& dst, const VizSummary::Cell& src) {
    dst.count += src.count;
    dst.total += src.total;
    if (src.max_dur > dst.max_dur) {
        dst.max_dur = src.max_dur;
        dst.name_id = src.name_id;
    }
}

using KeyedCells = dstd::Vector<dstd::Pair<std::uint64_t, VizSummary::Cell>>;

std::uint64_t cell_key(std::uint32_t lane, std::uint64_t bucket) {
    return (static_cast<std::uint64_t>(lane) << 32) | bucket;
}

// The key of the bucket 4^`steps` times wider that holds the bucket of `key`.
std::uint64_t wider_key(std::uint64_t key, unsigned steps) {
    return cell_key(static_cast<std::uint32_t>(key >> 32),
                    (key & 0xFFFFFFFFULL) >> (2 * steps));
}

// Folds sorted cells into buckets 4^`steps` times wider, in place. The order
// stays because the lane is in the high bits.
void fold_sorted(KeyedCells& cells, unsigned steps) {
    std::size_t out = 0;
    for (const auto& [key, cell] : cells) {
        const std::uint64_t k = wider_key(key, steps);
        if (out > 0 && cells[out - 1].first == k)
            merge_cell(cells[out - 1].second, cell);
        else
            cells[out++] = {k, cell};
    }
    cells.resize(out);
}

void sort_by_key(KeyedCells& cells) {
    std::sort(cells.begin(), cells.end(),
              [](const auto& x, const auto& y) { return x.first < y.first; });
}

// One worker's sparse cells at the finest level, keyed by lane and bucket.
// `demote` coarsens the whole accumulator by 4x when it outgrows its budget;
// since every level is an exact 4:1 fold of the one below, workers can sit at
// different depths and still merge.
struct FineAcc {
    dstd::HashMap<std::uint64_t, VizSummary::Cell> cells;
    unsigned demote = 0;

    void add(std::uint32_t lane, std::uint64_t bucket, double dur,
             std::uint32_t name_id) {
        auto& c = cells[cell_key(lane, bucket >> (2 * demote))];
        c.count += 1;
        c.total += static_cast<std::uint64_t>(dur < 0 ? 0 : dur);
        std::uint32_t d = dur >= 4294967295.0
                              ? 4294967295u
                              : static_cast<std::uint32_t>(dur < 0 ? 0 : dur);
        if (d > c.max_dur || c.count == 1) {
            c.max_dur = d;
            c.name_id = name_id;
        }
    }

    void coarsen() {
        KeyedCells flat = std::move(cells).extract();
        sort_by_key(flat);
        fold_sorted(flat, 1);
        cells.replace(std::move(flat));
        ++demote;
    }
};

// Bytes at the peak of a build: a cell sits in a hash table with room to grow,
// then in the merge next to its level. A counter bucket has three values in the
// shared lists and three in the level.
constexpr std::size_t CELL_BYTES = 96;
constexpr std::size_t COUNTER_BUCKET_BYTES = 6 * sizeof(double);
constexpr std::size_t FULL_BUILD_BYTES =
    VizSummary::MAX_FINE_CELLS * CELL_BYTES +
    VizSummary::MAX_FINE_BUCKETS * COUNTER_BUCKET_BYTES;
constexpr std::size_t MIN_BUILD_BYTES = FULL_BUILD_BYTES / 64;

// The part of a full build that half of the memory budget has room for now.
// The cell and bucket limits shrink by it, so a small budget gives wider
// buckets and never fewer events. Many lanes can take more, as level 0 keeps
// MIN_BUCKETS_PER_LANE. The reservation is given back, as the heap counts.
double build_share() {
    std::size_t bytes =
        std::min(memory::detail::Manager::get().budget() / 2, FULL_BUILD_BYTES);
    while (bytes > MIN_BUILD_BYTES &&
           !memory::detail::current_pool().try_reserve(bytes))
        bytes /= 2;
    return static_cast<double>(std::max(bytes, MIN_BUILD_BYTES)) /
           static_cast<double>(FULL_BUILD_BYTES);
}

void atomic_add_double(std::atomic<double>& a, double v) {
    double cur = a.load(std::memory_order_relaxed);
    while (!a.compare_exchange_weak(cur, cur + v, std::memory_order_relaxed)) {
    }
}

struct SumBuild {
    explicit SumBuild(const TraceFields& f) : fields(f) {}
    const TraceFields& fields;
    std::size_t nb = 0;         // level 0 (counter grid)
    double bucket_us = 1;
    unsigned extra_levels = 0;  // levels below level 0
    std::size_t nb_fine = 0;    // finest level, before any coarsening
    double fine_bucket_us = 1;
    // Only events at least this wide are kept whole in `long_evs`; narrower
    // ones fold into cells and a request finds them by scanning back at most
    // this far. A fraction of the span keeps the list bounded without a
    // per-bucket quota.
    double enc_threshold_us = 1;
    std::size_t max_lanes = 0;
    std::size_t fine_cell_cap = 0;  // per worker
    std::size_t long_cap = 0;       // per worker
    std::uint64_t t0 = 0;
    // The levels cover [t0, t1), the traced run when one is known. A record
    // whose whole time is before t0 or at t1 or later is kept whole in
    // `long_evs` instead.
    std::uint64_t t1 = 0;

    bool outside_levels(double ts) const {
        const double whole = std::floor(ts);
        return whole < static_cast<double>(t0) ||
               whole >= static_cast<double>(t1);
    }
    bool narrowed = false;
    // Past this many records outside the levels, the build starts again over
    // the whole trace.
    std::size_t outside_cap = 0;
    std::atomic<std::size_t> outside_count{0};

    std::mutex lane_mtx;
    dstd::HashMap<PidTid, std::uint32_t, PidTidHash> lane_of;
    dstd::Vector<PidTid> lane_keys;

    dstd::Vector<std::atomic<double>> cread;
    dstd::Vector<std::atomic<double>> cwrite;
    dstd::Vector<std::atomic<double>> cops;
    std::atomic<std::uint64_t> gmax_dur{0};

    std::atomic<bool> has_aggregated{false};
    std::atomic<double> agg_interval_us{
        0};  // cfg.trace_interval_ms, if declared
    // Per-worker window each process declares, us.
    dstd::Vector<dstd::HashMap<std::int64_t, double>> agg_window;
    // Per-worker latest event end of each pid, raw. It ends the span of a
    // process whose end record is missing.
    dstd::Vector<dstd::HashMap<std::int64_t, double>> pid_last;

    std::mutex name_mtx;
    dftracer::utils::dstd::StringViewMap<std::uint32_t> name_of;
    dstd::Vector<dstd::String> names;

    // Per-worker caches so the hot path never locks.
    dstd::Vector<dstd::HashMap<PidTid, std::uint32_t, PidTidHash>> lane_cache;
    dstd::Vector<dftracer::utils::dstd::StringViewMap<std::uint32_t>>
        name_cache;

    // Per-worker simdjson parser + reusable buffer. Frame-local (owned here,
    // constructed on the caller's thread) rather than thread_local, which a
    // coroutine running on a pool thread leaves zero-initialised.
    dstd::Vector<dftracer::utils::json::RecordParser> parsers;
    dstd::Vector<dstd::String> parse_bufs;

    dstd::Vector<FineAcc> fine;

    // Per-worker Analyze aggregates (no lock); merged single-threaded after the
    // scan. One map per GroupBy dimension.
    dstd::Vector<NameMap> g_name, g_cat, g_pid, g_fhash;

    // Per-worker FH resolution (file-hash -> path) from metadata records, so
    // the "By file" grouping can show real paths without depending on the
    // client.
    dstd::Vector<dftracer::utils::dstd::StringViewMap<dstd::String>> fh_parts;

    dstd::Vector<dftracer::utils::dstd::StringViewMap<dstd::String>> sh_parts;
    dstd::Vector<dstd::HashMap<std::int64_t, dstd::String>> app_start, app_end;

    // Per-pid application name from the CM "app" config record. Traces that put
    // the app name in CM (not the start event's exec_hash) rely on this for the
    // synthetic app-span label.
    dstd::Vector<dstd::HashMap<std::int64_t, dstd::String>> cm_app;

    // Per-worker events at least one finest-level bucket wide, kept whole (see
    // VizSummary::long_events).
    dstd::Vector<dstd::Vector<VizSummary::AppSpan>> long_evs;
    dstd::Vector<std::size_t> long_outside;  // per worker, in long_evs
    dstd::Vector<dstd::Vector<VizSummary::OutsideIo>> outside_io;
    // Per worker, at least the width of each long event that went to a cell.
    dstd::Vector<double> long_dropped;

    // Per-worker column discovery: distinct column names, and the event names
    // already harvested (schema is per event name).
    dstd::Vector<dftracer::utils::dstd::StringViewSet> cols, col_seen;

    // Per-worker operation-name -> category (first seen); merged after the scan
    // into VizSummary::name_cats for real layer labels.
    dstd::Vector<dftracer::utils::dstd::StringViewMap<dstd::String>> name_cat;

    // Per-worker file-hashes seen on a read/write op (files with real data
    // I/O).
    dstd::Vector<dftracer::utils::dstd::StringViewSet> io_fh;

    // Per-worker process-hierarchy state (see VizSummary::procs), keyed by pid
    // so it stays small however many events a process emits.
    struct ProcPart : VizSummary::ProcRow {
        // When `ppid` was recorded. The first record counts, because a process
        // id can come again, and of two at one time the smaller parent.
        std::uint64_t ppid_ts = VizSummary::NO_TIME;
        dstd::Vector<dstd::String> host_hashes;

        void add_time(std::uint64_t ts) {
            if (VizSummary::starts_before(ts, first_ts)) first_ts = ts;
        }
        void add_parent(std::uint64_t ts, std::int64_t parent) {
            if (VizSummary::starts_before(ts, ppid_ts) ||
                (ts == ppid_ts && parent < ppid)) {
                ppid_ts = ts;
                ppid = parent;
            }
        }
    };
    dstd::Vector<dstd::HashMap<std::int64_t, ProcPart>> procs;
    dstd::Vector<dstd::Vector<VizSummary::ForkEdge>> forks;
    dstd::Vector<dftracer::utils::dstd::StringViewMap<dstd::String>> hh_parts;

    // Per-worker ph=2 counter samples: series key ("name\x1fkey") -> its
    // family cat + a sparse map of fine-bucket -> {sum, count}. ph=2 is rare,
    // so this stays small; merged after the scan into
    // VizSummary::counter_series.
    struct CtrAccum {
        dstd::String cat;
        std::int64_t pid = 0;
        std::int64_t tid = 0;
        dstd::HashMap<std::uint32_t, dstd::Pair<double, std::uint32_t>> byb;
    };
    dstd::Vector<dstd::HashMap<dstd::String, CtrAccum>> c_series;

    // Series identity includes pid/tid so a per-process counter keeps one
    // series per emitter (node-level counters emit under pid 0).
    void fold_counter_sample(std::size_t w, dstd::StringView name,
                             dstd::StringView key, dstd::StringView cat,
                             std::int64_t pid, std::int64_t tid,
                             std::uint32_t bucket, double val) {
        dstd::String sk;
        dstd::String pids = dstd::to_string(pid);
        dstd::String tids = dstd::to_string(tid);
        sk.reserve(name.size() + key.size() + pids.size() + tids.size() + 3);
        sk.append(name).push_back('\x1f');
        sk.append(key).push_back('\x1f');
        sk.append(pids).push_back('\x1f');
        sk.append(tids);
        auto& acc = c_series[w][sk];
        if (acc.cat.empty()) acc.cat.assign(cat);
        acc.pid = pid;
        acc.tid = tid;
        auto& bc = acc.byb[bucket];
        bc.first += val;
        bc.second += 1;
    }

    ProcPart& proc_of(std::size_t w, std::int64_t pid) {
        auto& m = procs[w];
        auto it = m.find(pid);
        if (it == m.end()) {
            it = m.emplace(pid, ProcPart{}).first;
            it->second.pid = pid;
        }
        return it->second;
    }

    static constexpr std::uint32_t NO_LANE =
        std::numeric_limits<std::uint32_t>::max();

    static dstd::String owned_key(dstd::StringView k) {
        return dstd::String(k);
    }
    static PidTid owned_key(const PidTid& k) { return k; }

    // The id of `key` in the shared map `of`, through the worker's `cache`.
    // `add` makes a new id, or gives NO_LANE when none is left.
    template <class Cache, class Map, class Key, class Add>
    static std::uint32_t shared_id(Cache& cache, std::mutex& mtx, Map& of,
                                   const Key& key, Add&& add) {
        auto ci = cache.find(key);
        if (ci != cache.end()) return ci->second;
        std::lock_guard<std::mutex> lk(mtx);
        auto it = of.find(key);
        std::uint32_t id;
        if (it != of.end()) {
            id = it->second;
        } else {
            id = add();
            if (id == NO_LANE) return id;
            of.emplace(owned_key(key), id);
        }
        cache.emplace(owned_key(key), id);
        return id;
    }

    std::uint32_t get_lane(std::size_t w, std::int64_t pid, std::int64_t tid) {
        const PidTid key{pid, tid};
        return shared_id(
            lane_cache[w], lane_mtx, lane_of, key, [&]() -> std::uint32_t {
                if (lane_keys.size() >= max_lanes) return NO_LANE;
                lane_keys.push_back(key);
                return static_cast<std::uint32_t>(lane_keys.size() - 1);
            });
    }

    // The fine bucket of `ts`, clamped to the first and last ones; -1 for a
    // negative time or NaN.
    std::int64_t fine_bucket_of(double ts) const {
        if (!(ts >= 0)) return -1;
        const auto bucket = saturate_i64(
            std::floor((ts - static_cast<double>(t0)) / fine_bucket_us));
        if (bucket < 0) return 0;
        return std::min(bucket, static_cast<std::int64_t>(nb_fine) - 1);
    }

    // Where the build counts a record of time `ts`.
    enum class Place { Dropped, Levels, Outside, FirstCell };
    Place place_of(double ts) {
        if (fine_bucket_of(ts) < 0) return Place::Dropped;
        if (!outside_levels(ts)) return Place::Levels;
        if (outside_count.fetch_add(1, std::memory_order_relaxed) < outside_cap)
            return Place::Outside;
        // Past the cap a pass over the run is dropped, so it stops keeping
        // records. Over the whole trace only records at time 0 lie outside;
        // past the cap they fold into the first cell.
        return narrowed ? Place::Dropped : Place::FirstCell;
    }

    // Counts the bytes and the call of a POSIX/STDIO/IO record.
    void count_io(std::size_t w, const IoRecord& io, dstd::StringView fhash,
                  double ts, Place place) {
        if (!io.counted || place == Place::Dropped) return;
        const auto read = static_cast<double>(io.bytes.read);
        const auto write = static_cast<double>(io.bytes.write);
        if ((read > 0 || write > 0) && !fhash.empty() &&
            io_fh[w].find(fhash) == io_fh[w].end())
            io_fh[w].emplace(dstd::String(fhash));
        if (place != Place::Levels) {
            // Over the whole trace each one is at time 0, so past the cap too
            // a worker keeps one entry.
            auto& calls = outside_io[w];
            if (calls.empty() || calls.back().ts != ts) calls.push_back({ts});
            calls.back().read_bytes += read;
            calls.back().write_bytes += write;
            calls.back().calls += 1;
            return;
        }
        // Counters live at the finest resolution and are folded down to the
        // coarser levels afterwards, so a zoomed-in counter track needs no live
        // scan.
        const auto bucket = static_cast<std::size_t>(fine_bucket_of(ts));
        atomic_add_double(cops[bucket], 1.0);
        if (write > 0) atomic_add_double(cwrite[bucket], write);
        if (read > 0) atomic_add_double(cread[bucket], read);
    }

    // Fold an event into the worker's cells, coarsening when over budget.
    void fold_cell(std::size_t w, std::uint32_t lane, double ts, double dur,
                   std::uint32_t name_id) {
        auto& acc = fine[w];
        double rel = (ts - static_cast<double>(t0)) / fine_bucket_us;
        auto bucket = rel <= 0 ? 0 : static_cast<std::uint64_t>(rel);
        if (bucket >= nb_fine) bucket = nb_fine - 1;
        acc.add(lane, bucket, dur, name_id);
        while (acc.cells.size() > fine_cell_cap && acc.demote < extra_levels)
            acc.coarsen();
    }

    std::uint64_t coarse_bucket(std::uint64_t ts) const {
        double rel =
            (static_cast<double>(ts) - static_cast<double>(t0)) / bucket_us;
        if (rel <= 0) return 0;
        auto bk = static_cast<std::uint64_t>(rel);
        return bk >= nb ? nb - 1 : bk;
    }

    // A backstop for a trace with too many enclosers: keep the `cap` widest
    // records of `lv` that lie inside the levels and fold the rest into
    // worker `w`'s cells. Records outside the levels stay; `outside_cap`
    // bounds them.
    void keep_widest_long(std::size_t w, dstd::Vector<VizSummary::AppSpan>& lv,
                          std::size_t cap) {
        const auto inside = std::partition(
            lv.begin(), lv.end(), [this](const VizSummary::AppSpan& a) {
                return outside_levels(static_cast<double>(a.begin));
            });
        if (static_cast<std::size_t>(lv.end() - inside) <= cap) return;
        const auto keep = inside + static_cast<std::ptrdiff_t>(cap);
        std::nth_element(
            inside, keep, lv.end(),
            [](const VizSummary::AppSpan& a, const VizSummary::AppSpan& x) {
                return a.end - a.begin > x.end - x.begin;
            });
        for (auto it = keep; it != lv.end(); ++it) {
            long_dropped[w] = std::max(
                long_dropped[w],
                static_cast<double>(it->end - it->begin) + listed_error(*it));
            auto lane = get_lane(w, it->pid, it->tid);
            if (lane != NO_LANE)
                fold_cell(w, lane, static_cast<double>(it->begin),
                          static_cast<double>(it->end - it->begin),
                          it->name_id);
        }
        lv.erase(keep, lv.end());
    }

    void push_long(std::size_t w, VizSummary::AppSpan&& span, bool outside) {
        auto& lv = long_evs[w];
        lv.push_back(std::move(span));
        if (outside) ++long_outside[w];
        if (lv.size() - long_outside[w] > long_cap * 2)
            keep_widest_long(w, lv, long_cap);
    }

    std::uint32_t intern(std::size_t w, dstd::StringView name) {
        return shared_id(
            name_cache[w], name_mtx, name_of, name, [&]() -> std::uint32_t {
                names.emplace_back(name);
                return static_cast<std::uint32_t>(names.size() - 1);
            });
    }
};

template <class T>
static void atomic_max(std::atomic<T>& a, T v) {
    T cur = a.load(std::memory_order_relaxed);
    while (v > cur &&
           !a.compare_exchange_weak(cur, v, std::memory_order_relaxed)) {
    }
}

// Fold one (key, dur) sample into a group aggregate, mirroring fold_event.
static void fold_group(NameMap& m, dstd::StringView key, double dur) {
    auto it = m.find(key);
    if (it == m.end()) {
        it = m.emplace(dstd::String(key), NameStat{}).first;
        it->second.min = dur;
        it->second.max = dur;
    } else {
        it->second.min = std::min(it->second.min, dur);
        it->second.max = std::max(it->second.max, dur);
    }
    it->second.count += 1;
    it->second.total += dur;
}

// Record the window a process declares. Two processes on different hosts can
// share a pid; a pid seen with two windows gets NaN and takes the trace's.
static void note_agg_window(dstd::HashMap<std::int64_t, double>& windows,
                            std::int64_t pid, double us) {
    const auto [it, fresh] = windows.try_emplace(pid, us);
    if (!fresh && !(it->second == us))
        it->second = std::numeric_limits<double>::quiet_NaN();
}

static void note_last(dstd::HashMap<std::int64_t, double>& last,
                      std::int64_t pid, double t) {
    const auto [it, fresh] = last.try_emplace(pid, t);
    if (!fresh) it->second = std::max(it->second, t);
}

static void fold_summary(std::size_t w, dstd::StringView event, SumBuild& b) {
    dftracer::utils::json::RecordParser& parser = b.parsers[w];
    dstd::String& buf = b.parse_bufs[w];
    // Give simdjson zero-filled trailing padding it can over-read into. Parsing
    // a bare std::string pads it in place, leaving that padding uninitialised.
    buf.assign(event);
    buf.append(simdjson::SIMDJSON_PADDING, '\0');
    auto res =
        parser.parse(buf.data(), event.size(), /*realloc_if_needed=*/false);
    if (res.error()) res = json::parse_refused(parser, event);
    if (res.error()) return;
    auto root = res.value_unsafe();
    if (!root.is_object()) return;

    dstd::StringView name0;
    {
        auto nr = root["name"];
        if (!nr.error() && nr.is_string())
            name0 = nr.get_string().value_unsafe();
    }

    // ph=2 counter events carry no dur, so handle them before the dur gate:
    // fold each numeric arg into its (name, key) series at this ts's fine
    // bucket. They are neither cells nor I/O counters.
    {
        auto phr = root["ph"];
        if (!phr.error() &&
            read_phase(phr.value_unsafe()) == RecordPhase::Counter) {
            auto tr = root["ts"];
            if (tr.error()) return;
            const double cts = json_number(tr.value_unsafe());
            const std::int64_t bucket = b.fine_bucket_of(cts);
            dstd::StringView ccat;
            auto ccr = root["cat"];
            if (!ccr.error() && ccr.is_string())
                ccat = ccr.get_string().value_unsafe();
            std::int64_t cpid = 0;
            std::int64_t ctid = 0;
            {
                auto pr = root["pid"];
                if (!pr.error())
                    cpid = saturate_i64(json_number(pr.value_unsafe()));
                auto tr2 = root["tid"];
                if (!tr2.error())
                    ctid = saturate_i64(json_number(tr2.value_unsafe()));
            }
            note_last(b.pid_last[w], cpid, cts);
            if (bucket < 0) return;
            auto args = root["args"];
            if (!args.error() && args.is_object()) {
                simdjson::dom::object items = args.get_object().value_unsafe();
                for (auto field : items) {
                    auto vv = field.value;
                    double val;
                    if (vv.is_int64())
                        val =
                            static_cast<double>(vv.get_int64().value_unsafe());
                    else if (vv.is_uint64())
                        val =
                            static_cast<double>(vv.get_uint64().value_unsafe());
                    else if (vv.is_double())
                        val = vv.get_double().value_unsafe();
                    else
                        continue;
                    b.fold_counter_sample(w, name0, field.key, ccat, cpid, ctid,
                                          static_cast<std::uint32_t>(bucket),
                                          val);
                }
            }
            return;
        }
    }

    // ph=3 SELECTIVE-aggregation records: the individual events are gone, so
    // they cannot fold into duration cells. Flag the trace (density requests
    // then live-scan) and skip the gates below.
    {
        auto phr = root["ph"];
        if (!phr.error() &&
            read_phase(phr.value_unsafe()) == RecordPhase::Aggregated) {
            b.has_aggregated.store(true, std::memory_order_relaxed);
            auto ar = root["ts"];
            auto apr = root["pid"];
            if (!ar.error() && !apr.error())
                note_last(b.pid_last[w],
                          saturate_i64(json_number(apr.value_unsafe())),
                          json_number(ar.value_unsafe()));
            return;
        }
    }

    // The trailing "end" record declares the aggregation window under
    // args.cfg.trace_interval_ms; keep it so a density request can cross-check
    // its inferred interval.
    if (name0 == "end") {
        auto args = root["args"];
        if (!args.error() && args.is_object()) {
            auto cfg = args["cfg"];
            if (!cfg.error() && cfg.is_object()) {
                auto ti = cfg["trace_interval_ms"];
                if (!ti.error()) {
                    double ms = json_number(ti.value_unsafe());
                    if (ms > 0 && std::isfinite(ms * 1000.0)) {
                        // Keep the widest, so the trace window does not
                        // depend on which file a worker read last.
                        atomic_max(b.agg_interval_us, ms * 1000.0);
                        auto pp = root["pid"];
                        if (!pp.error())
                            note_agg_window(
                                b.agg_window[w],
                                saturate_i64(json_number(pp.value_unsafe())),
                                ms * 1000.0);
                    }
                }
            }
        }
    }

    // Hash and rank metadata carry no ts/dur, so they are harvested before the
    // gates below drop such records.
    if (name0 == "FH" || name0 == "SH" || name0 == "HH") {
        auto args = root["args"];
        if (!args.error() && args.is_object()) {
            // Data events on some traces carry no args, so metadata records are
            // the only source of a process's host hash; capture it here.
            auto pp = root["pid"];
            auto hr = args["hhash"];
            if (!pp.error() && !hr.error() && hr.is_string()) {
                auto pid = saturate_i64(json_number(pp.value_unsafe()));
                add_host_hash(b.proc_of(w, pid).host_hashes,
                              hr.get_string().value_unsafe());
            }
            auto v = args["value"];
            auto n = args["name"];
            if (!v.error() && v.is_string() && !n.error() && n.is_string()) {
                auto& tbl = name0 == "FH"   ? b.fh_parts[w]
                            : name0 == "SH" ? b.sh_parts[w]
                                            : b.hh_parts[w];
                tbl.emplace(dstd::String(v.get_string().value_unsafe()),
                            dstd::String(n.get_string().value_unsafe()));
            }
        }
        return;
    }
    if (name0 == "PR" || name0 == "CM") {
        auto args = root["args"];
        auto pp = root["pid"];
        if (!args.error() && args.is_object() && !pp.error()) {
            const dstd::StringView key = name0 == "PR" ? "rank" : "app";
            auto an = args["name"];
            auto av = args["value"];
            if (!an.error() && an.is_string() &&
                an.get_string().value_unsafe() == key && !av.error() &&
                av.is_string()) {
                auto pid = saturate_i64(json_number(pp.value_unsafe()));
                dstd::String text(av.get_string().value_unsafe());
                if (name0 == "PR") {
                    keep_least(b.proc_of(w, pid).rank, text);
                } else {
                    b.cm_app[w].emplace(pid, std::move(text));
                }
            }
        }
        return;
    }

    auto dr = root["dur"];
    bool has_dur = !dr.error();
    double dur = has_dur ? json_number(dr.value_unsafe()) : 0;

    const IoRecord io = io_of(root);

    // Process hierarchy (see VizSummary::procs). Runs before the dur gate so it
    // sees exactly what a live proctree scan sees.
    {
        auto pr = root["pid"];
        auto tr = root["ts"];
        if (!pr.error() && !tr.error()) {
            auto pid = saturate_i64(json_number(pr.value_unsafe()));
            auto ts = saturate_u64(json_number(tr.value_unsafe()));
            auto& row = b.proc_of(w, pid);
            row.add_time(ts);
            // A path record's entity that is not a number names its lane.
            if (b.fields.by_path && row.label.empty()) {
                auto ar = root["args"];
                auto v = ar.error()
                             ? dstd::nullopt
                             : find_path(ar.value_unsafe(), b.fields.entity);
                if (v && v->is_string())
                    row.label = dstd::String(v->get_string().value_unsafe());
            }

            dstd::Optional<double> ret;
            simdjson::dom::object args;
            if (root["args"].get(args) == simdjson::SUCCESS) {
                if (const auto parent = parent_of(args, pid))
                    row.add_parent(ts, *parent);
                ret = call_result(args);
                auto hr = args["hhash"];
                if (!hr.error() && hr.is_string())
                    add_host_hash(row.host_hashes,
                                  hr.get_string().value_unsafe());
            }

            if (io.counted) {
                row.io_ops += 1;
                row.bytes += io.bytes.read + io.bytes.write;
                if (has_dur) row.io_busy += dur;
            }
            if (const auto child = spawned_child(name0, ret))
                b.forks[w].push_back(VizSummary::ForkEdge{ts, pid, *child});
        }
    }

    if (!has_dur) {
        // The live counters need only a time.
        const auto tr = root["ts"];
        if (!io.counted || tr.error()) return;
        const double ts = json_number(tr.value_unsafe());
        dstd::String text;
        b.count_io(w, io, file_hash_of(root, text), ts, b.place_of(ts));
        return;
    }

    // Column discovery: harvest the schema once per distinct event name (same
    // name => same keys), so this is O(distinct names), not O(events).
    if (b.col_seen[w].find(name0) == b.col_seen[w].end()) {
        b.col_seen[w].emplace(name0);
        static const dstd::HashSet<dstd::StringView> SKIP = {
            "pid", "tid", "ts", "dur", "ph", "id", "args"};
        auto obj = root.get_object();
        if (!obj.error())
            for (auto kv : obj.value_unsafe())
                if (SKIP.find(kv.key) == SKIP.end()) b.cols[w].emplace(kv.key);
        auto ar = root["args"];
        if (!ar.error() && ar.is_object()) {
            simdjson::dom::object args_obj;
            if (ar.get_object().get(args_obj) == simdjson::SUCCESS)
                for (auto kv : args_obj) b.cols[w].emplace(kv.key);
        }
    }

    if (name0 == "start" || name0 == "end") {
        auto cr = root["cat"];
        auto pp = root["pid"];
        if (!cr.error() && cr.is_string() &&
            cr.get_string().value_unsafe() == "dftracer" && !pp.error()) {
            auto p = saturate_i64(json_number(pp.value_unsafe()));
            (name0 == "start" ? b.app_start[w] : b.app_end[w])
                .emplace(p, dstd::String(event));
        }
    }

    std::int64_t pid = 0, tid = 0;
    auto pr = root["pid"];
    if (!pr.error()) pid = saturate_i64(json_number(pr.value_unsafe()));

    // A path record without a time falls in no window of a live scan.
    if (b.fields.by_path && root["ts"].error()) return;

    dstd::String fhash_text;
    const dstd::StringView fhash = file_hash_of(root, fhash_text);

    // Analyze aggregates: whole-trace, ts-independent so they match a live
    // scan.
    {
        auto nr = root["name"];
        auto cr = root["cat"];
        if (!nr.error() && nr.is_string()) {
            dstd::StringView nm = nr.get_string().value_unsafe();
            fold_group(b.g_name[w], nm, dur);
            if (!cr.error() && cr.is_string() &&
                b.name_cat[w].find(nm) == b.name_cat[w].end())
                b.name_cat[w].emplace(
                    dstd::String(nm),
                    dstd::String(cr.get_string().value_unsafe()));
        }
        if (!cr.error() && cr.is_string())
            fold_group(b.g_cat[w], cr.get_string().value_unsafe(), dur);
        thread_local dstd::String pidkey;
        if (b.fields.by_path) {
            auto ar = root["args"];
            auto v = ar.error() ? dstd::nullopt
                                : find_path(ar.value_unsafe(), b.fields.entity);
            pidkey.assign(v ? scalar_text(*v) : dstd::String());
        } else {
            pidkey.assign(dstd::to_string(pid));
        }
        fold_group(b.g_pid[w], pidkey, dur);
        if (!fhash.empty()) fold_group(b.g_fhash[w], fhash, dur);
    }

    auto tr = root["ts"];
    if (tr.error()) return;  // bucketing/counters below need a timestamp
    double ts = json_number(tr.value_unsafe());
    note_last(b.pid_last[w], pid, ts + dur);
    const auto place = b.place_of(ts);
    if (place == SumBuild::Place::Dropped) return;

    auto tir = root["tid"];
    if (!tir.error()) tid = saturate_i64(json_number(tir.value_unsafe()));

    std::uint32_t name_id;
    {
        dstd::StringView name;
        auto nr = root["name"];
        if (!nr.error() && nr.is_string())
            name = nr.get_string().value_unsafe();
        name_id = b.intern(w, name);
    }

    const bool outside = place == SumBuild::Place::Outside;
    const bool to_cell = place == SumBuild::Place::FirstCell;
    if (to_cell) b.long_dropped[w] = std::max(b.long_dropped[w], dur);
    if (!to_cell && ((dur >= b.enc_threshold_us && dur > 0) || outside)) {
        // Wide enough to enclose many windows: keep it whole so a deep zoom can
        // find it without an unbounded scan back. Narrower events fold into
        // cells (and a request finds them with a short scan back).
        b.push_long(w,
                    VizSummary::AppSpan{saturate_u64(ts),
                                        saturate_u64(ts + std::max(0.0, dur)),
                                        pid, tid, name_id, dstd::String(event)},
                    outside);
    } else {
        auto lane = b.get_lane(w, pid, tid);
        if (lane != SumBuild::NO_LANE) b.fold_cell(w, lane, ts, dur, name_id);
    }
    atomic_max(b.gmax_dur, static_cast<std::uint64_t>(dur < 0 ? 0 : dur));

    b.count_io(w, io, fhash, ts, place);
}

// The traced run, [first start record, last end record], from the dftracer
// start and end records. The end is the trace's last time when a process
// that starts has no end record. Null without start records.
static coro::CoroTask<dstd::Result<dstd::Optional<dstd::Pair<double, double>>>>
traced_run(dstd::Span<const TraceIndex::FileInfo* const> files, double last,
           std::size_t slots) {
    using Run = dstd::Optional<dstd::Pair<double, double>>;
    auto query = duql::Query::from_string(
        "cat == \"dftracer\" and (name == \"start\" or name == \"end\")");
    if (!query)
        co_return common::make_error(duql::DuqlErrc::Parse,
                                     query.error().format());
    const views::View v = views::View::from_files(to_view_files(files))
                              .phase(views::Phase::Any)
                              .filter(std::move(*query));
    auto records = co_await collect_records(v, slots);
    if (!records) co_return records.error();
    // Per pid, each record's time and whether it is a start.
    dstd::HashMap<std::int64_t, dstd::Vector<dstd::Pair<double, bool>>> marks;
    simdjson::dom::parser parser;
    for (const auto& rec : *records) {
        auto root = parser.parse(simdjson::padded_string(rec));
        if (root.error()) continue;
        auto nr = root.value_unsafe()["name"];
        auto pr = root.value_unsafe()["pid"];
        auto tr = root.value_unsafe()["ts"];
        if (nr.error() || pr.error() || tr.error() || !nr.is_string()) continue;
        const double ts = json_number(tr.value_unsafe());
        if (!std::isfinite(ts)) continue;
        const auto pid = saturate_i64(json_number(pr.value_unsafe()));
        marks[pid].emplace_back(ts, nr.get_string().value_unsafe() == "start");
    }
    // In time order, an end record closes one open start of its pid. A start
    // left open runs to the trace's last time.
    double lo = std::numeric_limits<double>::infinity();
    double hi = 0;
    for (auto& [pid, ms] : marks) {
        std::sort(ms.begin(), ms.end());
        std::size_t open = 0;
        for (const auto& [ts, start] : ms) {
            if (start) {
                lo = std::min(lo, ts);
                ++open;
            } else if (open > 0) {
                --open;
                hi = std::max(hi, ts);
            }
        }
        if (open > 0) hi = std::max(hi, last);
    }
    if (!(hi > lo)) co_return Run{};
    co_return Run{dstd::Pair<double, double>{lo, hi}};
}

}  // namespace

dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> gaps_between(
    dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> spans) {
    std::sort(spans.begin(), spans.end());
    dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> gaps;
    std::uint64_t run_end = spans.empty() ? 0 : spans.front().second;
    for (const auto& [begin, end] : spans) {
        if (begin > run_end) gaps.emplace_back(run_end, begin);
        run_end = std::max(run_end, end);
    }
    return gaps;
}

// Build the activity summary by scanning every event once. Blocks the caller
// (the first overview request) for the scan; cached for the server's lifetime.
static coro::CoroTask<dstd::Result<bool>> build_viz_summary_once(
    TraceIndex& index, bool narrow) {
    auto summary = dstd::make_unique<VizSummary>();
    std::uint64_t gmin = index.global_min_timestamp_us();
    std::uint64_t gmax = index.global_max_timestamp_us();
    if (gmin == std::numeric_limits<std::uint64_t>::max() || gmax <= gmin) {
        index.set_viz_summary(std::move(summary));
        co_return true;
    }

    // The summary reads the metadata records (hosts, file paths, ranks, app
    // names) along with the data events.
    const auto files = index.indexed_files();
    std::size_t slots = std::max<std::size_t>(1, index.max_concurrent());

    // The levels cover the traced run, so a few records with a broken clock
    // days away do not make every bucket coarse.
    const std::uint64_t trace_min = gmin;
    const std::uint64_t trace_max = gmax;
    if (narrow) {
        auto run = co_await traced_run(files, static_cast<double>(gmax), slots);
        if (!run) co_return run.error();
        if (*run) {
            const std::uint64_t lo = saturate_u64(std::floor((*run)->first));
            const std::uint64_t hi = saturate_u64(std::ceil((*run)->second));
            // The index leaves time 0 out of its minimum, so a run may start
            // before it.
            if (hi <= gmax && hi > lo) {
                gmin = lo;
                gmax = hi;
            }
        }
    }

    const double share = build_share();
    const auto scaled = [share](std::size_t full) {
        return static_cast<std::size_t>(static_cast<double>(full) * share);
    };
    std::size_t est_lanes = std::max<std::size_t>(1, index.file_count()) * 8;
    std::size_t nb = scaled(VizSummary::MAX_CELLS) / est_lanes;
    nb = std::clamp(nb, VizSummary::MIN_BUCKETS_PER_LANE,
                    VizSummary::MAX_BUCKETS_PER_LANE);
    // The finest level is 4^EXTRA_LEVELS times nb. Buckets under 1 us hold
    // nothing more, and each level keeps dense counter vectors, so a short
    // trace would otherwise cost a lot of memory and cache file.
    nb = std::min<std::size_t>(
        nb,
        std::max<std::size_t>(VizSummary::MIN_BUCKETS_PER_LANE,
                              (gmax - gmin) >> (2 * VizSummary::EXTRA_LEVELS)));

    const TraceFields fields(index.record_schema());
    SumBuild b(fields);
    b.nb = nb;
    b.t0 = gmin;
    // An end bound past the last time keeps a record at gmax in the cells.
    const std::uint64_t level_end =
        gmax < std::numeric_limits<std::uint64_t>::max() ? gmax + 1 : gmax;
    b.t1 = level_end;
    const double span = static_cast<double>(level_end - gmin);
    b.narrowed = gmin != trace_min || gmax != trace_max;
    b.outside_cap = VizSummary::MAX_LONG_EVENTS / 4;
    b.bucket_us = span / static_cast<double>(nb);
    b.max_lanes = VizSummary::MAX_LANES;
    b.extra_levels = VizSummary::EXTRA_LEVELS;
    while (b.extra_levels > 0 &&
           (nb << (2 * b.extra_levels)) > scaled(VizSummary::MAX_FINE_BUCKETS))
        --b.extra_levels;
    b.nb_fine = nb << (2 * b.extra_levels);
    b.fine_bucket_us = span / static_cast<double>(b.nb_fine);
    // Whole-run enclosers span >= 1/K of the trace: there are at most ~K of
    // them per lane per depth, so the list stays bounded with no quota.
    constexpr double ENC_THRESHOLD_FRACTION = 32.0;
    b.enc_threshold_us =
        std::max(b.fine_bucket_us, span / ENC_THRESHOLD_FRACTION);
    b.cread = dstd::Vector<std::atomic<double>>(b.nb_fine);
    b.cwrite = dstd::Vector<std::atomic<double>>(b.nb_fine);
    b.cops = dstd::Vector<std::atomic<double>>(b.nb_fine);
    b.fine_cell_cap =
        std::max<std::size_t>(1, scaled(VizSummary::MAX_FINE_CELLS) / slots);
    b.long_cap = std::max<std::size_t>(2, VizSummary::MAX_LONG_EVENTS / slots);
    [&](auto&... v) {
        (v.resize(slots), ...);
    }(b.fine, b.parsers, b.parse_bufs, b.lane_cache, b.name_cache, b.g_name,
      b.g_cat, b.g_pid, b.g_fhash, b.fh_parts, b.sh_parts, b.app_start,
      b.app_end, b.cm_app, b.long_evs, b.long_outside, b.outside_io,
      b.long_dropped, b.cols, b.col_seen, b.name_cat, b.io_fh, b.procs, b.forks,
      b.hh_parts, b.c_series, b.agg_window, b.pid_last);

    const auto scanned =
        co_await views::View::from_files(to_view_files(files))
            .phase(views::Phase::Any)  // every record: cells,
                                       // counters, metadata
            .for_each_batch(
                [&b](std::size_t w, dstd::Span<const dstd::StringView> events) {
                    b.fields.for_each_event(events, [&](dstd::StringView ev) {
                        fold_summary(w, ev, b);
                    });
                },
                slots);
    if (!scanned) co_return scanned.error();
    if (b.narrowed &&
        b.outside_count.load(std::memory_order_relaxed) > b.outside_cap)
        co_return false;

    summary->t_begin = gmin;
    summary->t_end = level_end;
    summary->nbuckets = nb;
    summary->bucket_us = b.bucket_us;
    summary->max_dur = b.gmax_dur.load(std::memory_order_relaxed);
    summary->has_aggregated = b.has_aggregated.load(std::memory_order_relaxed);
    summary->agg_interval_us =
        b.agg_interval_us.load(std::memory_order_relaxed);
    {
        dstd::HashMap<std::int64_t, double> windows;
        for (const auto& part : b.agg_window)
            for (const auto& [pid, us] : part)
                note_agg_window(windows, pid, us);
        for (const auto& [pid, us] : windows)
            if (!std::isnan(us))
                summary->agg_interval_by_pid.insert_or_assign(pid, us);
    }
    summary->names = std::move(b.names);
    summary->fine_bucket_us = b.fine_bucket_us;

    // Merge per-worker ph=2 samples by series key into sparse, ascending
    // fine-bucket series.
    {
        dstd::HashMap<dstd::String, SumBuild::CtrAccum> merged;
        for (auto& wm : b.c_series)
            for (auto& [sk, acc] : wm) {
                auto& m = merged[sk];
                if (m.cat.empty()) m.cat = acc.cat;
                m.pid = acc.pid;
                m.tid = acc.tid;
                for (auto& [bk, sc] : acc.byb) {
                    auto& d = m.byb[bk];
                    d.first += sc.first;
                    d.second += sc.second;
                }
            }
        summary->counter_series.reserve(merged.size());
        for (auto& [sk, acc] : merged) {
            VizSummary::CounterSeriesData cd;
            // sk = name \x1f key \x1f pid \x1f tid; take only name and key
            // here, pid/tid come from the accumulator.
            auto sep1 = sk.find('\x1f');
            cd.name = sk.substr(0, sep1);
            auto sep2 = sk.find('\x1f', sep1 + 1);
            cd.key = sk.substr(sep1 + 1, sep2 - (sep1 + 1));
            cd.cat = acc.cat;
            cd.pid = acc.pid;
            cd.tid = acc.tid;
            dstd::Vector<std::uint32_t> bks;
            bks.reserve(acc.byb.size());
            for (auto& kv : acc.byb) {
                bks.push_back(kv.first);
            }
            std::sort(bks.begin(), bks.end());
            cd.buckets = bks;
            cd.sum.reserve(bks.size());
            cd.cnt.reserve(bks.size());
            for (auto bk : bks) {
                auto& sc = acc.byb[bk];
                cd.sum.push_back(sc.first);
                cd.cnt.push_back(sc.second);
            }
            summary->counter_series.push_back(std::move(cd));
        }
    }
    // Workers each hold up to their own per-bucket quota, so the union can
    // exceed the budget; compact once more across all of them.
    for (std::size_t w = 1; w < b.long_evs.size(); ++w) {
        auto& part = b.long_evs[w];
        for (auto& ev : part) b.long_evs[0].push_back(std::move(ev));
        part.clear();
        dstd::shrink_to_fit(part);
    }
    // Backstop only: keep the widest if a pathological trace somehow exceeds
    // the budget (the enc_threshold keep-rule already bounds this in practice).
    b.keep_widest_long(0, b.long_evs[0], VizSummary::MAX_LONG_EVENTS);
    summary->long_events = std::move(b.long_evs[0]);
    for (const auto& part : b.outside_io)
        summary->outside_io.insert(summary->outside_io.end(), part.begin(),
                                   part.end());
    // A request trusts the list for every event at least this wide.
    const double dropped =
        *std::max_element(b.long_dropped.begin(), b.long_dropped.end());
    summary->long_threshold_us =
        dropped > 0
            ? std::max(b.enc_threshold_us,
                       std::nextafter(dropped,
                                      std::numeric_limits<double>::infinity()))
            : b.enc_threshold_us;

    // Workers that outgrew their cell budget coarsened independently; the
    // merged pyramid can only be as fine as the coarsest of them.
    unsigned demote = 0;
    for (auto& acc : b.fine) demote = std::max(demote, acc.demote);
    std::sort(summary->long_events.begin(), summary->long_events.end(),
              [](const VizSummary::AppSpan& a, const VizSummary::AppSpan& x) {
                  return a.begin < x.begin;
              });

    {
        std::size_t total = 0;
        for (auto& acc : b.fine) total += acc.cells.size();
        KeyedCells merged;
        merged.reserve(total);
        for (auto& acc : b.fine) {
            const KeyedCells part = std::move(acc.cells).extract();
            const unsigned steps = demote - acc.demote;
            acc = FineAcc{};
            for (const auto& [key, cell] : part)
                merged.emplace_back(wider_key(key, steps), cell);
        }
        sort_by_key(merged);
        fold_sorted(merged, 0);

        // Counters were folded at the pre-coarsening resolution; bring them to
        // the merged one, then they ride the same 4:1 folds as the cells.
        std::size_t nb_level = b.nb_fine >> (2 * demote);
        const auto take = [&](dstd::Vector<std::atomic<double>>& shared) {
            dstd::Vector<double> out(nb_level, 0.0);
            for (std::size_t i = 0; i < shared.size(); ++i)
                out[i >> (2 * demote)] +=
                    shared[i].load(std::memory_order_relaxed);
            dstd::Vector<std::atomic<double>>().swap(shared);
            return out;
        };
        const auto coarser = [&](dstd::Span<const double> finer) {
            dstd::Vector<double> out(nb_level, 0.0);
            for (std::size_t i = 0; i < finer.size(); ++i)
                out[i >> 2] += finer[i];
            return out;
        };

        for (unsigned l = 0; l <= b.extra_levels - demote; ++l) {
            VizSummary::Level level;
            if (l == 0) {
                level.read_bytes = take(b.cread);
                level.write_bytes = take(b.cwrite);
                level.ops = take(b.cops);
            } else {
                fold_sorted(merged, 1);
                nb_level >>= 2;
                const auto& finer = summary->levels.back();
                level.read_bytes = coarser(finer.read_bytes);
                level.write_bytes = coarser(finer.write_bytes);
                level.ops = coarser(finer.ops);
            }
            level.nbuckets = nb_level;
            level.bucket_us = span / static_cast<double>(nb_level);
            level.lanes.resize(b.lane_keys.size());
            for (std::size_t i = 0; i < b.lane_keys.size(); ++i) {
                level.lanes[i].pid = b.lane_keys[i].pid;
                level.lanes[i].tid = b.lane_keys[i].tid;
            }
            for (std::size_t i = 0; i < merged.size();) {
                const std::uint64_t li = merged[i].first >> 32;
                std::size_t end = i;
                while (end < merged.size() && merged[end].first >> 32 == li)
                    ++end;
                auto& lane = level.lanes[static_cast<std::size_t>(li)];
                lane.buckets.reserve(end - i);
                lane.cells.reserve(end - i);
                for (; i < end; ++i) {
                    lane.buckets.push_back(static_cast<std::uint32_t>(
                        merged[i].first & 0xFFFFFFFFULL));
                    lane.cells.push_back(merged[i].second);
                }
            }
            summary->levels.push_back(std::move(level));
        }
        std::reverse(summary->levels.begin(), summary->levels.end());
    }

    {
        dstd::HashSet<dstd::String> all_cols;
        for (auto& c : b.cols)
            for (auto& k : c) all_cols.emplace(k);
        summary->columns.assign(all_cols.begin(), all_cols.end());
        std::sort(summary->columns.begin(), summary->columns.end());
    }

    // By total desc, then by key, so equal totals keep one order.
    auto sort_rows = [](dstd::Vector<VizSummary::GroupRow>& rows) {
        std::sort(rows.begin(), rows.end(),
                  [](const VizSummary::GroupRow& lhs,
                     const VizSummary::GroupRow& rhs) {
                      return lhs.total != rhs.total ? lhs.total > rhs.total
                                                    : lhs.key < rhs.key;
                  });
    };
    // Merge the per-worker Analyze aggregates.
    auto finalize_group = [](dstd::Vector<NameMap>& parts) {
        NameMap merged;
        for (auto& p : parts) {
            for (auto& kv : p) {
                auto it = merged.find(kv.first);
                if (it == merged.end())
                    merged.emplace(kv.first, kv.second);
                else
                    it->second.merge_from(kv.second);
            }
        }
        dstd::Vector<VizSummary::GroupRow> rows;
        rows.reserve(merged.size());
        for (auto& kv : merged)
            rows.push_back({dstd::String(kv.first), kv.second.count,
                            kv.second.total, kv.second.min, kv.second.max});
        return rows;
    };
    summary->by_name = finalize_group(b.g_name);
    summary->by_cat = finalize_group(b.g_cat);
    summary->by_pid = finalize_group(b.g_pid);
    summary->by_fhash = finalize_group(b.g_fhash);

    // Resolve file-hash keys to real paths where a metadata record was seen.
    dftracer::utils::dstd::StringViewMap<dstd::String> fh;
    for (auto& part : b.fh_parts)
        for (auto& kv : part) fh.emplace(kv.first, kv.second);
    for (auto& r : summary->by_fhash) {
        auto it = fh.find(r.key);
        if (it != fh.end()) r.key = it->second;
    }
    for (auto* rows : {&summary->by_name, &summary->by_cat, &summary->by_pid,
                       &summary->by_fhash})
        sort_rows(*rows);
    summary->total_files = fh.size();

    {
        dftracer::utils::dstd::StringViewMap<dstd::String> sh;
        for (auto& part : b.sh_parts)
            for (auto& kv : part) sh.emplace(kv.first, kv.second);
        dstd::HashMap<std::int64_t, dstd::String> starts, ends;
        for (auto& part : b.app_start)
            for (auto& kv : part) starts.emplace(kv.first, kv.second);
        for (auto& part : b.app_end)
            for (auto& kv : part) ends.emplace(kv.first, kv.second);
        dstd::HashMap<std::int64_t, double> last;
        for (const auto& part : b.pid_last)
            for (const auto& [pid, t] : part) {
                const auto [it, fresh] = last.try_emplace(pid, t);
                if (!fresh) it->second = std::max(it->second, t);
            }
        dstd::HashMap<std::int64_t, dstd::String> cm_apps;
        for (auto& part : b.cm_app)
            for (auto& kv : part) cm_apps.emplace(kv.first, kv.second);

        auto resolve =
            [](dftracer::utils::dstd::StringViewMap<dstd::String>& tbl,
               dstd::StringView h) -> dstd::String {
            auto it = tbl.find(h);
            return it != tbl.end() ? it->second : dstd::String(h);
        };
        dftracer::utils::json::RecordParser sp, ep;
        for (auto& [pid, sjson] : starts) {
            // A process cut off before its end record runs to its last event.
            auto eit = ends.find(pid);
            const bool open = eit == ends.end();
            dstd::String sbuf(sjson), ebuf;
            auto sr = parse_string(sp, sbuf);
            if (sr.error()) sr = json::parse_refused(sp, sjson);
            if (sr.error()) continue;
            auto se = sr.value_unsafe();
            simdjson::dom::element ee;
            if (!open) {
                ebuf = eit->second;
                auto er = parse_string(ep, ebuf);
                if (er.error()) er = json::parse_refused(ep, eit->second);
                if (er.error()) continue;
                ee = er.value_unsafe();
            }

            auto num = [](simdjson::dom::element r,
                          dstd::StringView k) -> double {
                auto v = r[k];
                return v.error() ? 0.0 : json_number(v.value_unsafe());
            };
            auto sarg = [](simdjson::dom::element r,
                           dstd::StringView k) -> dstd::String {
                auto a = r["args"];
                if (a.error()) return "";
                auto v = a[k];
                return (!v.error() && v.is_string())
                           ? dstd::String(v.get_string().value_unsafe())
                           : "";
            };
            auto narg = [](simdjson::dom::element r,
                           dstd::StringView k) -> double {
                auto a = r["args"];
                if (a.error()) return 0.0;
                auto v = a[k];
                return v.error() ? 0.0 : json_number(v.value_unsafe());
            };

            const std::uint64_t start_ts = saturate_u64(num(se, "ts"));
            std::uint64_t end_ts = 0;
            if (open) {
                const auto lit = last.find(pid);
                if (lit == last.end() ||
                    !(lit->second > static_cast<double>(start_ts)))
                    continue;
                end_ts = saturate_u64(lit->second);
            } else {
                end_ts = saturate_u64(num(ee, "ts"));
            }
            if (end_ts <= start_ts) continue;
            auto tid = saturate_i64(num(se, "tid"));
            dstd::String app = resolve(sh, sarg(se, "exec_hash"));
            dstd::String cmd = resolve(sh, sarg(se, "cmd_hash"));
            dstd::String cwd = resolve(fh, sarg(se, "cwd"));
            dstd::String version = sarg(se, "version");
            dstd::String date = sarg(se, "date");
            auto ppid = saturate_i64(narg(se, "ppid"));
            if (app.empty()) {
                auto ci = cm_apps.find(pid);
                if (ci != cm_apps.end()) app = ci->second;
            }
            if (app.empty()) app = dstd::fmt<"app {}">(pid);

            auto& jb = scratch_json_builder();
            jb.start_object();
            append_members(jb, "name", app, "cat", "dftracer", "pid", pid,
                           "tid", tid, "ts", start_ts, "dur", end_ts - start_ts,
                           "ph", phase_to_int(RecordPhase::Complete), "type",
                           event_type_to_int(EventType::Dftracer));
            jb.append_comma();
            jb.escape_and_append_with_quotes("args");
            jb.append_colon();
            jb.start_object();
            append_members(jb, "app", app, "cmd", cmd, "cwd", cwd, "ppid", ppid,
                           "version", version, "date", date);
            jb.append_comma();
            if (open)
                append_members(jb, "open", true);
            else
                append_members(jb, "num_events",
                               saturate_i64(narg(ee, "num_events")));
            jb.end_object();
            jb.end_object();
            summary->app_spans.push_back(
                {start_ts, end_ts, pid, tid,
                 std::numeric_limits<std::uint32_t>::max(), json_string(jb)});
        }
    }

    dftracer::utils::dstd::StringViewSet io_fh;
    for (auto& part : b.io_fh)
        for (auto& k : part) io_fh.emplace(k);
    summary->io_files = io_fh.size();

    {
        dstd::HashMap<std::int64_t, SumBuild::ProcPart> procs;
        for (auto& part : b.procs) {
            for (auto& [pid, src] : part) {
                auto it = procs.find(pid);
                if (it == procs.end()) {
                    procs.emplace(pid, src);
                    continue;
                }
                auto& dst = it->second;
                dst.add_time(src.first_ts);
                if (src.ppid > 0) dst.add_parent(src.ppid_ts, src.ppid);
                dst.bytes += src.bytes;
                dst.io_ops += src.io_ops;
                dst.io_busy += src.io_busy;
                for (const auto& hash : src.host_hashes)
                    add_host_hash(dst.host_hashes, hash);
                keep_least(dst.rank, src.rank);
                if (dst.label.empty()) dst.label = src.label;
            }
            part.clear();
        }
        summary->procs.reserve(procs.size());
        dstd::StringViewMap<dstd::String> host_names;
        for (const auto& part : b.hh_parts)
            for (const auto& [hash, name] : part)
                host_names.emplace(hash, name);
        for (auto& [pid, row] : procs) {
            row.host = host_of(row.host_hashes, host_names);
            summary->procs.push_back(row);
        }
        std::sort(summary->procs.begin(), summary->procs.end(),
                  [](const VizSummary::ProcRow& a,
                     const VizSummary::ProcRow& x) { return a.pid < x.pid; });

        for (auto& part : b.forks) {
            for (auto& f : part) summary->forks.push_back(f);
            part.clear();
        }
        std::sort(summary->forks.begin(), summary->forks.end(),
                  [](const VizSummary::ForkEdge& a,
                     const VizSummary::ForkEdge& x) { return a.ts < x.ts; });
    }

    // Merge the per-worker name -> category maps (first writer wins).
    merge_parts(b.name_cat, summary->name_cats);

    if (!summary->app_spans.empty()) {
        // Break = dead time between runs: merge app-spans into run clusters and
        // emit every gap between them, no size threshold.
        dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> spans;
        spans.reserve(summary->app_spans.size());
        for (const auto& sp : summary->app_spans)
            spans.emplace_back(sp.begin, sp.end);
        summary->idle_gaps = gaps_between(std::move(spans));
    } else if (nb > 0 && summary->bucket_us > 0) {
        // No app-spans (malformed trace): fall back to a lane-activity scan,
        // requiring a gap to be a fraction of active (not total) time.
        dstd::Vector<bool> active(nb, false);
        if (!summary->levels.empty())
            for (const auto& lane : summary->levels.front().lanes)
                for (std::uint32_t bk : lane.buckets)
                    if (bk < nb) active[bk] = true;
        for (const auto& ev : summary->long_events) {
            auto b0 = summary->bucket_of(static_cast<double>(ev.begin));
            auto b1 = summary->bucket_of(static_cast<double>(ev.end));
            if (b0 < 0) continue;
            if (b1 < b0) b1 = b0;
            for (std::int64_t i = b0; i <= b1; ++i)
                active[static_cast<std::size_t>(i)] = true;
        }
        std::size_t first = 0, last = 0, active_count = 0;
        bool any = false;
        for (std::size_t i = 0; i < nb; ++i)
            if (active[i]) {
                if (!any) {
                    first = i;
                    any = true;
                }
                last = i;
                ++active_count;
            }
        if (any) {
            const double active_us =
                static_cast<double>(active_count) * summary->bucket_us;
            const double min_gap_us =
                std::max(3.0 * summary->bucket_us, 0.05 * active_us);
            for (std::size_t i = first; i <= last;) {
                if (active[i]) {
                    ++i;
                    continue;
                }
                std::size_t j = i;
                while (j <= last && !active[j]) ++j;
                if (static_cast<double>(j - i) * summary->bucket_us >=
                    min_gap_us) {
                    auto g0 = summary->t_begin +
                              static_cast<std::uint64_t>(
                                  static_cast<double>(i) * summary->bucket_us);
                    auto g1 = summary->t_begin +
                              static_cast<std::uint64_t>(
                                  static_cast<double>(j) * summary->bucket_us);
                    summary->idle_gaps.emplace_back(g0, g1);
                }
                i = j;
            }
        }
    }

    if (g_shutdown_requested.load(std::memory_order_acquire)) {
        DFTRACER_UTILS_LOG_INFO("viz: summary build abandoned (shutting down)");
        co_return true;
    }

    std::size_t cells = 0;
    for (const auto& lane : summary->levels.back().lanes)
        cells += lane.cells.size();
    DFTRACER_UTILS_LOG_INFO(
        "viz: built activity summary ({} lanes, {} levels, finest {:.0f} us "
        "with {} cells, {} long events, {} idle gaps)",
        b.lane_keys.size(), summary->levels.size(),
        summary->levels.back().bucket_us, cells, summary->long_events.size(),
        summary->idle_gaps.size());
    index.set_viz_summary(std::move(summary));
    co_return true;
}

// Build over the traced run, or over the whole trace when too many records
// lie outside the run to keep whole.
static coro::CoroTask<dstd::Result<void>> build_viz_summary(TraceIndex& index) {
    auto over_run = co_await build_viz_summary_once(index, true);
    if (!over_run.has_value()) co_return over_run.error();
    if (over_run.value()) co_return dstd::Result<void>{};
    DFTRACER_UTILS_LOG_INFO(
        "viz: too many records outside the traced run, building the summary "
        "over the whole trace");
    auto whole = co_await build_viz_summary_once(index, false);
    if (!whole.has_value()) co_return whole.error();
    co_return dstd::Result<void>{};
}

// The summary, building it on first use. Requests that arrive during the build
// wait for it: a whole-trace live scan each (the old fallback) costs more than
// the build they are waiting on, and the client opens the timeline with half a
// dozen summary-backed requests at once.
coro::CoroTask<dstd::Result<const VizSummary*>> ensure_viz_summary(
    TraceIndex& index) {
    const VizSummary* s = index.viz_summary();
    if (s) co_return s;
    co_await index.viz_summary_mutex().lock();
    coro::AsyncMutexGuard guard(index.viz_summary_mutex());
    s = index.viz_summary();
    if (!s) {
        if (!index.load_persisted_viz_summary()) {
            index.note_viz_summary_compute();
            const auto built = co_await build_viz_summary(index);
            if (!built) co_return built.error();
            const auto persisted = co_await index.persist_viz_summary();
            if (!persisted) {
                DFTRACER_UTILS_LOG_WARN(
                    "viz: failed to cache the summary in the store: {}",
                    persisted.error().message());
            }
        }
        s = index.viz_summary();
    }
    co_return s;
}

coro::CoroTask<dstd::Result<void>> prewarm_viz_summary(TraceIndex& index) {
    const auto ensured = co_await ensure_viz_summary(index);
    if (!ensured) co_return ensured.error();
    co_return dstd::Result<void>{};
}

}  // namespace dftracer::utils::domains::server
