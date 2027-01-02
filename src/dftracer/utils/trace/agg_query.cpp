// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash/hex64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/trace/agg_event_fold.h>
#include <dftracer/utils/trace/agg_query.h>
#include <dftracer/utils/trace/index/gzip/member.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/file_index_data.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_partial_update.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/schemas/dft/merged_statistics.h>
#include <dftracer/utils/trace/index/store/file.h>
#include <dftracer/utils/trace/index/store/layout.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/parse_inflated.h>
#include <dftracer/utils/trace/reader/file_process_types.h>
#include <dftracer/utils/trace/reader/indexed_file_reader_utility.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <dftracer/utils/trace/time_metric.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <functional>
#include <mutex>
#include <utility>

namespace dftracer::utils::trace {

dstd::Vector<AggQuerySource> make_agg_sources(
    dstd::Span<const dstd::Path> files, dstd::PathView index_dir) {
    const auto groups = internal::group_by_index_root(files, index_dir);
    dstd::Vector<AggQuerySource> sources;
    sources.reserve(groups.size());
    for (const auto& [root, positions] : groups) {
        auto& source = sources.emplace_back();
        source.index_path = root;
        source.files.reserve(positions.size());
        for (auto i : positions) source.files.push_back(files[i]);
    }
    return sources;
}

namespace {

using duql::BuiltinField;
using views::detail::FoldEvent;

constexpr std::size_t STREAM_BUFFER_BYTES =
    common::constants::reader::FILE_IO_BUFFER_SIZE;
// Compressed input, inflated window, padded parse buffer and fold scratch.
constexpr std::size_t REREAD_BYTES = 8u << 20;

enum class PidFit { All, None, Mixed };

/// One index root, open for the length of the query, safe to read from any
/// task. The files of a root that does not exist or cannot be opened are read
/// whole.
struct Source {
    Source(const AggQuerySource& s,
           const trace::index::schemas::dft::agg::AggregationConfig& want)
        : path(s.index_path),
          params_hash(s.params_hash ? *s.params_hash : want.params_hash()) {}

    /// Opens the root. The error is that of the snapshot that cannot be
    /// opened.
    dstd::Result<void> open(
        const AggQuerySource& s,
        const trace::index::schemas::dft::agg::AggregationConfig& want) {
        if (path.empty() || !dftracer::utils::common::input_exists(
                                trace::index::store_of(path)))
            return {};
        if (s.snapshot) {
            snapshot.emplace(*s.snapshot);
        } else {
            auto opened = trace::index::plan::open_snapshot(path);
            if (!opened) return opened.error();
            snapshot.emplace(std::move(*opened));
        }
        if (s.params_hash) return {};
        auto serving = trace::index::schemas::dft::agg::tier::serving_config(
            *snapshot, want);
        if (!serving) return serving.error();
        params_hash = serving->params_hash();
        return {};
    }

    dstd::Path path;
    dstd::Optional<trace::index::Snapshot> snapshot;
    std::uint64_t params_hash;
};

/// A chunk to read, for the groups whose partials could not be added whole.
/// `all` reads every group.
struct ChunkJob {
    std::uint32_t chunk = 0;
    /// The file the chunk belongs to, absent when the index does not hold it.
    dstd::Optional<trace::index::FileRef> file;
    bool all = false;
    /// The file has no chunk table, so chunk 0 is the whole of it.
    bool whole_file = false;
    dstd::Vector<AggGroup> groups;
};

class Task;

class Runner {
   public:
    Runner(const AggQuery& query, AggQueryResult& result)
        : read(),
          rules(query, read, result.strings()),
          out(result),
          has_time(rules.has_time),
          reread_only(query.filter.has_value() ||
                      (query.by_file && !rules.file_rows)) {}

    coro::CoroTask<dstd::Result<void>> run();

    void fail(dstd::Error e) {
        std::lock_guard<std::mutex> lock(mu_);
        if (!error_) error_ = std::move(e);
        failed_.store(true, std::memory_order_release);
    }
    bool is_failed() const { return failed_.load(std::memory_order_acquire); }
    bool cancelled() const {
        return rules.q.cancelled && (*rules.q.cancelled)();
    }
    void take_stats(const AggQueryStats& t);
    void take_unfit(const views::UnfitValues& unfit, const dstd::Path& file);
    void submit(std::size_t seq, std::size_t sub, AggQueryResult::Rows& rows);

    dstd::StringIntern read;
    AggEventRules rules;
    AggQueryResult& out;
    bool has_time = false;
    bool reread_only = false;

    dstd::UniquePtr<coro::AsyncSemaphore> permits;
    dstd::UniquePtr<coro::AsyncSemaphore> rereads;
    std::uint64_t charge = REREAD_BYTES;
    dstd::Vector<dstd::UniquePtr<Source>> sources;

   private:
    /// One lock for all rows made every worker wait on each merge.
    static constexpr std::size_t MERGE_STRIPES = 64;
    using Row = AggQueryResult::Rows::value_type;
    /// The floating moments of one file's row, kept by an ordered query.
    struct Moments {
        std::size_t seq = 0;
        /// 0 for the file's partials, 1 + the job for a chunk re-read.
        std::size_t sub = 0;
        AggKey key;
        dataframe::FieldStat duration;
        dataframe::FieldStat size;
        dataframe::FieldStat offset;
    };
    /// An ordered query also keeps the moments of each file's rows. After the
    /// last file each stripe merges them again in file order and replaces the
    /// moments its rows merged in the order the files finished.
    struct Stripe {
        std::mutex mu;
        AggQueryResult::Rows rows;
        AggQueryResult::SumRows sums;
        /// One list per file, so an append under the lock moves no moments.
        dstd::Vector<dstd::Vector<Moments>> moments;
        void add(dstd::Span<Row* const> part);
        void add_sums(dstd::Span<Row* const> part);
        void drain(bool offset);
    };
    static std::size_t stripe_of(const AggKey& key) {
        return (AggKeyHash{}(key) >> 32U) % MERGE_STRIPES;
    }
    /// Stripes moved into the result at once. Each wave grows the result by
    /// its rows only and frees its stripes, so the peak stays near one copy.
    static constexpr std::size_t JOIN_WAVE = 8;
    bool sums_rows() const { return rules.q.sums_only && !rules.q.quantiles; }
    coro::CoroTask<void> collect();
    template <class Map>
    coro::CoroTask<void> join(Map Stripe::* member, Map& into);
    template <class Map>
    coro::CoroTask<void> move_task(Map Stripe::* member, std::size_t at,
                                   typename Map::value_container_type* values,
                                   std::size_t offset);
    coro::CoroTask<void> drain_task(std::size_t at);

    coro::CoroTask<void> file_task(std::size_t source, std::size_t file,
                                   std::size_t seq);
    coro::CoroTask<void> chunk_task(Source* source, const dstd::Path* path,
                                    const trace::index::gzip::ChunkSpan* span,
                                    const ChunkJob* job, std::size_t seq,
                                    std::size_t sub,
                                    std::atomic<std::size_t>* dropped);

    std::mutex mu_;
    std::array<Stripe, MERGE_STRIPES> stripes_;
    dstd::Optional<dstd::Error> error_;
    views::UnfitValues unfit_;
    dstd::Path unfit_file_;
    std::atomic<bool> failed_{false};
};

class Task {
   public:
    Task(Runner& r, Source& s)
        : r_(r), src_(s), folder_(r.rules, rows, stats) {}

    AggQueryResult::Rows rows;
    AggQueryStats stats;
    /// Of the chunk that read_chunk() read. The line is one of the chunk, 0
    /// when nobody knows it.
    views::UnfitValues unfit;

    /// Fills `jobs` with the chunks to re-read, in chunk order, and `spans`
    /// with the chunk table of the file.
    coro::CoroTask<dstd::Result<void>> scan_file(
        dstd::Path path, dstd::Vector<ChunkJob>& jobs,
        dstd::Vector<trace::index::gzip::ChunkSpan>& spans);

    coro::CoroTask<dstd::Result<void>> trace_jobs(
        dstd::Path path, dstd::Vector<ChunkJob>& jobs,
        dstd::Vector<trace::index::gzip::ChunkSpan>& spans);

    coro::CoroTask<dstd::Result<void>> read_chunk(
        dstd::Path path, const trace::index::gzip::ChunkSpan& span,
        const ChunkJob& job, const trace::index::gzip::ChunkSpan* spans);

   private:
    struct Reread {
        std::uint32_t chunk;
        AggGroup group;
    };

    /// The id of an AggGroup, none for an empty text, which stands for an
    /// event without one when `no_empty`.
    template <class Filter>
    std::uint32_t map_root(std::uint32_t id, const Filter& filter,
                           bool no_empty) {
        const dstd::StringView text = text_of(id);
        if (text.empty())
            return filter.empty() || (!no_empty && filter.contains(text))
                       ? dstd::StringIntern::NO_ID
                       : AGG_REJECT;
        if (!filter.empty() && filter.find(text) == filter.end())
            return AGG_REJECT;
        return r_.rules.strings.get_or_insert(text);
    }

    /// The text of dictionary id `id`. A missing id keeps an error in
    /// `failure_` and gives an empty text, so a walk over the partials checks
    /// `failure_` once per partial instead of passing a result through each
    /// lookup.
    dstd::StringView text_of(std::uint32_t id) {
        const auto at = texts_.find(id);
        if (at == texts_.end()) {
            if (!failure_)
                failure_ = dstd::Error::from_format<
                    "aggregation query: dictionary id {} is missing in {}">(
                    common::ErrorCode::Parse, id, src_.path);
            return {};
        }
        return dstd::StringView(at->second.data(), at->second.size());
    }

    PidFit pid_fit(const trace::index::schemas::dft::agg::AggPartial& p) const {
        if (r_.rules.pids.empty()) return PidFit::All;
        if (!p.pids.is_exact()) return PidFit::Mixed;
        const auto ids = p.pids.ids();
        std::size_t in = 0;
        for (std::uint64_t id : ids)
            if (std::binary_search(r_.rules.pids.begin(), r_.rules.pids.end(),
                                   id))
                ++in;
        return in == ids.size() ? PidFit::All
               : in == 0        ? PidFit::None
                                : PidFit::Mixed;
    }

    static bool quantiles_missing(
        const trace::index::schemas::dft::agg::AggPartial& p) {
        return (p.duration_values != 0 && p.duration_q.count() == 0) ||
               (p.size_values != 0 && p.size_q.count() == 0) ||
               (p.offset_values != 0 && p.offset_q.count() == 0);
    }

    void queue_reread(std::uint32_t chunk, const AggGroup& group) {
        if (!r_.rules.q.reread) {
            ++stats.unanswered;
            return;
        }
        rereads_.push_back({chunk, group});
    }

    /// Whether the partials of the file hold the fields that the query reads
    /// as a scan reads them.
    dstd::Result<bool> holds_fields(const trace::index::FileRef& file);
    /// Whether an empty text in a partial stands for an event without one.
    bool is_no_text(duql::BuiltinField field) const {
        return (no_empty_ >> static_cast<unsigned>(field) & 1U) != 0;
    }

    /// A malformed record keeps an error in `failure_`.
    void take_partial(std::uint32_t chunk, const AggGroup& group,
                      dstd::Span<const std::uint8_t> bytes);
    /// The group of a per-file partial.
    AggGroup file_group(std::uint32_t file_id, AggKind kind);
    bool bins_answer(
        const trace::index::schemas::dft::agg::AggPartial& p) const;
    void take_bins(const trace::index::schemas::dft::agg::AggPartial& p,
                   AggKey key);

    coro::CoroTask<dstd::Result<void>> whole_file_chunks(
        dstd::Path path, const trace::index::FileRef* file,
        std::size_t chunk_count, dstd::Vector<ChunkJob>& jobs);

    // The head of a line that a member boundary cut: the bytes before `chunk`
    // that follow the last newline.
    coro::CoroTask<dstd::Result<dstd::String>> tail_before(
        reader::internal::Reader& reader, const ChunkJob& job,
        const trace::index::gzip::ChunkSpan* spans);

    coro::CoroTask<
        dstd::Result<dstd::SharedPtr<trace::reader::internal::Reader>>>
    open_reader(dstd::Path path);

    Runner& r_;
    Source& src_;
    /// The first error of a lookup or a partial in a walk over the partials.
    dstd::Optional<dstd::Error> failure_;
    AggEventFolder folder_;
    AggIdCache root_cat_, root_name_, root_host_, root_extra_;
    dstd::HashMap<std::uint32_t, AggKey> file_keys_;
    dstd::HashMap<std::uint32_t, dstd::String> texts_;
    dstd::Vector<Reread> rereads_;
    /// A bit per BuiltinField, see is_no_text().
    std::uint16_t no_empty_ = 0;
    /// Some event may have its duration in its args.
    bool has_arg_dur_ = false;
};

void trim_row(trace::index::schemas::dft::agg::AggPartial& p,
              const AggKeep& keep) {
    const auto drop = [](trace::index::schemas::dft::agg::DistinctIds& ids,
                         bool kept) {
        if (!kept && !ids.empty())
            ids = trace::index::schemas::dft::agg::DistinctIds();
    };
    drop(p.pids, keep.pids);
    drop(p.tids, keep.tids);
    drop(p.files, keep.files);
    drop(p.pid_tids, keep.pid_tids);
    drop(p.pid_files, keep.pid_files);
    if (!keep.pid_spans) p.pid_spans.clear();
    if (!keep.offset) {
        p.offset = {};
        p.offset_q = trace::index::schemas::dft::agg::QuantileStore(p.accuracy);
        p.offset_values = 0;
    }
}

void Runner::Stripe::add(dstd::Span<Row* const> part) {
    for (Row* row : part) {
        auto it = rows.find(row->first);
        if (it == rows.end())
            rows.emplace(row->first, std::move(row->second));
        else
            it->second.merge(row->second);
    }
}

void Runner::Stripe::add_sums(dstd::Span<Row* const> part) {
    for (Row* row : part) {
        const trace::index::schemas::dft::agg::AggPartial& p = row->second;
        AggSums one{p.count, p.duration, p.size};
        auto it = sums.find(row->first);
        if (it == sums.end())
            sums.emplace(row->first, one);
        else
            it->second.merge(one);
    }
}

void Runner::Stripe::drain(bool offset) {
    dstd::Vector<dstd::Pair<std::size_t, const Moments*>> order;
    for (const auto& file : moments) {
        for (const Moments& m : file) {
            const auto it = rows.find(m.key);
            order.emplace_back(static_cast<std::size_t>(it - rows.begin()), &m);
        }
    }
    std::sort(order.begin(), order.end(), [](const auto& a, const auto& b) {
        return a.first != b.first
                   ? a.first < b.first
                   : dstd::make_pair(a.second->seq, a.second->sub) <
                         dstd::make_pair(b.second->seq, b.second->sub);
    });
    for (std::size_t at = 0; at < order.size();) {
        Moments merged = *order[at].second;
        const std::size_t row = order[at].first;
        for (++at; at < order.size() && order[at].first == row; ++at) {
            merged.duration.merge(order[at].second->duration);
            merged.size.merge(order[at].second->size);
            if (offset) merged.offset.merge(order[at].second->offset);
        }
        trace::index::schemas::dft::agg::AggPartial& p =
            (rows.begin() + row)->second;
        p.duration = merged.duration;
        p.size = merged.size;
        if (offset) p.offset = merged.offset;
    }
    moments = dstd::Vector<dstd::Vector<Moments>>();
}

coro::CoroTask<void> Runner::drain_task(std::size_t at) {
    stripes_[at].drain(rules.q.keep.offset);
    co_return;
}

void Runner::submit(std::size_t seq, std::size_t sub,
                    AggQueryResult::Rows& file_rows) {
    std::array<dstd::Vector<Row*>, MERGE_STRIPES> parts;
    std::array<dstd::Vector<Moments>, MERGE_STRIPES> moments;
    for (auto& row : file_rows) {
        auto& [key, partial] = row;
        trim_row(partial, rules.q.keep);
        const std::size_t at = stripe_of(key);
        // The moments merge only once, in file order, at the end.
        if (rules.q.ordered) {
            Moments& m = moments[at].emplace_back();
            m.seq = seq;
            m.sub = sub;
            m.key = key;
            m.duration = partial.duration;
            m.size = partial.size;
            partial.duration = {};
            partial.size = {};
            if (rules.q.keep.offset) {
                m.offset = partial.offset;
                partial.offset = {};
            }
        }
        parts[at].push_back(&row);
    }
    for (std::size_t at = 0; at < MERGE_STRIPES; ++at) {
        if (parts[at].empty()) continue;
        Stripe& stripe = stripes_[at];
        std::lock_guard<std::mutex> lock(stripe.mu);
        if (!moments[at].empty())
            stripe.moments.push_back(std::move(moments[at]));
        if (sums_rows())
            stripe.add_sums(parts[at]);
        else
            stripe.add(parts[at]);
    }
}

void Runner::take_unfit(const views::UnfitValues& unfit,
                        const dstd::Path& file) {
    if (unfit.count == 0) return;
    std::lock_guard<std::mutex> lock(mu_);
    const auto last = unfit_.unit;
    const bool is_first = unfit_.count == 0;
    unfit_.merge(unfit);
    if (is_first || unfit_.unit != last) unfit_file_ = file;
}

void Runner::take_stats(const AggQueryStats& t) {
    std::lock_guard<std::mutex> lock(mu_);
    auto& s = out.stats;
    s.files += t.files;
    s.files_without_partials += t.files_without_partials;
    s.partials_read += t.partials_read;
    s.partials_merged += t.partials_merged;
    s.partials_pruned += t.partials_pruned;
    s.partials_reread += t.partials_reread;
    s.partials_binned += t.partials_binned;
    s.chunks_reread += t.chunks_reread;
    s.unanswered += t.unanswered;
    s.events_read += t.events_read;
    s.dropped_lines += t.dropped_lines;
    s.max_batch_events = std::max(s.max_batch_events, t.max_batch_events);
}

coro::CoroTask<dstd::Result<void>> Runner::run() {
    std::size_t workers = rules.q.workers;
    if (workers == 0) {
        const coro::Executor* ex = coro::Executor::current();
        workers =
            ex != nullptr ? std::max<std::size_t>(1, ex->concurrency()) : 1;
    }
    permits = dstd::make_unique<coro::AsyncSemaphore>(workers);
    auto budget = memory::detail::Manager::get().budget();
    if (rules.q.memory_budget && rules.q.memory_budget < budget)
        budget = rules.q.memory_budget;
    rereads = dstd::make_unique<coro::AsyncSemaphore>(budget);
    if (charge > budget) charge = budget;
    for (const auto& s : rules.q.sources) {
        auto source = dstd::make_unique<Source>(s, rules.q.config);
        auto opened = source->open(s, rules.q.config);
        if (!opened) co_return opened.error();
        sources.push_back(std::move(source));
    }

    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        std::size_t seq = 0;
        for (std::size_t si = 0; si < rules.q.sources.size(); ++si)
            for (std::size_t fi = 0; fi < rules.q.sources[si].files.size();
                 ++fi, ++seq)
                scope.spawn(
                    [this, si, fi, seq]() { return file_task(si, fi, seq); });
        co_return;
    });
    if (error_) co_return *error_;
    if (rules.q.ordered) {
        co_await coro::with_scope(
            [&](coro::Scope& scope) -> coro::CoroTask<void> {
                for (std::size_t at = 0; at < MERGE_STRIPES; ++at)
                    scope.spawn([this, at]() { return drain_task(at); });
                co_return;
            });
    }
    co_await collect();
    out.stats.groups = out.rows.size() + out.sums.size();
    if (rules.q.warns) unfit_.warn(unfit_file_, unfit_.line);
    co_return dstd::Result<void>{};
}

// A key lives in one stripe, so the stripes join without a lookup.
coro::CoroTask<void> Runner::collect() {
    co_await join(&Stripe::rows, out.rows);
    co_await join(&Stripe::sums, out.sums);
}

template <class Map>
coro::CoroTask<void> Runner::join(Map Stripe::* member, Map& into) {
    using Values = typename Map::value_container_type;
    std::size_t total = 0;
    for (const Stripe& stripe : stripes_) total += (stripe.*member).size();
    if (total == 0) co_return;
    Values values;
    values.reserve(total);
    for (std::size_t first = 0; first < MERGE_STRIPES; first += JOIN_WAVE) {
        const std::size_t last = std::min(first + JOIN_WAVE, MERGE_STRIPES);
        std::array<std::size_t, JOIN_WAVE> offsets{};
        std::size_t end = values.size();
        for (std::size_t at = first; at < last; ++at) {
            offsets[at - first] = end;
            end += (stripes_[at].*member).size();
        }
        values.resize(end);
        co_await coro::with_scope(
            [&](coro::Scope& scope) -> coro::CoroTask<void> {
                for (std::size_t at = first; at < last; ++at)
                    scope.spawn([this, member, at, values = &values,
                                 offset = offsets[at - first]]() {
                        return move_task(member, at, values, offset);
                    });
                co_return;
            });
    }
    into.replace(std::move(values));
}

template <class Map>
coro::CoroTask<void> Runner::move_task(
    Map Stripe::* member, std::size_t at,
    typename Map::value_container_type* values, std::size_t offset) {
    Map& rows = stripes_[at].*member;
    auto part = std::move(rows).extract();
    rows = Map();
    std::move(part.begin(), part.end(),
              values->begin() + static_cast<std::ptrdiff_t>(offset));
    co_return;
}

coro::CoroTask<void> Runner::file_task(std::size_t source, std::size_t file,
                                       std::size_t seq) {
    Source& src = *sources[source];
    const dstd::Path path = rules.q.sources[source].files[file];
    dstd::Vector<ChunkJob> jobs;
    dstd::Vector<trace::index::gzip::ChunkSpan> spans;
    {
        auto permit = co_await permits->permit();
        if (!is_failed()) {
            Task task(*this, src);
            dstd::Result<void> scanned;
            if (rules.q.from_trace)
                scanned = co_await task.trace_jobs(path, jobs, spans);
            else
                scanned = co_await task.scan_file(path, jobs, spans);
            if (!scanned) {
                fail(scanned.error());
            } else {
                take_stats(task.stats);
                submit(seq, 0, task.rows);
            }
        }
    }
    if (jobs.empty() || is_failed() || cancelled()) co_return;
    std::atomic<std::size_t> dropped{0};
    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        for (std::size_t at = 0; at < jobs.size(); ++at)
            scope.spawn(
                [this, &src, &path, &spans, &jobs, &dropped, seq, at]() {
                    return chunk_task(&src, &path, spans.data(), &jobs[at], seq,
                                      at + 1, &dropped);
                });
        co_return;
    });
    if (dropped.load() > 0)
        DFTRACER_UTILS_LOG_WARN("{}: {} line(s) could not be read in full",
                                path, dropped.load());
}

coro::CoroTask<void> Runner::chunk_task(
    Source* source, const dstd::Path* path,
    const trace::index::gzip::ChunkSpan* spans, const ChunkJob* job,
    std::size_t seq, std::size_t sub, std::atomic<std::size_t>* dropped) {
    auto permit = co_await permits->permit();
    dstd::Optional<coro::AsyncSemaphore::Permit> room;
    room.emplace(co_await rereads->permit(charge));
    auto& pool = memory::detail::current_pool();
    auto held = pool.try_reserve(charge);
    if (!held) {
        // An outer query may hold the rest of the pool until we finish.
        // In that case let one chunk run alone.
        room.reset();
        room.emplace(co_await rereads->permit(UINT64_MAX));
        held = pool.try_reserve(charge);
    }
    if (is_failed() || cancelled()) co_return;
    Task task(*this, *source);
    const trace::index::gzip::ChunkSpan whole_file;
    const trace::index::gzip::ChunkSpan& span =
        job->whole_file ? whole_file : spans[job->chunk];
    auto chunk_read = co_await task.read_chunk(*path, span, *job, spans);
    if (!chunk_read) {
        fail(chunk_read.error());
        co_return;
    }
    dropped->fetch_add(task.stats.dropped_lines);
    take_stats(task.stats);
    task.unfit.unit = seq;
    if (task.unfit.line && !job->whole_file)
        task.unfit.line += span.first_line_num - 1;
    take_unfit(task.unfit, *path);
    submit(seq, sub, task.rows);
}

coro::CoroTask<dstd::Result<void>> Task::scan_file(
    dstd::Path path, dstd::Vector<ChunkJob>& jobs,
    dstd::Vector<trace::index::gzip::ChunkSpan>& spans) {
    if (!src_.snapshot)
        co_return common::make_error<
            "aggregation query: {} is not an open index">(
            common::ErrorCode::NotFound, src_.path);
    const auto found = src_.snapshot->file(fileio::get_logical_path(path));
    if (!found) co_return found.error();
    const auto& file = *found;
    if (!file)
        co_return common::make_error<
            "aggregation query: {} is not in the index {}">(
            common::ErrorCode::NotFound, path, src_.path);
    ++stats.files;
    auto listed = trace::index::spans(*src_.snapshot, *file);
    if (!listed) co_return listed.error();
    spans = std::move(*listed);

    bool usable = src_.snapshot->extension(
                      *file, trace::index::store::IndexExtension::Agg,
                      src_.params_hash) == trace::index::Freshness::Current;
    // A query that may not re-read is of a path schema, whose fields its
    // caller checked.
    if (usable && r_.rules.q.reread) {
        const auto held = holds_fields(*file);
        if (!held.has_value()) co_return held.error();
        usable = *held;
    }

    std::size_t seen = 0;
    if (usable && r_.rules.file_rows) {
        auto texts =
            trace::index::agg_file_texts(*src_.snapshot, *file, texts_);
        if (!texts) co_return texts.error();
        auto walked = trace::index::for_each_agg_file_partial(
            *src_.snapshot, *file,
            [&](std::uint64_t chunk, std::uint32_t file_id, AggKind kind,
                dstd::Span<const std::uint8_t> bytes) {
                ++seen;
                ++stats.partials_read;
                take_partial(static_cast<std::uint32_t>(chunk),
                             file_group(file_id, kind), bytes);
                return !failure_;
            });
        if (!walked) co_return walked.error();
        if (failure_) co_return *failure_;
    } else if (usable) {
        auto texts =
            trace::index::agg_file_texts(*src_.snapshot, *file, texts_);
        if (!texts) co_return texts.error();
        const auto root = [&](auto& cache, std::uint32_t id, const auto& filter,
                              BuiltinField field) {
            return cache.get(id, [&](std::uint32_t read_id) {
                return map_root(read_id, filter, is_no_text(field));
            });
        };
        auto walked = trace::index::for_each_agg_partial(
            *src_.snapshot, *file,
            [&](std::uint64_t chunk, std::uint32_t cat_root,
                std::uint32_t name_root, std::uint32_t host_root,
                std::uint32_t extra_root, AggKind kind,
                dstd::Span<const std::uint8_t> bytes) {
                ++seen;
                ++stats.partials_read;
                const std::uint32_t cat =
                    root(root_cat_, cat_root, r_.rules.categories,
                         BuiltinField::Cat);
                const std::uint32_t name = root(
                    root_name_, name_root, r_.rules.names, BuiltinField::Name);
                const std::uint32_t host = root(
                    root_host_, host_root, r_.rules.hosts, BuiltinField::Hhash);
                if (failure_) return false;
                if (cat == AGG_REJECT || name == AGG_REJECT ||
                    host == AGG_REJECT) {
                    ++stats.partials_pruned;
                    return true;
                }
                const std::uint32_t extra =
                    root_extra_.get(extra_root, [&](std::uint32_t id) {
                        const dstd::StringView text = text_of(id);
                        return text.empty()
                                   ? dstd::StringIntern::NO_ID
                                   : r_.rules.strings.get_or_insert(text);
                    });
                if (failure_) return false;
                take_partial(static_cast<std::uint32_t>(chunk),
                             {cat, name, host, extra, kind}, bytes);
                return !failure_;
            });
        if (!walked) co_return walked.error();
        if (failure_) co_return *failure_;
    }

    if (seen == 0) {
        ++stats.files_without_partials;
        if (!r_.rules.q.reread) {
            ++stats.unanswered;
            co_return dstd::Result<void>{};
        }
        co_return co_await whole_file_chunks(std::move(path), &*file,
                                             spans.size(), jobs);
    }

    for (std::size_t i = 0; i < rereads_.size();) {
        ChunkJob job;
        job.chunk = rereads_[i].chunk;
        job.file = *file;
        if (job.chunk >= spans.size())
            co_return common::make_error<
                "aggregation query: a partial of {} names chunk {} past its "
                "{}">(common::ErrorCode::Parse, path, job.chunk, spans.size());
        for (; i < rereads_.size() && rereads_[i].chunk == job.chunk; ++i) {
            job.groups.push_back(rereads_[i].group);
            ++stats.partials_reread;
        }
        jobs.push_back(std::move(job));
    }
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Result<void>> Task::trace_jobs(
    dstd::Path path, dstd::Vector<ChunkJob>& jobs,
    dstd::Vector<trace::index::gzip::ChunkSpan>& spans) {
    ++stats.files;
    dstd::Optional<trace::index::FileRef> file;
    if (src_.snapshot) {
        auto found = src_.snapshot->file(fileio::get_logical_path(path));
        if (!found) co_return found.error();
        file = std::move(*found);
    }
    if (file) {
        auto listed = trace::index::spans(*src_.snapshot, *file);
        if (!listed) co_return listed.error();
        spans = std::move(*listed);
    }
    if (spans.empty()) {
        ChunkJob job;
        job.all = true;
        job.whole_file = true;
        jobs.push_back(std::move(job));
        co_return dstd::Result<void>{};
    }
    const trace::index::FileRef* held = file ? &*file : nullptr;
    co_return co_await whole_file_chunks(std::move(path), held, spans.size(),
                                         jobs);
}

coro::CoroTask<dstd::Result<void>> Task::whole_file_chunks(
    dstd::Path path, const trace::index::FileRef* file, std::size_t chunk_count,
    dstd::Vector<ChunkJob>& jobs) {
    dstd::Vector<std::uint64_t> chunks;
    bool pruned_to_list = false;
    if (r_.has_time && src_.snapshot) {
        trace::index::plan::PruneRequest request;
        request.index_path = src_.path;
        request.file_path = path;
        request.snapshot = &*src_.snapshot;
        request.time_range =
            dstd::make_pair(static_cast<double>(r_.rules.q.ts_begin),
                            r_.rules.q.ts_end == UINT64_MAX
                                ? 0.0
                                : static_cast<double>(r_.rules.q.ts_end));
        request.chunk_count = chunk_count;
        request.by_start = true;
        auto pruned =
            co_await trace::index::plan::prune_file(std::move(request));
        if (!pruned) co_return pruned.error();
        if (!pruned->file_may_match) co_return dstd::Result<void>{};
        if (!pruned->all_chunks) {
            chunks.assign(pruned->candidates.begin(), pruned->candidates.end());
            pruned_to_list = true;
        }
    }
    if (!pruned_to_list)
        for (std::size_t c = 0; c < chunk_count; ++c) chunks.push_back(c);
    for (std::uint64_t c : chunks) {
        if (c >= chunk_count) continue;
        ChunkJob job;
        job.chunk = static_cast<std::uint32_t>(c);
        if (file != nullptr) job.file = *file;
        job.all = true;
        jobs.push_back(std::move(job));
    }
    co_return dstd::Result<void>{};
}

dstd::Result<bool> Task::holds_fields(const trace::index::FileRef& file) {
    const AggQuery& q = r_.rules.q;
    trace::index::plan::FileIndexData data;
    const auto bound =
        trace::index::plan::bind_file(data, *src_.snapshot, file);
    if (!bound.has_value()) return bound.error();
    if (!*bound || data.by_path) return *bound;

    bool held = data.holds_builtin(BuiltinField::Ph);
    const auto check = [&](BuiltinField field, bool needed) {
        if (!needed || !held) return;
        const auto zero = data.stored_zero(field);
        held = zero != trace::index::plan::StoredZero::Unknown;
        if (zero == trace::index::plan::StoredZero::Missing)
            no_empty_ = static_cast<std::uint16_t>(
                no_empty_ | 1U << static_cast<unsigned>(field));
    };
    const AggKeep& keep = q.keep;
    check(BuiltinField::Fhash, q.by_file || keep.files || keep.pid_files);
    const auto is_read = [&](BuiltinField field) {
        return (q.reads_builtins & duql::field_bit(field)) != 0;
    };
    check(BuiltinField::Cat,
          !r_.rules.file_rows &&
              (is_read(BuiltinField::Cat) || !q.categories.empty()));
    check(BuiltinField::Name,
          !r_.rules.file_rows &&
              (is_read(BuiltinField::Name) || !q.names.empty()));
    check(BuiltinField::Hhash, q.by_host || !q.hosts.empty());
    check(BuiltinField::Pid, q.by_pid || !q.pids.empty() || keep.pids ||
                                 keep.pid_tids || keep.pid_files ||
                                 keep.pid_spans);
    check(BuiltinField::Tid, q.by_tid || keep.tids || keep.pid_tids);
    check(BuiltinField::Ts, r_.rules.reads_times || keep.pid_spans);
    if (held && q.exact_categories && !q.categories.empty()) {
        dstd::StringViewMap<std::uint64_t> texts;
        const auto events = data.event_count();
        const auto whole =
            events ? trace::index::schemas::dft::add_path_counts(
                         *src_.snapshot, file, "cat", *events, texts)
                   : dstd::Result<bool>(false);
        if (!whole.has_value()) return whole.error();
        held = *whole && r_.rules.tells_categories(texts);
    }
    // A pre-aggregated counter has its duration in its args, and the partials
    // take it from there. take_partial() finds the other events.
    if (is_read(BuiltinField::Dur)) {
        has_arg_dur_ = data.path_stat("args.dur") || data.has_below("args.dur");
        held = held && data.zones_hold("dur");
    }
    if (data.error) return *data.error;
    return held;
}

AggGroup Task::file_group(std::uint32_t file_id, AggKind kind) {
    auto it = file_keys_.find(file_id);
    if (it == file_keys_.end()) {
        AggKey key;
        if (file_id != trace::index::store::layout::agg_kind::NO_FILE)
            set_file_key(key, text_of(file_id), r_.rules.strings);
        it = file_keys_.emplace(file_id, key).first;
    }
    constexpr std::uint32_t NO_ID = dstd::StringIntern::NO_ID;
    return {NO_ID,
            NO_ID,
            NO_ID,
            NO_ID,
            kind,
            it->second.file,
            it->second.file_text};
}

void Task::take_partial(std::uint32_t chunk, const AggGroup& group,
                        dstd::Span<const std::uint8_t> bytes) {
    if (r_.reread_only && !r_.has_time && r_.rules.pids.empty()) {
        queue_reread(chunk, group);
        return;
    }
    trace::index::schemas::dft::agg::AggPartial::Fields keep;
    keep.quantiles = r_.rules.q.quantiles && !r_.reread_only;
    keep.bins = r_.rules.q.sums_only && !r_.reread_only;
    const AggKeep& kept = r_.rules.q.keep;
    keep.offset = kept.offset;
    keep.pid_spans = kept.pid_spans;
    keep.files = kept.files;
    keep.pid_tids = kept.pid_tids;
    keep.pid_files = kept.pid_files;
    keep.pids = kept.pids || r_.rules.q.by_pid || !r_.rules.pids.empty();
    keep.tids = kept.tids || r_.rules.q.by_tid;
    auto parsed = trace::index::schemas::dft::agg::AggPartial::deserialize(
        dstd::Span<const std::uint8_t>(bytes.data(), bytes.size()),
        r_.rules.q.config.sketch_accuracy, keep);
    if (!parsed) {
        if (!failure_)
            failure_ = dstd::Error(common::ErrorCode::Parse,
                                   "aggregation partial: malformed record");
        return;
    }
    trace::index::schemas::dft::agg::AggPartial& p = *parsed;
    if (p.count == 0) {
        ++stats.partials_pruned;
        return;
    }
    // An older build let an end past 2^64 wrap.
    const auto longest = static_cast<std::uint64_t>(p.duration.emax);
    if (p.ts > p.ts_last_start ||
        (r_.rules.reads_times && p.te != UINT64_MAX && p.duration.n != 0 &&
         dstd::bits::add_sat(p.ts_last_start, longest) == UINT64_MAX) ||
        (has_arg_dur_ && group.kind == AggKind::Event &&
         p.duration_values != p.count)) {
        queue_reread(chunk, group);
        return;
    }
    if (r_.has_time && (p.ts_last_start < r_.rules.q.ts_begin ||
                        !r_.rules.is_before_end(p.ts))) {
        ++stats.partials_pruned;
        return;
    }
    const PidFit fit = pid_fit(p);
    if (fit == PidFit::None) {
        ++stats.partials_pruned;
        return;
    }
    const bool inside =
        !r_.has_time || (p.ts >= r_.rules.q.ts_begin &&
                         r_.rules.is_before_end(p.ts_last_start));
    if (r_.reread_only || !inside || fit != PidFit::All ||
        (r_.rules.q.quantiles && quantiles_missing(p))) {
        queue_reread(chunk, group);
        return;
    }

    AggKey key;
    const auto text = [&](std::uint32_t id, BuiltinField field) {
        return id == dstd::StringIntern::NO_ID && !is_no_text(field)
                   ? r_.rules.empty_text
                   : id;
    };
    // A per-file partial tells no category, name and host.
    if (!r_.rules.file_rows) {
        key.cat = text(group.cat, BuiltinField::Cat);
        key.name = text(group.name, BuiltinField::Name);
        if (r_.rules.q.by_host)
            key.host = text(group.host, BuiltinField::Hhash);
    }
    if (r_.rules.q.by_extra) key.extra = group.extra;
    if (r_.rules.q.by_kind) key.kind = group.kind;
    if (r_.rules.file_rows) {
        key.file = group.file;
        key.file_text = group.file == 0
                            ? text(group.file_text, BuiltinField::Fhash)
                            : group.file_text;
    }
    bool split = false;
    if (r_.rules.q.by_pid) {
        const auto ids = p.pids.ids();
        if (!p.pids.is_exact() || ids.size() != 1)
            split = true;
        else
            key.pid = ids[0];
    }
    if (r_.rules.q.by_tid) {
        const auto ids = p.tids.ids();
        if (!p.tids.is_exact() || ids.size() != 1)
            split = true;
        else
            key.tid = ids[0];
    }
    if (r_.rules.q.window_us != 0) {
        key.window = r_.rules.bucket(p.ts);
        if (r_.rules.bucket(p.ts_last_start) != key.window) split = true;
    }
    trim_row(p, kept);
    if (split) {
        if (!bins_answer(p)) {
            queue_reread(chunk, group);
            return;
        }
        take_bins(p, key);
        return;
    }

    ++stats.partials_merged;
    auto it = rows.find(key);
    if (it == rows.end())
        rows.emplace(key, std::move(p));
    else
        it->second.merge(p);
}

bool Task::bins_answer(
    const trace::index::schemas::dft::agg::AggPartial& p) const {
    if (!r_.rules.q.sums_only || r_.rules.q.quantiles) return false;
    if (p.bin_interval == 0 || p.bins.empty()) return false;
    return r_.rules.q.window_us == 0 ||
           r_.rules.q.window_us % p.bin_interval == 0;
}

void Task::take_bins(const trace::index::schemas::dft::agg::AggPartial& p,
                     AggKey key) {
    const auto stat_of = [](std::uint64_t n, std::uint64_t sum) {
        dataframe::FieldStat s;
        if (n == 0) return s;
        s.n = n;
        s.sum = static_cast<double>(sum);
        s.domain = dataframe::FieldStatDomain::U64;
        s.esum = std::bit_cast<std::int64_t>(sum);
        return s;
    };
    for (const trace::index::schemas::dft::agg::TimeBin& b : p.bins) {
        if (r_.rules.q.by_pid) key.pid = b.pid;
        if (r_.rules.q.by_tid) key.tid = b.tid;
        if (r_.rules.q.window_us != 0)
            key.window = (b.bin * p.bin_interval / r_.rules.q.window_us) *
                         r_.rules.q.window_us;
        auto it = rows.find(key);
        if (it == rows.end())
            it = rows.emplace(key, trace::index::schemas::dft::agg::AggPartial(
                                       r_.rules.q.config.sketch_accuracy))
                     .first;
        trace::index::schemas::dft::agg::AggPartial& row = it->second;
        row.count += b.count;
        row.duration.merge(stat_of(b.duration_n, b.duration_sum));
        row.size.merge(stat_of(b.size_n, b.size_sum));
        row.duration_values += b.duration_n;
        row.size_values += b.size_n;
    }
    ++stats.partials_binned;
}

coro::CoroTask<dstd::Result<dstd::SharedPtr<trace::reader::internal::Reader>>>
Task::open_reader(dstd::Path path) {
    auto input =
        trace::reader::IndexedReadInput::from_file(path).with_index(src_.path);
    trace::reader::IndexedFileReaderUtility utility;
    auto opened = co_await utility(input);
    co_return opened;
}

auto make_reread_stream(reader::internal::Reader& reader, std::size_t from,
                        std::size_t to) {
    return reader.stream(reader::internal::StreamConfig()
                             .stream_type(reader::internal::StreamType::Bytes)
                             .range_type(reader::internal::RangeType::ByteRange)
                             .buffer_size(STREAM_BUFFER_BYTES)
                             .small_window(true)
                             .from(from)
                             .to(to));
}

coro::CoroTask<dstd::Result<dstd::String>> Task::tail_before(
    reader::internal::Reader& reader, const ChunkJob& job,
    const trace::index::gzip::ChunkSpan* spans) {
    dstd::String tail;
    for (auto k = job.chunk; k-- > 0;) {
        if (spans[k].uc_size == 0) continue;
        auto streamed = make_reread_stream(
            reader, spans[k].uc_offset, spans[k].uc_offset + spans[k].uc_size);
        if (!streamed) co_return streamed.error();
        auto stream = std::move(*streamed);
        dstd::String after;  // bytes after the last newline seen in chunk k
        bool found = false;
        while (!stream->done()) {
            if (r_.cancelled()) co_return dstd::String();
            auto read = co_await stream->read_async();
            if (!read) co_return read.error();
            const auto piece = *read;
            if (piece.empty()) break;
            const dstd::StringView data(piece.data(), piece.size());
            const std::size_t nl = data.rfind('\n');
            if (nl == dstd::StringView::npos) {
                after.append(data);
            } else {
                after.assign(data.substr(nl + 1));
                found = true;
            }
        }
        tail.insert(0, after);
        if (found) break;
    }
    co_return tail;
}

coro::CoroTask<dstd::Result<void>> Task::read_chunk(
    dstd::Path path, const trace::index::gzip::ChunkSpan& span,
    const ChunkJob& job, const trace::index::gzip::ChunkSpan* spans) {
    ++stats.chunks_reread;
    dstd::HashSet<AggGroup, AggGroupHash> wanted;
    if (!job.all) wanted.insert(job.groups.begin(), job.groups.end());
    const dstd::HashSet<AggGroup, AggGroupHash>* filter =
        job.all ? nullptr : &wanted;

    auto opened = co_await open_reader(path);
    if (!opened) co_return opened.error();
    auto reader = std::move(*opened);
    const std::uint64_t from = job.whole_file ? 0 : span.uc_offset;
    const std::uint64_t to =
        job.whole_file ? reader->max_bytes() : span.uc_offset + span.uc_size;
    // The last line of a file may lack its newline, and no count has it.
    const bool ends_file = to >= reader->max_bytes();
    if (from >= to || (!ends_file && span.first_line_num > span.last_line_num))
        co_return dstd::Result<void>{};
    auto buf = dstd::make_shared<dstd::String>();
    if (!job.whole_file && span.opens_mid_line) {
        auto tail = co_await tail_before(*reader, job, spans);
        if (!tail) co_return tail.error();
        buf->swap(*tail);
    }
    auto streamed = make_reread_stream(*reader, from, to);
    if (!streamed) co_return streamed.error();
    auto stream = std::move(*streamed);
    json::RecordParser parser;
    dstd::InternCache cache(r_.rules.read);
    views::detail::DecodeHints hints;
    FoldEvent event;
    std::size_t line_number = 0;
    std::uint64_t lines = 0;
    const auto fold_lines = [&](std::size_t whole) {
        trace::strip_array_delimiters(buf->data(), whole);
        const char* counted = buf->data();
        trace::parse_buffer(
            parser, buf, whole, job.chunk, line_number,
            [&](const trace::EventRecord& rec) {
                std::uint16_t odd = 0;
                const auto note = [&] {
                    if (odd == 0) return;
                    lines += static_cast<std::uint64_t>(
                        std::count(counted, rec.source.data(), '\n'));
                    counted = rec.source.data();
                    unfit.add(odd, 0, 1 + lines);
                };
                if (r_.rules.q.filter &&
                    !duql::evaluate(
                        duql::detail::QueryAccess::root(*r_.rules.q.filter),
                        rec.json,
                        {.builtins = true, .line = rec.line, .unfit = &odd})) {
                    note();
                    return;
                }
                views::detail::build_fold_event_into(
                    event, rec.ev, rec.args_dom, rec.has_args, r_.rules.read,
                    true, nullptr, &cache, &hints);
                views::detail::settle_builtins(
                    event, rec.ev, rec.json.element(), rec.line, r_.rules.read);
                odd = static_cast<std::uint16_t>(
                    odd | (views::detail::unfit_fields(event) &
                           r_.rules.q.reads_builtins));
                note();
                folder_.add_event(event, filter);
                stats.max_batch_events = 1;
            },
            &stats.dropped_lines);
        lines += static_cast<std::uint64_t>(std::count(
            counted, static_cast<const char*>(buf->data()) + whole, '\n'));
    };
    auto used = buf->size();
    while (!stream->done()) {
        if (r_.cancelled()) co_return dstd::Result<void>{};
        const auto occupied = used + simdjson::SIMDJSON_PADDING;
        if (buf->size() <= occupied)
            buf->resize(occupied + STREAM_BUFFER_BYTES);
        auto read = co_await stream->read_async(buf->data() + used,
                                                buf->size() - occupied);
        if (!read) co_return read.error();
        if (*read == 0) break;
        const auto nl = dstd::StringView(buf->data() + used, *read).rfind('\n');
        used += *read;
        if (nl == dstd::StringView::npos) continue;

        // A line belongs to the chunk that holds its newline. Only the
        // unfinished suffix moves when the next part arrives.
        const auto whole = used - *read + nl + 1;
        fold_lines(whole);
        used -= whole;
        dstd::String::traits_type::move(buf->data(), buf->data() + whole, used);
    }
    if (ends_file && used > 0) {
        buf->resize(used + 1 + simdjson::SIMDJSON_PADDING);
        (*buf)[used] = '\n';
        fold_lines(used + 1);
    }
    co_return dstd::Result<void>{};
}

}  // namespace

coro::CoroTask<dstd::Result<AggQueryResult>> run_agg_query(
    const AggQuery& query) {
    AggQueryResult result;
    Runner runner(query, result);
    auto ran = co_await runner.run();
    if (!ran) co_return ran.error();
    co_return result;
}

}  // namespace dftracer::utils::trace
