// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/json/canonical.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/value_access.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/chunk_indexer.h>
#include <dftracer/utils/trace/index/build/file_admission.h>
#include <dftracer/utils/trace/index/build/file_group.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/cache/mv_store.h>
#include <dftracer/utils/trace/index/cache/rollup_store.h>
#include <dftracer/utils/trace/index/extensions/bloom_fold.h>
#include <dftracer/utils/trace/index/extensions/kinds/time_bounds.h>
#include <dftracer/utils/trace/index/extensions/rowset_fold.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/file_index_data.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/plan/view_resolver.h>
#include <dftracer/utils/trace/index/source.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/index_root.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/aggfold.h>
#include <dftracer/utils/trace/views/containment_fold.h>
#include <dftracer/utils/trace/views/coverage.h>
#include <dftracer/utils/trace/views/engine_agg_fold.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/index_records_fold.h>
#include <dftracer/utils/trace/views/index_rule_fold.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/pipeline.h>
#include <dftracer/utils/trace/views/stream_row_fold.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_agg_partials.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_counter_format.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <dftracer/utils/trace/views/view_scanner_utility.h>
#include <dftracer/utils/trace/views/view_system_collect.h>
#include <dftracer/utils/trace/writer/output_writer.h>
#include <fcntl.h>
#include <simdjson.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <exception>
#include <limits>
#include <mutex>
#include <numeric>
#include <thread>

// The View terminals: each lowers a ViewPlan onto the module pieces and runs a
// pruned parallel scan. The scan Source lives in view_scan (gather_units +
// make_vdef); the group/agg fold in view_aggregate; ph=2 emission in
// view_counter_format; out-of-core spill in view_spill. A terminal is therefore
// "gather units -> fan out a scan -> feed each batch to its own body (write /
// fold / spill / write_chunk / branch-route)". The bodies differ on purpose;
// only the shared scan setup is factored out.
namespace dftracer::utils::trace::views::detail {

namespace {

// Persists `state` as the rollup of `plan` under `rdir`; a failure only warns.
// `what` qualifies the warning.
void persist_rollup_state(const ViewPlan& plan, dstd::PathView rdir,
                          const dataframe::AggState& state,
                          dstd::StringView what) {
    if (dftracer::utils::trace::index::cache::has_unsettled_file(plan)) return;
    auto db = dftracer::utils::trace::index::cache::open_rollup_db(
        rdir,
        dftracer::utils::trace::index::cache::CacheStore::Mode::ReadWrite);
    if (!db) return;
    const auto persisted = dftracer::utils::trace::index::cache::persist_rollup(
        *db, dftracer::utils::trace::index::cache::plan_signature(plan),
        dftracer::utils::trace::index::cache::rest_signature(plan),
        plan.time_bucket_us, plan.group_by, state);
    if (!persisted)
        DFTRACER_UTILS_LOG_WARN("rollup materialize{} skipped: {}", what,
                                persisted.error().message());
}

bool can_keep_rollup(const ViewPlan& plan, dstd::PathView rdir) {
    return !dftracer::utils::trace::index::cache::has_unsettled_file(plan) &&
           dftracer::utils::trace::index::cache::open_rollup_db(
               rdir, dftracer::utils::trace::index::cache::CacheStore::Mode::
                         ReadWrite) != nullptr;
}

}  // namespace

// Every file is a clean first touch: it has an index path with no store yet,
// so a bootstrap can build it (and there is nothing to read instead).
static bool all_files_fresh(const ViewPlan& plan) {
    const dstd::Path* checked = nullptr;
    for (const auto& f : plan.files) {
        if (f.index_path.empty()) return false;
        if (checked && *checked == f.index_path) continue;
        if (common::input_exists(
                dftracer::utils::trace::index::store_of(f.index_path)))
            return false;
        checked = &f.index_path;
    }
    return true;
}

bool export_bootstrap_eligible(const ViewPlan& plan) {
    return reads_each_record(plan) && plan.select.empty() &&
           !plan.files.empty() && !plan.cancelled && all_files_fresh(plan);
}

// Appends the selected paths of one NDJSON event to `out` as a flat JSON object
// keyed by path. A path the record lacks is read under `args` when
// `args_fallback`, and a line that cannot be read is appended as it is. An
// export runs on pooled threads, so `parser` is the caller's.
static dstd::Result<void> project_event(simdjson::dom::parser& parser,
                                        dstd::StringView ev,
                                        dstd::Span<const dstd::String> select,
                                        bool args_fallback, dstd::String& out) {
    constexpr dstd::StringView STEP = "write of a view, projected line";
    auto parsed = json::try_parse(parser, ev, STEP);
    if (parsed && parsed->error())
        parsed = json::try_parse_refused(parser, ev, STEP);
    if (!parsed) return parsed.error();
    simdjson::dom::element doc;
    if (parsed->get(doc) || !doc.is_object()) {
        if (auto grown = dstd::grow(out, ev.size(), STEP); !grown) return grown;
        out += ev;
        return {};
    }
    const json::JsonValue root(doc);
    if (auto grown = dstd::grow(out, 1, STEP); !grown) return grown;
    out += '{';
    bool first = true;
    dstd::String key;
    for (const auto& sel : select) {
        const dstd::StringView name = select_source_field(sel);
        json::JsonValue val = root.at_column(name);
        if (!val.exists() && args_fallback && !common::has_args_prefix(name))
            val = root.at_column(dstd::fmt<"args.{}">(name));
        if (!val.exists()) continue;
        const dstd::StringView shown = common::column_key_view(name, key);
        constexpr dstd::StringView BEFORE = ",\"";
        constexpr dstd::StringView AFTER = "\":";
        auto grown = dstd::grow(
            out, BEFORE.size() + json::escaped_json_size(shown) + AFTER.size(),
            STEP);
        if (!grown) return grown;
        out += first ? BEFORE.substr(1) : BEFORE;
        first = false;
        json::append_json_escaped(out, shown);
        out += AFTER;
        auto appended = json::try_append_canonical_json(out, val.raw(), STEP);
        if (!appended) return appended;
    }
    if (auto grown = dstd::grow(out, 1, STEP); !grown) return grown;
    out += '}';
    return {};
}

bool collect_bootstrap_eligible(const ViewPlan& plan) {
    // A lookup needs effective_query to bind its rows before the fold.
    if (plan.files.empty() || plan.time_range || plan.cancelled ||
        plan.build_step)
        return false;
    if (plan.query && !query_evaluable_by_fold(*plan.query)) return false;
    // The pass applies plan.query, not the schema's data rowset filter that
    // effective_query adds.
    const dstd::String& data = plan_record_schema(plan).data;
    if (!plan.all_records && !data.empty() &&
        data != dftracer::utils::trace::index::NO_METADATA)
        return false;
    // The build decodes no record without a phase, which is a row here.
    if (plan.all_records && !plan_by_path(plan)) return false;
    // A partial source (chunk-stats fast path) answers only from an existing
    // index, so it contributes nothing once all_files_fresh holds - no need to
    // exclude it here.
    return all_files_fresh(plan);
}

namespace {

// Builds the gzip index artifacts of `file` with `visitors` in `scope` into
// `*out`. A named coroutine with by-value parameters rather than a capturing
// lambda that holds the visitor list on its frame (CP.51; see the GCC frame
// notes in the coroutine caveats).
//
// The descriptor is the one open_bootstrap_source hashed.
coro::CoroTask<void> build_bootstrap_artifacts(
    coro::Scope& scope, dstd::Path file,
    dftracer::utils::trace::index::gzip::CheckpointIndexer::VisitorList
        visitors,
    dstd::Result<trace::index::gzip::GzipBuildArtifacts>* out, std::size_t ways,
    dstd::SharedPtr<dstd::File> source) {
    auto built = co_await dftracer::utils::trace::index::gzip::
        build_gzip_index_artifacts(
            source->native_handle(), file,
            dftracer::utils::trace::index::gzip::CheckpointIndexer::
                DEFAULT_CHECKPOINT_SIZE,
            visitors, &scope, nullptr, ways);
    *out = std::move(built);
}

// The file's descriptor, its size and its hash: the build needs them before
// the folds run, and the artifacts read the same descriptor.
struct BootstrapSource {
    dstd::SharedPtr<dstd::File> fd;
    std::uint64_t size = 0;
    std::uint64_t mtime_ns = 0;
    std::uint64_t hash = 0;
};

dstd::Result<BootstrapSource> open_bootstrap_source(
    dstd::PathView file, dstd::SharedPtr<dstd::File> shared) {
    // A region, not an async op: a task that resumes on another worker frees
    // its memory away from the owning heap, and the view's peak grows.
    coro::BlockingRegion blocking;
    BootstrapSource out;
    if (!shared) {
        auto opened = dstd::File::open(file, {});
        if (!opened) return opened.error();
        shared = dstd::make_shared<dstd::File>(std::move(*opened));
    }
    const auto info = shared->stat();
    if (!info) return info.error();
    out.fd = std::move(shared);
    out.size = info->size;
    out.mtime_ns = info->mtime_ns;
    out.hash = fileio::calculate_file_hash(*out.fd, out.size);
    return out;
}

struct BootstrapRoot {
    dstd::Path index_path;
    dstd::Vector<std::size_t> members;
    dstd::Optional<dftracer::utils::trace::index::Index> index;
    dstd::String index_error;
};

// Every index root of a bootstrap is held read-write until the last commit.
struct BootstrapStores {
    BootstrapStores() = default;
    BootstrapStores(const BootstrapStores&) = delete;
    BootstrapStores& operator=(const BootstrapStores&) = delete;

    dstd::Map<trace::internal::IndexRoot*,
              dstd::SharedPtr<trace::internal::IndexRoot>>
        held;
    dstd::Vector<trace::internal::RootPermit> building;
    dstd::Vector<dstd::UniquePtr<BootstrapRoot>> roots;
};

// A build holds the root read-write until its last commit. A scan that starts
// meanwhile would take the root for a built index, so the build is serialized
// with the metadata reads of the same root.
coro::CoroTask<void> open_bootstrap_stores(const ViewPlan& plan,
                                           BootstrapStores& out) {
    const std::size_t n = plan.files.size();
    dstd::Map<dstd::Path, dstd::Vector<std::size_t>> by_index;
    for (std::size_t i = 0; i < n; ++i)
        by_index[plan.files[i].index_path].push_back(i);
    for (const auto& entry : by_index) {
        auto root = trace::internal::index_root(entry.first);
        out.held.emplace(root.get(), std::move(root));
    }
    for (const auto& entry : out.held) {
        co_await entry.second->gate.acquire(
            trace::internal::IndexRoot::ALL_PERMITS);
        out.building.emplace_back(*entry.second,
                                  trace::internal::IndexRoot::ALL_PERMITS);
    }
    out.roots.reserve(by_index.size());
    for (const auto& [index_path, members] : by_index) {
        auto store = dstd::make_unique<BootstrapRoot>();
        store->index_path = index_path;
        store->members.assign(members.begin(), members.end());
        auto opened = dftracer::utils::trace::index::Index::open(
            dftracer::utils::trace::index::normalize_index_root(index_path));
        if (opened)
            store->index.emplace(std::move(*opened));
        else
            store->index_error = dstd::String(opened.error().message());
        out.roots.push_back(std::move(store));
    }
}

// The build of `file`, which must exist before its folds run so one that
// spills writes its runs into the file it parses. `failure` is set when the
// index cannot hold it.
struct BootstrapBuild {
    dstd::Optional<dftracer::utils::trace::index::FileBuild> build;
    dstd::String failure;
};

BootstrapBuild open_bootstrap_build(BootstrapRoot& root, dstd::PathView file,
                                    const BootstrapSource& source) {
    BootstrapBuild out;
    if (!root.index) {
        out.failure = root.index_error;
        return out;
    }
    const dstd::String logical = fileio::get_logical_path(file);
    auto started = root.index->build(
        logical,
        trace::index::SourceStat{source.mtime_ns, source.size, source.hash});
    if (started)
        out.build.emplace(std::move(*started));
    else
        out.failure = dstd::String(started.error().message());
    return out;
}

// Puts the file's index, the tier its runs staged included, into its build.
dstd::Result<void> fill_bootstrap_file(
    dftracer::utils::trace::index::FileBuild& build,
    const dftracer::utils::trace::index::gzip::GzipBuildArtifacts& arts,
    const dftracer::utils::trace::index::RecordSchema& schema,
    dftracer::utils::trace::index::extensions::BloomFold& bloom,
    dftracer::utils::trace::index::extensions::RowSetFold& rowsets) {
    trace::index::gzip::persist_gzip_index_artifacts(build, arts);
    // The new members renumber the chunks the old copies describe.
    trace::index::clear_chunk_copies(build);
    trace::index::put_profile(build, schema.id);
    build.finish(trace::index::store::IndexExtension::Profile,
                 schema.params_hash());
    auto bloom_written = bloom.write(build);
    if (!bloom_written) return bloom_written.error();
    return rowsets.write(build);
}

// Publishes the files of `group` in one record. The lines are already out in
// the export, so a failed index write is logged and the export stays whole.
// Returns false when a file did not publish.
coro::CoroTask<bool> commit_bootstrap(
    dftracer::utils::trace::index::build::FileGroup& group) {
    auto result = co_await group.commit();
    for (const auto& failure : result.failures)
        DFTRACER_UTILS_LOG_ERROR("bootstrap index write failed for {}: {}",
                                 failure.path, failure.error.message());
    co_return result.failures.empty();
}

// An IndexVisitor that streams a member's plaintext lines straight to the
// export sink, without the metadata records when `drop_metadata`. Carries the
// partial last line across on_chunk calls so an event straddling an inflate
// boundary is written whole.
class SinkWriterVisitor
    : public dftracer::utils::trace::index::build::IndexVisitor {
   public:
    SinkWriterVisitor(ExportSink& sink, bool drop_metadata)
        : sink_(&sink), drop_metadata_(drop_metadata) {}
    /// Whether the sink has lines of this file.
    bool has_written() const { return has_written_; }
    void begin(std::size_t) override {}
    coro::CoroTask<dstd::Result<void>> on_checkpoint(std::size_t) override {
        co_return dstd::Result<void>{};
    }
    coro::CoroTask<dstd::Result<void>> on_chunk(dstd::StringView data,
                                                std::size_t) override {
        buf_.append(data);
        const std::size_t last_nl = buf_.rfind('\n');
        if (last_nl == dstd::String::npos) co_return dstd::Result<void>{};
        if (!drop_metadata_) {
            write(dstd::StringView(buf_.data(), last_nl + 1));
        } else {
            kept_.clear();
            std::size_t pos = 0;
            while (pos <= last_nl) {
                const std::size_t nl = buf_.find('\n', pos);
                const dstd::StringView line(buf_.data() + pos, nl - pos);
                if (is_kept(line)) {
                    kept_.append(line);
                    kept_.push_back('\n');
                }
                pos = nl + 1;
            }
            if (!kept_.empty()) write(kept_);
        }
        buf_.erase(0, last_nl + 1);
        co_return dstd::Result<void>{};
    }

   private:
    void write(dstd::StringView lines) {
        has_written_ = true;
        std::lock_guard<std::mutex> lk(SinkAccess::mutex(*sink_));
        sink_->write(lines);
    }

    // A line that is no record stays as it is.
    bool is_kept(dstd::StringView line) {
        auto parsed = doc_.parse(line);
        return !parsed || parsed->type() != json::Value::Type::Object ||
               !trace::leaves_out(trace::record_kind(*parsed), false);
    }

    ExportSink* sink_;
    bool drop_metadata_;
    bool has_written_ = false;
    dstd::String buf_;
    dstd::String kept_;
    json::Document doc_;
};

// First-touch full export: for an unindexed, unfiltered whole-trace dump, one
// raw-gzip pass per file streams every line to the sink AND builds the index.
// Returns false unless every file is a clean first touch and the export is a
// plain full dump (no filter, window, pagination, or phase/metadata selection),
// so anything else falls through to the streaming scanner path. A file that the
// index refuses is an error; the lines of the files before it are in the sink.
// So is any failure after the first line, as a scan would write it twice.
coro::CoroTask<dstd::Result<bool>> try_export_bootstrap(const ViewPlan& plan,
                                                        ExportSink& sink) {
    if (!export_bootstrap_eligible(plan)) co_return false;

    BootstrapStores stores;
    co_await open_bootstrap_stores(plan, stores);
    dstd::Map<dstd::Path, std::size_t> slot_of;
    for (std::size_t r = 0; r < stores.roots.size(); ++r)
        slot_of.emplace(stores.roots[r]->index_path, r);

    dstd::Vector<dftracer::utils::trace::index::build::FileGroup> pending(
        stores.roots.size());
    for (std::size_t i = 0; i < plan.files.size(); ++i) {
        const auto& f = plan.files[i];
        const std::size_t slot = slot_of.find(f.index_path)->second;
        BootstrapRoot& root = *stores.roots[slot];
        const auto opened = open_bootstrap_source(f.file_path, f.fd);
        if (!opened) {
            for (auto& group : pending) co_await commit_bootstrap(group);
            if (i > 0) co_return opened.error();
            co_return false;
        }
        const BootstrapSource& source = *opened;
        auto started = open_bootstrap_build(root, f.file_path, source);
        dftracer::utils::dstd::StringIntern intern;
        const auto& schema = plan_record_schema(plan);
        dftracer::utils::trace::index::extensions::BloomFold bloom(
            intern,
            dftracer::utils::trace::index::build::for_schema({}, schema));
        dftracer::utils::trace::index::extensions::RowSetFold rowsets(
            intern, dftracer::utils::trace::index::indexed_rowsets(schema));
        std::array<Fold*, 2> folds{&bloom, &rowsets};
        dftracer::utils::trace::index::build::IndexFoldDriver driver(
            intern, folds, f.file_path, f.index_path);
        driver.set_record_schema(schema);
        // Path-decoded records have no phase: every one is data.
        SinkWriterVisitor writer(sink, !plan.all_records &&
                                           !schema.data.empty() &&
                                           !plan_by_path(plan));

        dstd::Result<trace::index::gzip::GzipBuildArtifacts> arts =
            trace::index::gzip::GzipBuildArtifacts{};
        trace::index::gzip::CheckpointIndexer::VisitorList visitors;
        visitors.emplace_back(driver);
        visitors.emplace_back(writer);
        co_await coro::with_scope([&](coro::Scope& scope) {
            return build_bootstrap_artifacts(scope, f.file_path,
                                             std::move(visitors), &arts,
                                             std::size_t{0}, source.fd);
        });
        if (!arts) {
            for (auto& group : pending) co_await commit_bootstrap(group);
            // After any other failure the scan still reads the file.
            if (trace::index::gzip::is_refused(arts.error()))
                co_return trace::index::gzip::read_error_of(f.file_path,
                                                            arts.error());
            if (i > 0 || writer.has_written()) co_return arts.error();
            co_return false;
        }
        driver.seal();
        if (!started.build) {
            DFTRACER_UTILS_LOG_ERROR("bootstrap index write failed for {}: {}",
                                     f.file_path, started.failure);
            continue;
        }
        const auto filled =
            fill_bootstrap_file(*started.build, *arts, schema, bloom, rowsets);
        if (!filled) {
            DFTRACER_UTILS_LOG_ERROR("bootstrap index write failed for {}: {}",
                                     f.file_path, filled.error().message());
            continue;
        }
        const auto staged =
            co_await pending[slot].add(std::move(*started.build), 0,
                                       fileio::get_logical_path(f.file_path));
        if (!staged.has_value()) {
            DFTRACER_UTILS_LOG_ERROR("bootstrap index write failed for {}: {}",
                                     f.file_path, staged.error().message());
            continue;
        }
        if (pending[slot].full()) co_await commit_bootstrap(pending[slot]);
    }
    for (auto& group : pending) co_await commit_bootstrap(group);
    co_return true;
}

}  // namespace

namespace {

// Re-point a read at a materialized filtered-trace view that subsumes it, if
// one exists. The predicate/window/phase are kept so the scan re-applies them
// on the (smaller) MV rows - the compensation that makes reuse correct even
// when the MV is broader than the query.
dstd::Result<ViewPlan> redirect_reads(const ViewPlan& plan,
                                      bool* redirected = nullptr) {
    if (auto resolved = resolve_record_schema(plan); !resolved)
        return resolved.error();
    ViewPlan eff = plan;
    if (auto mv =
            dftracer::utils::trace::index::cache::find_subsuming_view(plan)) {
        eff.files = std::move(*mv);
        if (redirected) *redirected = true;
    }
    return eff;
}

}  // namespace

coro::CoroTask<dstd::Result<ExportStats>> run_export(const ViewPlan& base_plan,
                                                     ExportSink& sink) {
    bool from_mv = false;
    auto redirected = redirect_reads(base_plan, &from_mv);
    if (!redirected) co_return redirected.error();
    const ViewPlan plan = std::move(*redirected);
    // First touch: one raw-gzip pass dumps the trace and builds its index.
    // Named, not awaited in the condition; see try_serve_aggregate_no_scan.
    const auto bootstrapped = co_await try_export_bootstrap(plan, sink);
    if (!bootstrapped.has_value()) co_return bootstrapped.error();
    if (*bootstrapped) co_return ExportStats{};

    auto made = make_vdef(plan, /*for_aggregation=*/false);
    if (!made) co_return made.error();
    ViewDefinition vdef = std::move(*made);
    std::mutex& sink_mtx = SinkAccess::mutex(sink);
    // Pagination: skip `offset` events then write `limit`. The scan cap stops
    // the fan-out once offset+limit events are produced; the offset/limit
    // window is applied under the sink lock, so it is scan-order (not a stable
    // page).
    const std::uint64_t cap = plan.limit ? plan.offset + plan.limit : 0;
    std::uint64_t seen = 0, written = 0;
    // Build whatever index artifacts this scan can establish along the way.
    // Nothing attaches unless the scan already satisfies it, so this cannot
    // make the read slower than not having it.
    dftracer::utils::dstd::StringIntern intern;
    auto selected = select_index_folds(plan, vdef, intern);
    if (!selected) co_return selected.error();
    auto folds = std::move(*selected);
    dstd::Vector<Fold*> fold_ptrs;
    for (auto& f : folds) fold_ptrs.push_back(f.get());
    // Stream matched events; --select projects each one to the chosen fields
    // (SQL-style), otherwise they are written verbatim. The scan driver owns
    // the gather + fan-out. The projection parser is used under sink_mtx.
    dftracer::utils::json::RecordParser proj_parser;
    dstd::String projected;
    auto scanned = co_await for_each_scanned_batch(
        plan, vdef, /*slot_count=*/0, cap,
        [&](std::size_t,
            dstd::Span<const dstd::StringView> events) -> dstd::Result<void> {
            std::lock_guard<std::mutex> lk(sink_mtx);
            for (const auto& ev : events) {
                if (seen++ < plan.offset) continue;
                if (plan.limit && written >= plan.limit) break;
                if (plan.select.empty()) {
                    sink.write(ev);
                } else {
                    projected.clear();
                    auto put = project_event(proj_parser, ev, plan.select,
                                             vdef.args_fallback, projected);
                    if (!put) return put;
                    sink.write(projected);
                }
                sink.write("\n");
                ++written;
            }
            return {};
        },
        fold_ptrs, &intern);
    if (!scanned) co_return scanned.error();
    ExportStats stats = *scanned;
    stats.served_from_mv = from_mv;
    co_return stats;
}

namespace {

// A unit's share of the memory budget, given back once the unit is scanned
// and the writer has taken every batch it sent.
struct UnitHold {
    coro::AsyncSemaphore* budget;
    std::uint64_t bytes;
    UnitHold(coro::AsyncSemaphore* b, std::uint64_t n) : budget(b), bytes(n) {}
    UnitHold(const UnitHold&) = delete;
    UnitHold& operator=(const UnitHold&) = delete;
    ~UnitHold() { budget->release(bytes); }
};

struct LineBatch {
    dstd::String text;
    std::uint64_t line_count = 0;
    dstd::SharedPtr<UnitHold> hold;
};

// Drops the other lines.
void keep_lines(dstd::String& text, std::uint64_t first, std::uint64_t count) {
    const auto after = [&](std::size_t from, std::uint64_t lines) {
        for (; lines > 0; --lines) from = text.find('\n', from) + 1;
        return from;
    };
    const std::size_t begin = after(0, first);
    text.resize(after(begin, count));
    text.erase(0, begin);
}

}  // namespace

coro::CoroTask<dstd::Result<LineExport>> run_export_lines(
    const ViewPlan& plan, writer::OutputOptions options,
    const ProgressFn* progress) {
    constexpr std::size_t MAX_PRODUCERS = 16;

    auto made = make_vdef(plan, /*for_aggregation=*/false);
    if (!made) co_return made.error();
    ViewDefinition vdef = std::move(*made);
    std::uint64_t skipped = 0;
    auto gathered = co_await gather_units(plan, vdef, skipped);
    if (!gathered) co_return gathered.error();
    auto units = std::move(*gathered);

    options.rows = writer::OutputRows::Events;
    if (options.schema.empty()) options.schema = plan_record_schema(plan).id;
    options.memory_budget = memory::resolve_spill_budget(
        options.memory_budget != 0 ? options.memory_budget
                                   : plan.memory_budget);
    // Of nothing, every unit would start at once.
    const std::uint64_t scan_budget = std::max<std::uint64_t>(
        1, writer::split_sink_budget(options.memory_budget).scan);
    auto opening = writer::OutputWriter::open(std::move(options));
    if (!opening) co_return opening.error();
    writer::OutputWriter out = std::move(*opening);

    const std::size_t producer_count = std::max<std::size_t>(
        1, std::min<std::size_t>(units.size(), MAX_PRODUCERS));
    std::atomic<std::uint64_t> matched{0}, scanned{0}, units_done{0};
    std::atomic<std::uint64_t> invalid{0}, unconverted{0};
    // Set when the writer or a scan fails, so the producers stop.
    std::atomic<bool> failed{false};
    // Only the unit whose turn it is counts its lines for offset and limit.
    const bool windowed = plan.offset != 0 || plan.limit != 0;
    std::mutex unfit_mu;
    UnfitValues unfit;
    std::uint64_t seen = 0, kept = 0;
    std::atomic<bool> filled{false};
    std::mutex scan_error_mu;
    dstd::Optional<dstd::Error> scan_error;
    dstd::Optional<dstd::Error> write_error;
    dstd::Optional<writer::OutputSummary> summary;
    // As fuse does: a unit reserves unit_reserve_bytes from the scan's share
    // of the sink budget.
    coro::AsyncSemaphore budget(scan_budget);
    // A unit sends its lines and ends after the units before it. They are
    // claimed in order, so the first one never waits for budget they hold, and
    // the units at work are always `producer_count` in a row at most.
    dstd::Deque<coro::AsyncEvent> turns(producer_count);
    turns.front().set();
    coro::AsyncSemaphore claim(1);
    std::size_t next_unit = 0;
    auto ch = coro::make_channel<LineBatch>(2 * producer_count + 1);
    // One producer that every scan task shares. It is made before the
    // consumer waits and released when the last scan task ends, which closes
    // the channel.
    dstd::Optional<decltype(ch->producer())> prod;

    const auto fail_scan = [&](const dstd::Error& error) {
        {
            std::lock_guard<std::mutex> lk(scan_error_mu);
            if (!scan_error) scan_error = error;
        }
        failed.store(true, std::memory_order_relaxed);
    };
    const auto stopping = [&] {
        return is_cancelled(plan) || failed.load(std::memory_order_relaxed) ||
               filled.load(std::memory_order_relaxed);
    };
    // The first line in the window and the count from there on, of the next
    // `lines` lines. Only for the unit whose turn it is.
    const auto take_window = [&](std::uint64_t lines) {
        const std::uint64_t first =
            std::min(lines, plan.offset - std::min(seen, plan.offset));
        std::uint64_t count = lines - first;
        seen += lines;
        if (plan.limit != 0) {
            count = std::min(count, plan.limit - kept);
            kept += count;
            if (kept == plan.limit)
                filled.store(true, std::memory_order_relaxed);
        }
        return dstd::Pair<std::uint64_t, std::uint64_t>{first, count};
    };
    // No unit gives more lines than this to the window.
    constexpr std::uint64_t NO_MOST = std::numeric_limits<std::uint64_t>::max();
    const std::uint64_t most_lines =
        plan.limit == 0 || plan.limit > NO_MOST - plan.offset
            ? NO_MOST
            : plan.offset + plan.limit;
    const auto send_all =
        [&](dstd::Vector<LineBatch>& batches) -> coro::CoroTask<void> {
        for (LineBatch& batch : batches) {
            // A unit that stops early passes its turn on at once.
            if (stopping()) break;
            if (windowed) {
                const auto [first, count] = take_window(batch.line_count);
                if (count == 0) continue;
                if (count != batch.line_count)
                    keep_lines(batch.text, first, count);
            }
            auto sending = prod->send(std::move(batch));
            co_await std::move(sending);
        }
        batches.clear();
    };
    auto produce = [&]() -> coro::CoroTask<void> {
        dftracer::utils::json::RecordParser proj_parser;
        dstd::Vector<LineBatch> batches;
        for (;;) {
            std::size_t i = 0;
            dstd::SharedPtr<UnitHold> hold;
            {
                auto claiming = claim.permit();
                const auto claimed = co_await claiming;
                if (stopping() || next_unit == units.size()) co_return;
                const std::uint64_t reserve =
                    unit_reserve_bytes(units[next_unit]);
                auto acquiring = budget.acquire(reserve);
                co_await acquiring;
                hold = dstd::make_shared<UnitHold>(&budget, reserve);
                if (stopping()) co_return;
                i = next_unit++;
            }
            coro::AsyncEvent& turn = turns[i % producer_count];
            const auto pass = dstd::defer([&] {
                turn.reset();
                turns[(i + 1) % producer_count].set();
            });
            ViewScannerInput sin =
                make_scanner_input(units[i], vdef, vdef.query);
            ViewScannerUtility scanner;
            auto gen = scanner(sin);
            std::uint64_t unit_lines = 0;
            for (;;) {
#if DFTRACER_UTILS_TEST_PROBES
                if (auto* probe = g_scan_unit_probe.load())
                    probe(units[i], false);
#endif
                if (turn.is_set()) {
                    auto sending = send_all(batches);
                    co_await std::move(sending);
                }
                if (stopping()) co_return;
                auto next = co_await gen.next();
                if (!next) break;
                if (!*next) {
                    fail_scan(next->error());
                    co_return;
                }
                auto& b = *next;
                matched.fetch_add(b->events_matched, std::memory_order_relaxed);
                scanned.fetch_add(b->events_scanned, std::memory_order_relaxed);
                invalid.fetch_add(b->lines_invalid, std::memory_order_relaxed);
                unconverted.fetch_add(b->values_unconverted,
                                      std::memory_order_relaxed);
                if (b->unfit.count) {
                    std::lock_guard<std::mutex> lk(unfit_mu);
                    unfit.merge(b->unfit);
                }
                // Only lines that the window can keep are projected.
                std::uint64_t first = 0;
                std::uint64_t count = b->events.size();
                const bool has_turn = turn.is_set();
                if (has_turn) {
                    auto sending = send_all(batches);
                    co_await std::move(sending);
                    if (stopping()) co_return;
                    if (windowed) {
                        const auto window = take_window(count);
                        first = window.first;
                        count = window.second;
                    }
                } else {
                    count = std::min(count, most_lines - unit_lines);
                    unit_lines += count;
                }
                if (count == 0) continue;
                LineBatch batch{dstd::String(), count, hold};
                for (const dstd::StringView line :
                     dstd::Span<const dstd::StringView>(b->events).subspan(
                         static_cast<std::size_t>(first),
                         static_cast<std::size_t>(count))) {
                    // The newline, and the line when it is not projected.
                    std::size_t more = 1;
                    dstd::Result<void> put;
                    if (plan.select.empty())
                        more += line.size();
                    else
                        put = project_event(proj_parser, line, plan.select,
                                            vdef.args_fallback, batch.text);
                    if (put)
                        put = dstd::grow(batch.text, more,
                                         "write of a view, lines");
                    if (!put) {
                        fail_scan(put.error());
                        co_return;
                    }
                    if (plan.select.empty()) batch.text.append(line);
                    batch.text.push_back('\n');
                }
                if (!has_turn) {
                    batches.push_back(std::move(batch));
                    continue;
                }
                auto sending = prod->send(std::move(batch));
                co_await std::move(sending);
            }
#if DFTRACER_UTILS_TEST_PROBES
            if (auto* probe = g_scan_unit_probe.load()) probe(units[i], true);
#endif
            if (batches.empty()) hold.reset();
            auto waiting = turn.wait();
            co_await waiting;
            auto sending = send_all(batches);
            co_await std::move(sending);
            if (progress)
                (*progress)(
                    units_done.fetch_add(1, std::memory_order_relaxed) + 1,
                    units.size());
        }
    };

    auto produce_all = [&]() -> coro::CoroTask<void> {
        auto scanning =
            coro::with_scope([&](coro::Scope& workers) -> coro::CoroTask<void> {
                for (std::size_t w = 0; w < producer_count; ++w)
                    workers.spawn(produce());
                co_return;
            });
        co_await std::move(scanning);
        prod.reset();
    };

    auto consume = [&](coro::Scope& scope) -> coro::CoroTask<void> {
        out.bind_scope(scope);
        auto cons = ch->consumer();
        prod.emplace(ch->producer());
        scope.spawn(produce_all());
        for (;;) {
            auto receiving = cons.receive();
            auto item = co_await std::move(receiving);
            if (!item) break;
            if (write_error) continue;
            auto writing = out.write_lines(item->text);
            auto written = co_await std::move(writing);
            if (written) continue;
            write_error = written.error();
            failed.store(true, std::memory_order_relaxed);
        }
        if (!failed.load(std::memory_order_relaxed) && !is_cancelled(plan)) {
            auto closing = out.close();
            auto closed = co_await std::move(closing);
            if (closed) {
                summary = std::move(*closed);
                co_return;
            }
            write_error = closed.error();
        }
        auto aborting = out.abort();
        co_await std::move(aborting);
    };
    auto running = coro::with_scope(consume);
    co_await std::move(running);

    if (scan_error) co_return *scan_error;
    if (write_error) co_return *write_error;
    if (!summary)
        co_return dstd::Error{dstd::Condition::Cancelled,
                              "the trace export was cancelled"};

    warn_unfit(plan, unfit, units);
    ExportStats st;
    st.chunks_skipped = skipped;
    st.chunks_scanned = next_unit;
    st.truncated = filled.load(std::memory_order_relaxed);
    st.events_matched = matched.load(std::memory_order_relaxed);
    st.events_scanned = scanned.load(std::memory_order_relaxed);
    st.lines_invalid = invalid.load(std::memory_order_relaxed);
    st.values_unconverted = unconverted.load(std::memory_order_relaxed);
    co_return LineExport{st, std::move(*summary)};
}

coro::CoroTask<dstd::Result<ExportStats>> run_export_trace(
    const ViewPlan& plan, const TraceWriteOptions& opts,
    const ProgressFn* progress) {
    writer::OutputOptions options;
    options.path = opts.output_path;
    options.one_file = opts.part_size == 0;
    options.mode = writer::OutputMode::Overwrite;
    options.compress = opts.compress;
    options.level = opts.level;
    // A member is an index checkpoint.
    options.member_size =
        opts.member_size ? opts.member_size
                         : common::constants::indexer::DEFAULT_CHECKPOINT_SIZE;
    options.part_bytes = opts.part_size;
    options.workers = opts.worker_count;
    options.memory_budget = plan.memory_budget;
    options.build_index = opts.build_index;
    options.aggregation_tier = false;
    options.index_dir = opts.index_dir;
    options.schema = plan_record_schema(plan).id;
    const writer::OutputOptions kept = options;
    auto exporting = run_export_lines(plan, std::move(options), progress);
    auto exported = co_await std::move(exporting);
    if (!exported) co_return exported.error();
    if (kept.build_index) {
        if (auto indexed = writer::index_output(exported->summary, kept);
            !indexed)
            co_return indexed.error();
    }
    co_return exported->stats;
}

coro::CoroTask<dstd::Result<ExportStats>> run_folds(
    const ViewPlan& plan, dstd::Span<Fold* const> folds,
    dftracer::utils::dstd::StringIntern& intern, DynamicPrune* dyn_prune,
    coro::AsyncSemaphore* gate, bool catalog) {
    auto made = make_vdef(plan, /*for_aggregation=*/false);
    if (!made) co_return made.error();
    ViewDefinition vdef = std::move(*made);
    dstd::UniquePtr<Fold> catalog_fold;
    if (catalog) {
        auto selected = select_catalog_fold(plan, vdef, intern);
        if (!selected) co_return selected.error();
        catalog_fold = std::move(*selected);
    }
    dstd::Vector<Fold*> all(folds.begin(), folds.end());
    if (catalog_fold) all.push_back(catalog_fold.get());
    co_return co_await fuse(plan, vdef, all, intern,
                            /*covered=*/nullptr,
                            /*limit=*/0, dyn_prune, gate);
}

#if DFTRACER_UTILS_TEST_PROBES
BootstrapCounters& bootstrap_counters() {
    static BootstrapCounters counters;
    return counters;
}
#endif

namespace {

// First-touch fast path: for a plan whose files have no index yet, one raw-gzip
// pass per file both aggregates it and builds its full index (members + bloom +
// hash) as a byproduct, so the query never triggers a separate eager index
// build. Returns false (caller falls through to the indexed path) unless every
// file is a clean first touch and nothing materialized can answer instead.

// Counts the values that do not fit their field, as a scan of the plan does,
// for the warning of a query that its index build answers.
class UnfitFold : public UnitlessFold {
   public:
    UnfitFold(const ViewPlan& plan, const dstd::StringIntern& intern)
        : plan_(&plan),
          intern_(&intern),
          phase_(agg_phase_target(plan)),
          reads_(plan_by_path(plan) ? std::uint16_t{0} : read_builtins(plan)) {
        if (!plan.query) return;
        for (const dstd::StringView field : plan.query->fields()) {
            const auto b = duql::builtin_field(field);
            if (b != duql::BuiltinField::None) filters_ |= duql::field_bit(b);
        }
    }

    bool accepts(const ScanShape&) const override { return true; }
    dstd::Vector<dstd::String> extra_captures() const override {
        dstd::Vector<dstd::String> reads;
        add_query_reads(plan_->query, reads);
        return row_fold_extra_captures(reads);
    }
    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<UnfitFold>(*plan_, *intern_);
    }
    dstd::Result<void> step(const FoldBatch& batch) override {
        for (const OddLine& odd : batch.odd_lines) {
            const FoldEvent& ev = batch.events[odd.event];
            if (leaves_out(ev, phase_ == RecordPhase::Metadata)) continue;
            const std::uint16_t fields = unfit_fields(ev);
            std::uint16_t reads = filters_;
            const bool is_kept =
                phase_ == RecordPhase::Unknown || ev.phase == phase_;
            if (is_kept &&
                (!plan_->query ||
                 pod_matches(*plan_->query, ev, *intern_, qmap_, qkeys_)))
                reads |= reads_;
            if (fields & reads) unfit.add(fields & reads, 0, odd.line);
        }
        return {};
    }
    dstd::Result<void> merge(Fold& other) override {
        unfit.merge(static_cast<UnfitFold&>(other).unfit);
        return {};
    }
    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        co_return true;
    }

    UnfitValues unfit;

   private:
    const ViewPlan* plan_;
    const dstd::StringIntern* intern_;
    RecordPhase phase_;
    // Bits of duql::field_bit: what the rows read, and what the query does.
    std::uint16_t reads_;
    std::uint16_t filters_ = 0;
    duql::ValueMap qmap_;
    dstd::String qkeys_;
};

// `state` is set with `keep_state`. `ok` is false when the build failed.
struct BootstrapFile {
    bool ok = false;
    dataframe::AggStatePtr state;
    UnfitValues unfit;
};

struct BootstrapBlock {
    BootstrapRoot* root;
    std::size_t begin;
    std::size_t end;
};

struct BootstrapRun {
    const ViewPlan* plan;
    BootstrapStores* stores;
    dstd::Vector<BootstrapBlock> blocks;
    // The merged state of each block's files, in file order.
    dstd::Vector<dataframe::AggStatePtr> states;
    dftracer::utils::trace::index::build::FileAdmission* admission = nullptr;
    bool keep_state;
    dstd::Optional<AggQuery> rule_query;
    std::atomic<std::size_t> next_block{0};
    std::atomic<bool> failed{false};
    // Of each file, in the order of the plan.
    dstd::Vector<UnfitValues> unfit;
    // Shared by every file's fold driver, so a file starts with the capacity
    // the files before it grew.
    dftracer::utils::trace::index::build::FoldBufferPool buffers;
};

coro::CoroTask<dstd::Result<BootstrapFile>> bootstrap_file(
    BootstrapRun* run, ViewFile f, BootstrapRoot* root,
    dftracer::utils::trace::index::build::FileGroup* group) {
    const ViewPlan* plan = run->plan;
    BootstrapFile out;
    std::uint64_t compressed = 0;
    if (f.uncompressed_size == 0) {
        // A file never indexed has no size in the index.
        coro::BlockingRegion blocking;
        if (!f.fd) {
            auto opened = dstd::File::open(dstd::PathView(f.file_path), {});
            if (opened)
                f.fd = dstd::make_shared<dstd::File>(std::move(*opened));
        }
        if (f.fd) {
            const auto size = f.fd->size();
            if (size) compressed = *size;
        }
    }
    const std::uint64_t plaintext =
        dftracer::utils::trace::index::build::FileAdmission::plaintext_estimate(
            f.uncompressed_size, compressed);
    auto admitted = co_await run->admission->admit(plaintext);
    if (!admitted) co_return admitted.error();
    auto ticket = std::move(*admitted);
#if DFTRACER_UTILS_TEST_PROBES
    auto& counters = bootstrap_counters();
    const auto now =
        counters.in_flight.fetch_add(1, std::memory_order_relaxed) + 1;
    auto seen = counters.max_in_flight.load(std::memory_order_relaxed);
    while (now > seen && !counters.max_in_flight.compare_exchange_weak(
                             seen, now, std::memory_order_relaxed)) {
    }
    const auto want = counters.hold_until.load(std::memory_order_relaxed);
    if (want != 0 &&
        counters.held.fetch_add(1, std::memory_order_relaxed) < want) {
        constexpr std::uint64_t HOLD_NS = 10'000'000'000;
        const std::uint64_t deadline = dstd::steady_now_ns() + HOLD_NS;
        while (counters.in_flight.load(std::memory_order_relaxed) < want &&
               dstd::steady_now_ns() < deadline)
            std::this_thread::yield();
    }
    struct Leave {
        BootstrapCounters& c;
        ~Leave() { c.in_flight.fetch_sub(1, std::memory_order_relaxed); }
    } leave{counters};
#endif
    dftracer::utils::dstd::StringIntern intern;
    const auto& schema = plan_record_schema(*plan);
    const auto opened = open_bootstrap_source(f.file_path, f.fd);
    // The scan opens the file again, and its failure is an error.
    if (!opened) co_return out;
    const BootstrapSource& source = *opened;
    auto started = open_bootstrap_build(*root, f.file_path, source);
    if (!started.build) {
        DFTRACER_UTILS_LOG_ERROR("bootstrap index write failed for {}: {}",
                                 f.file_path, started.failure);
        co_return out;
    }
    dstd::UniquePtr<IndexRuleFold> rule_agg;
    dstd::UniquePtr<EngineAggFold> frame_agg;
    if (run->rule_query) {
        auto made = IndexRuleFold::make(*plan, *run->rule_query, intern,
                                        /*apply_query=*/true);
        if (!made) co_return made.error();
        rule_agg = std::move(*made);
    } else {
        auto spec = make_agg_input_spec(*plan);
        if (!spec) co_return spec.error();
        frame_agg = dstd::make_unique<EngineAggFold>(
            *plan, intern, std::move(*spec), /*apply_query=*/true);
    }
    Fold* agg = rule_agg ? static_cast<Fold*>(rule_agg.get())
                         : static_cast<Fold*>(frame_agg.get());
    dftracer::utils::trace::index::extensions::BloomFold bloom(
        intern, dftracer::utils::trace::index::build::for_schema({}, schema));
    dftracer::utils::trace::index::extensions::RowSetFold rowsets(
        intern, dftracer::utils::trace::index::indexed_rowsets(schema));
    if (ticket.elastic_bytes() != memory::NO_SPILL_BUDGET)
        bloom.enable_spill(ticket.elastic_bytes(), *started.build);
    UnfitFold unfit(*plan, intern);
    std::array<Fold*, 4> folds{agg, &bloom, &rowsets, &unfit};
    dftracer::utils::trace::index::build::IndexFoldDriver driver(
        intern, folds, f.file_path, f.index_path, extra_capture_fields(*plan));
    driver.set_record_schema(schema);
    driver.share_buffers(run->buffers);
    driver.set_parse_gate(run->admission->gate());

    dstd::Result<trace::index::gzip::GzipBuildArtifacts> arts =
        trace::index::gzip::GzipBuildArtifacts{};
    trace::index::gzip::CheckpointIndexer::VisitorList visitors;
    visitors.emplace_back(driver);
    co_await coro::with_scope([&](coro::Scope& scope) {
        return build_bootstrap_artifacts(
            scope, f.file_path, std::move(visitors), &arts,
            run->admission->inflate_ways(), source.fd);
    });
    if (!arts) {
        // After any other failure the scan still reads the file.
        if (trace::index::gzip::is_refused(arts.error()))
            co_return trace::index::gzip::read_error_of(f.file_path,
                                                        arts.error());
        co_return out;
    }
    ExportStats read;
    read.chunks_scanned = arts->members.size();
    read.events_scanned = arts->total_lines;
    counted(*plan, read);
    driver.seal();
    const auto filled =
        fill_bootstrap_file(*started.build, *arts, schema, bloom, rowsets);
    if (!filled) {
        DFTRACER_UTILS_LOG_ERROR("bootstrap index write failed for {}: {}",
                                 f.file_path, filled.error().message());
        co_return out;
    }
    const auto staged = co_await group->add(
        std::move(*started.build), 0, fileio::get_logical_path(f.file_path));
    if (!staged.has_value()) {
        DFTRACER_UTILS_LOG_ERROR("bootstrap index write failed for {}: {}",
                                 f.file_path, staged.error().message());
        co_return out;
    }
    out.unfit = unfit.unfit;
    if (run->keep_state) {
        const CoverageSet none;
        auto finished = co_await agg->finalize(none);
        if (!finished.has_value()) co_return finished.error();
        out.state = rule_agg ? rule_agg->take_state() : frame_agg->take_state();
    }
    out.ok = true;
    co_return out;
}

// False when a file failed. A worker that fails stops the others from taking
// more files.
coro::CoroTask<dstd::Result<bool>> bootstrap_worker(BootstrapRun* run) {
    while (!run->failed.load(std::memory_order_relaxed)) {
        const std::size_t b =
            run->next_block.fetch_add(1, std::memory_order_relaxed);
        if (b >= run->blocks.size()) break;
        const BootstrapBlock block = run->blocks[b];
        auto& merged = run->states[b];
        dftracer::utils::trace::index::build::FileGroup group;
        // The files finished before a failure still publish.
        dstd::Optional<dstd::Error> error;
        bool stop = false;
        for (std::size_t k = block.begin; k < block.end && !stop; ++k) {
            if (run->failed.load(std::memory_order_relaxed)) break;
            const std::size_t i = block.root->members[k];
            auto filed = co_await bootstrap_file(run, run->plan->files[i],
                                                 block.root, &group);
            if (!filed) {
                error = filed.error();
                break;
            }
            BootstrapFile file = std::move(*filed);
            if (!file.ok) {
                run->failed.store(true, std::memory_order_relaxed);
                break;
            }
            run->unfit[i] = file.unfit;
            if (group.full()) {
                const bool published = co_await commit_bootstrap(group);
                stop = !published;
            }
            if (!file.state) continue;
            if (!merged) {
                merged = std::move(file.state);
            } else {
                // Each file numbers its rows from 0.
                dataframe::agg_rows_after(*file.state, *merged);
                auto joined = dataframe::agg_merge(*merged, *file.state);
                if (!joined) {
                    error = joined.error();
                    break;
                }
            }
        }
        const bool published = co_await commit_bootstrap(group);
        if (error) {
            run->failed.store(true, std::memory_order_relaxed);
            co_return *error;
        }
        if (stop || !published || run->failed.load(std::memory_order_relaxed)) {
            run->failed.store(true, std::memory_order_relaxed);
            co_return false;
        }
    }
    co_return !run->failed.load(std::memory_order_relaxed);
}

coro::CoroTask<dstd::Result<void>> bootstrap_workers(coro::Scope& scope,
                                                     BootstrapRun* run,
                                                     std::size_t workers) {
    dstd::Vector<coro::SpawnFuture<dstd::Result<bool>>> done;
    done.reserve(workers);
    for (std::size_t w = 0; w < workers; ++w)
        done.push_back(
            scope.spawn_future([run]() { return bootstrap_worker(run); }));
    auto results = co_await coro::when_all(std::move(done));
    dstd::Optional<dstd::Error> error;
    for (const auto& r : results)
        if (!r.has_value() && !error) error = r.error();
    if (error) co_return *error;
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Result<bool>> try_collect_bootstrap(
    const ViewPlan& plan, dataframe::AggStatePtr& merged) {
    // A time window still needs the indexed path (the bootstrap has no ts
    // pruning), and a predicate is only applied here when every field it names
    // is POD-evaluable; otherwise defer to the scan, which filters properly.
    if (!collect_bootstrap_eligible(plan)) co_return false;

    // A transform on a file, host or rank key must resolve the key to its
    // value before transforming, but the row sets are still being built during
    // this pass. Build the index in this pass, then re-aggregate through the
    // normal engine scan (which reads the now-complete row sets).
    const bool resolved_transform = std::any_of(
        plan.group_by.begin(), plan.group_by.end(), [](const GroupKey& g) {
            return g.transform != GroupKey::Transform::None &&
                   (g.kind == GroupKey::Kind::FilePath ||
                    g.kind == GroupKey::Kind::FileName ||
                    g.kind == GroupKey::Kind::HostName ||
                    g.kind == GroupKey::Kind::Rank);
        });

    BootstrapStores stores;
    co_await open_bootstrap_stores(plan, stores);

    const std::size_t workers =
        std::max<std::size_t>(1, common::available_parallelism());
    BootstrapRun run;
    run.plan = &plan;
    run.stores = &stores;
    run.keep_state = !resolved_transform;
    run.unfit.resize(plan.files.size());
    if (run.keep_state) {
        auto rule = trace_fold_query(plan);
        if (!rule) co_return rule.error();
        run.rule_query = std::move(*rule);
    }
    for (const auto& store : stores.roots) {
        // A block holds files that follow each other in the plan, so the
        // states of the blocks, merged by their first file, put every file in
        // plan order even when files of other index roots come between.
        const dstd::Vector<std::size_t>& members = store->members;
        for (std::size_t from = 0; from < members.size();) {
            std::size_t to = from + 1;
            while (to < members.size() && members[to] == members[to - 1] + 1)
                ++to;
            dstd::Vector<std::uint64_t> costs;
            costs.reserve(to - from);
            for (std::size_t k = from; k < to; ++k)
                costs.push_back(plan.files[members[k]].uncompressed_size);
            const auto starts =
                dftracer::utils::trace::index::build::cut_blocks(
                    to - from, costs, workers);
            for (std::size_t b = 0; b + 1 < starts.size(); ++b)
                run.blocks.push_back(
                    {store.get(), from + starts[b], from + starts[b + 1]});
            from = to;
        }
    }
    run.states.resize(run.blocks.size());
    const std::size_t at_once =
        std::max<std::size_t>(1, std::min(run.blocks.size(), workers));
    const std::uint64_t budget =
        plan.memory_budget == memory::NO_SPILL_BUDGET
            ? memory::NO_SPILL_BUDGET
            : memory::resolve_spill_budget(plan.memory_budget);
    const auto sinks =
        dftracer::utils::trace::index::build::FileAdmission::plan_sinks(
            budget, workers,
            dftracer::utils::trace::index::build::g_max_sink_bytes.load(
                std::memory_order_relaxed));
    const std::size_t active = std::min(at_once, sinks.workers);
    dftracer::utils::trace::index::build::FileAdmission admission(
        budget, sinks.workers,
        budget == memory::NO_SPILL_BUDGET ? 0 : sinks.sink_bytes * active,
        plan.files.size());
    run.admission = &admission;
    auto worked = co_await coro::with_scope([&](coro::Scope& scope) {
        return bootstrap_workers(scope, &run, active);
    });
    if (!worked) co_return worked.error();
    if (run.failed.load(std::memory_order_relaxed)) co_return false;
    if (!resolved_transform) {
        // Blocks are runs of consecutive files, so their first files give
        // the file order.
        dstd::Vector<std::size_t> order(run.blocks.size());
        std::iota(order.begin(), order.end(), std::size_t{0});
        const auto first_file = [&run](std::size_t b) {
            return run.blocks[b].root->members[run.blocks[b].begin];
        };
        std::sort(order.begin(), order.end(),
                  [&](std::size_t a, std::size_t b) {
                      return first_file(a) < first_file(b);
                  });
        for (const std::size_t b : order) {
            if (!run.states[b]) continue;
            if (!merged) {
                merged = std::move(run.states[b]);
            } else {
                dataframe::agg_rows_after(*run.states[b], *merged);
                auto joined = dataframe::agg_merge(*merged, *run.states[b]);
                if (!joined) co_return joined.error();
            }
        }
    }
    // The rescan reads the metadata of the files, which waits for the lock.
    stores.building.clear();
    // The index now carries the row sets; a normal engine scan resolves
    // the transformed key correctly. Reset the resolver the per-file folds
    // cached before they existed so the re-scan rebuilds it from the fresh
    // index.
    ViewPlan rescan = plan;
    rescan.resolver.reset();
    bool needs_rescan = resolved_transform;
    if (!needs_rescan && !run.rule_query) {
        // The pass folded frames and the index now lists the args, so it
        // tells whether the files hold records of several calls.
        const auto rules = scan_rules(rescan);
        if (!rules) co_return rules.error();
        needs_rescan = rules->query.has_value();
    }
    if (needs_rescan) {
        auto rebuilt = co_await build_engine_agg_state(rescan);
        if (!rebuilt) co_return rebuilt.error();
        merged = std::move(*rebuilt);
    } else if (!plan.is_inner_scan) {
        UnfitValues all;
        for (std::size_t i = 0; i < run.unfit.size(); ++i) {
            run.unfit[i].unit = i;
            all.merge(run.unfit[i]);
        }
        if (all.count > 0) all.warn(plan.files[all.unit].file_path, all.line);
    }
    co_return true;
}

// Releases an MV directory lock (see lock_view_dir) on scope exit, so the
// single-flight lock is dropped on every path, including an error from the
// build.
class ViewDirLock {
   public:
    explicit ViewDirLock(dstd::File file) noexcept : file_(std::move(file)) {}
    ~ViewDirLock() {
        dftracer::utils::trace::index::cache::unlock_view_dir(file_);
    }
    ViewDirLock(const ViewDirLock&) = delete;
    ViewDirLock& operator=(const ViewDirLock&) = delete;

   private:
    dstd::File file_;
};

}  // namespace

coro::CoroTask<dstd::Result<ExportStats>> run_materialize(
    const ViewPlan& plan, const ProgressFn* progress) {
    if (plan.bucket_origin_min && plan.time_bucket_us) {
        ViewPlan resolved = plan;
        auto origin = co_await set_bucket_origin(resolved);
        if (!origin) co_return origin.error();
        co_return co_await run_materialize(resolved, progress);
    }
    ensure_schema(plan);
    if (auto resolved = resolve_record_schema(plan); !resolved)
        co_return resolved.error();

    // Row query (no aggregation): materialize a filtered trace + index into a
    // view root under the index root's views, then record its manifest so a
    // later subsuming query reads it instead of rescanning the base.
    if (plan.group_by.empty() && plan.agg.empty() &&
        !plan.auto_numeric_metrics) {
        ViewPlan stored = plan;
        widen_to_saved(stored);
        if (auto uncut = require_uncut(stored, "materialize"); !uncut)
            co_return uncut.error();
        if (dftracer::utils::trace::index::cache::view_is_fresh(stored))
            co_return ExportStats{};  // already built
        auto made =
            dftracer::utils::trace::index::cache::materialize_view_dir(stored);
        if (!made) co_return made.error();
        const dstd::Path dir = std::move(*made);
        if (dir.empty()) co_return ExportStats{};
        // Single-flight: one builder per view root. A loser skips - the winner
        // produces the MV. Re-check freshness under the lock in case the winner
        // just finished.
        auto lock = dftracer::utils::trace::index::cache::lock_view_dir(dir);
        if (!lock) co_return lock.error();
        if (!lock->is_open()) co_return ExportStats{};
        ViewDirLock lock_guard(std::move(*lock));
        if (dftracer::utils::trace::index::cache::view_is_fresh(stored))
            co_return ExportStats{};
        constexpr std::uint64_t DEFAULT_PART_SIZE = 128ull * 1024 * 1024;
        TraceWriteOptions opts;
        opts.output_path = dftracer::utils::trace::index::view_parts_dir(dir);
        opts.index_dir = dir;
        opts.build_index = true;
        opts.compress = true;
        // One gzip member per index checkpoint, so the user's checkpoint_size
        // is the member size to write at.
        opts.member_size = stored.mv_checkpoint_size;
        opts.part_size =
            stored.mv_part_size ? stored.mv_part_size : DEFAULT_PART_SIZE;
        auto exported = co_await run_export_trace(stored, opts, progress);
        if (!exported) co_return exported.error();
        if (auto registered =
                dftracer::utils::trace::index::cache::register_view(
                    dir, stored,
                    dstd::Span<const dstd::Path>(&opts.output_path, 1));
            !registered)
            co_return registered.error();
        co_return *exported;
    }

    const dstd::Path rdir =
        dftracer::utils::trace::index::cache::rollup_cache_path(plan);
    // Idempotent prewarm: skip if this view is already materialized.
    if (!rdir.empty() &&
        dftracer::utils::trace::index::cache::CacheStore::exists(rdir)) {
        auto db = dftracer::utils::trace::index::cache::open_rollup_db(
            rdir,
            dftracer::utils::trace::index::cache::CacheStore::Mode::ReadOnly);
        if (db) {
            const auto exists =
                dftracer::utils::trace::index::cache::rollup_exists(
                    *db,
                    dftracer::utils::trace::index::cache::plan_signature(plan));
            if (!exists.has_value())
                DFTRACER_UTILS_LOG_WARN("rollup check skipped: {}",
                                        exists.error().message());
            else if (*exists)
                co_return ExportStats{};
        }
    }
    // A first scan also builds the index. A later one only fills the rollup, so
    // it is left out when the rollup cannot be kept.
    if (!rdir.empty() && !all_files_fresh(plan) && !can_keep_rollup(plan, rdir))
        co_return ExportStats{};

    dataframe::AggStatePtr state;
    const auto from_partials = co_await partials_collect(plan, state);
    if (!from_partials.has_value()) co_return from_partials.error();
    if (!*from_partials) {
        auto built = co_await build_engine_agg_state(plan);
        if (!built) co_return built.error();
        state = std::move(*built);
    }
    if (!rdir.empty()) persist_rollup_state(plan, rdir, *state, "");
    co_return ExportStats{};
}

// Serve `plan` from a subsuming persisted rollup with no scan: re-aggregate the
// stored AggState partials to `plan`'s grouping and finalize. Shared by the
// engine collect path and the session so the two agree on what a rollup
// answers.
dstd::Optional<dataframe::DataFrame> try_serve_rollup(const ViewPlan& plan) {
    const dstd::Path rdir =
        dftracer::utils::trace::index::cache::rollup_cache_path(plan);
    if (rdir.empty() ||
        !dftracer::utils::trace::index::cache::CacheStore::exists(rdir))
        return dstd::nullopt;
    // The rollup signature hashes the record schema. A plan with no ops never
    // had it resolved by planning.
    if (!resolve_record_schema(plan)) return dstd::nullopt;
    // A materialize() query opens ReadWrite so a miss reuses the handle to
    // persist below (avoids a RO-then-RW conflict).
    const auto mode =
        plan.materialize
            ? dftracer::utils::trace::index::cache::CacheStore::Mode::ReadWrite
            : dftracer::utils::trace::index::cache::CacheStore::Mode::ReadOnly;
    auto db = dftracer::utils::trace::index::cache::open_rollup_db(rdir, mode);
    if (db) {
        auto found =
            dftracer::utils::trace::index::cache::find_subsuming_rollup(*db,
                                                                        plan);
        if (found) return std::move(*found);
        // A locked/unreadable rollup just falls through to a normal compute;
        // never fail the query over the cache.
        DFTRACER_UTILS_LOG_WARN("rollup read skipped: {}",
                                found.error().message());
    }
    return dstd::nullopt;
}

// On a hit fills `out` (a mergeable engine AggState, finalize with
// finalize_engine_result) and returns true. False means the query must scan.
coro::CoroTask<dstd::Result<bool>> try_serve_aggregate_no_scan(
    const ViewPlan& plan, dataframe::AggStatePtr& out) {
    // Named, not awaited in the condition: GCC 12.1 on x86_64 compiled the
    // awaited temporary there into a trap, and every first aggregate of a
    // file died with SIGILL.
    auto bootstrapped = co_await try_collect_bootstrap(plan, out);
    if (!bootstrapped.has_value()) co_return bootstrapped.error();
    if (*bootstrapped) co_return true;
    // Named for the same reason.
    auto from_partials = co_await partials_collect(plan, out);
    co_return from_partials;
}

dstd::Result<ViewPlan> resolve_bucket_origin(const ViewPlan& plan) {
    if (!plan.bucket_origin_min || plan.time_bucket_us == 0) return plan;
    ViewPlan resolved = plan;
    coro::BlockingRegion blocking;
    auto result = default_runtime().block_on(
        coro::named("bucket_origin", set_bucket_origin(resolved)));
    if (!result) return result.error();
    return resolved;
}

namespace {

// What the time zones of a file show of its first time.
enum class TimeProof : std::uint8_t { Unknown, NoTime, Read };

}  // namespace

coro::CoroTask<dstd::Result<void>> set_bucket_origin(ViewPlan& plan) {
    if (!plan.bucket_origin_min || plan.time_bucket_us == 0)
        co_return dstd::Result<void>{};
    const auto cancelled = [] {
        return dstd::Error{dstd::Condition::Cancelled,
                           "the bucket origin scan was cancelled"};
    };
    std::uint64_t global_min = std::numeric_limits<std::uint64_t>::max();
    const bool by_path = plan_by_path(plan);
    const trace::index::Roles& roles = plan_record_schema(plan).roles;
    dstd::Map<dstd::String, trace::index::Snapshot> snapshots;
    ViewPlan missing;
    auto read_minimum =
        [&](const ViewFile& f,
            const common::InputFileStat* now) -> dstd::Result<bool> {
        auto held = held_snapshot(plan, snapshots, f.index_path);
        if (!held) return held.error();
        const trace::index::Snapshot& snapshot = **held;
        const auto found = snapshot.file(fileio::get_logical_path(f.file_path));
        if (!found) return found.error();
        const auto& file = *found;
        if (!file) return false;
        if (!f.pinned_c_end) {
            if (!now) {
                // A metadata-only file contributes no events to the minimum.
                if (by_path) return false;
                const auto stats = trace::index::scalar_stats(snapshot, *file);
                if (!stats) return stats.error();
                return *stats && (*stats)->stats.total_events == 0;
            }
            if (file->stat().size != now->size ||
                !trace::index::same_mtime(
                    file->stat().mtime,
                    static_cast<std::uint64_t>(now->mtime_ns)))
                return false;
        }
        const bool is_past =
            f.pinned_c_end > 0 &&
            (f.pinned_uc_begin > 0 || file->stat().size != f.pinned_c_end);
        dstd::Vector<trace::index::gzip::ChunkSpan> spans;
        if (is_past) {
            auto listed = trace::index::spans(snapshot, *file);
            if (!listed) return listed.error();
            spans = std::move(*listed);
        }
        const auto is_in_view = [&](std::uint64_t chunk) {
            return !is_past || (chunk < spans.size() &&
                                spans[chunk].uc_offset < f.pinned_uc_end &&
                                spans[chunk].uc_offset + spans[chunk].uc_size >
                                    f.pinned_uc_begin);
        };
        const auto take_minima = [&](dstd::StringView path,
                                     double factor) -> dstd::Result<TimeProof> {
            auto minima = trace::index::extensions::kinds::chunk_time_minima(
                snapshot, *file, path, factor);
            if (!minima) return minima.error();
            auto proof = TimeProof::NoTime;
            for (const auto& [chunk, first] : *minima) {
                if (!is_in_view(chunk)) continue;
                if (!first) return TimeProof::Unknown;
                global_min = std::min(global_min, *first);
                proof = TimeProof::Read;
            }
            return proof;
        };
        if (by_path) {
            // A zone over converted numbers may include numeric text or
            // omit a fractional timestamp. ISO zones already hold micros.
            const auto& schema = plan_record_schema(plan);
            const auto* field = schema.field_at(roles.time);
            if (field && field->type != trace::index::FieldType::String) {
                trace::index::plan::FileIndexData data;
                data.snapshot = &snapshot;
                data.file = &*file;
                data.by_path = true;
                data.converted_by = &schema;
                if (data.evidence_name(roles.time) != roles.time) return false;
            }
            const auto read = take_minima(
                roles.time, trace::index::micros_per(roles.time_unit));
            if (!read) return read.error();
            if (*read != TimeProof::NoTime) return *read == TimeProof::Read;
            const auto catalog = trace::index::read_extension_current(
                snapshot, *file, trace::index::store::IndexExtension::Catalog);
            if (!catalog.has_value()) return catalog.error();
            if (!*catalog || plan_record_schema(plan).args_fallback)
                return false;
            const auto path =
                trace::index::catalog_path(snapshot, *file, roles.time);
            if (!path) return path.error();
            return !path->has_value();
        }
        // A bound of 0 may be of an event without a start.
        trace::index::plan::FileIndexData data;
        const auto bound = trace::index::plan::bind_file(data, snapshot, *file);
        if (!bound.has_value()) return bound.error();
        if (!*bound || !data.holds_builtin(duql::BuiltinField::Ph) ||
            data.stored_zero(duql::BuiltinField::Ts) !=
                trace::index::plan::StoredZero::Value) {
            if (data.error) return *data.error;
            return false;
        }
        const auto read = take_minima("ts", 1.0);
        if (!read) return read.error();
        if (*read != TimeProof::NoTime) return *read == TimeProof::Read;
        // Metadata records do not enter the event count or the time bounds.
        const auto stats = trace::index::scalar_stats(snapshot, *file);
        if (!stats) return stats.error();
        return *stats && (*stats)->stats.total_events == 0;
    };
    for (const auto& f : plan.files) {
        if (is_cancelled(plan)) co_return cancelled();
        common::InputFileStat now;
        const bool available =
            f.pinned_c_end || common::stat_input(f.file_path, now);
        if (global_min == 0 && available) continue;
        if (!f.index_path.empty() &&
            common::input_exists(trace::index::store_of(f.index_path))) {
            auto read = read_minimum(f, available ? &now : nullptr);
            if (!read.has_value() && dstd::is_out_of_resources(read.error()))
                co_return read.error();
            if (read.value_or(false)) continue;
        }
        if (!available)
            co_return dstd::Error::from_format<"File does not exist: {}">(
                common::ErrorCode::NotFound, f.file_path);
        missing.files.push_back(f);
    }
    if (!missing.files.empty() && global_min != 0) {
        // The anchor belongs to the trace, before any filter or window.
        missing.record_schema = plan.record_schema;
        missing.names_schema = plan.names_schema;
        missing.index_snapshots = plan.index_snapshots;
        missing.cancelled = plan.cancelled;
        missing.memory_budget = plan.memory_budget;
        missing.scan_counter = plan.scan_counter;
        missing.timed = true;
        missing.is_inner_scan = true;
        missing.agg.emplace_back(
            AggOp::Min,
            by_path
                ? clip_token(0, std::numeric_limits<std::uint64_t>::max(), "ts")
                : dstd::String("ts"),
            "first");
        // An old aggregate may still describe the file before a rewrite.
        ensure_schema(missing);
        auto first = co_await collect_frames(missing);
        if (!first) co_return first.error();
        if (is_cancelled(plan)) co_return cancelled();
        if (first->num_rows() && !first->columns.front().is_null(0)) {
            global_min = std::min(
                global_min, dataframe::read_u64(first->columns.front(), 0));
        }
    }
    plan.bucket_origin_min = false;
    if (global_min == std::numeric_limits<std::uint64_t>::max()) global_min = 0;
    plan.bucket_origin_us =
        plan.time_scale == 1.0
            ? global_min
            : static_cast<std::uint64_t>(static_cast<double>(global_min) *
                                         plan.time_scale);
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Result<IndexRecords>> run_collect_index_records(
    const ViewPlan& plan, int shard_begin, int shard_end,
    const ProgressFn* progress, ProducerAggregates producers) {
    ensure_schema(plan);
    IndexRecords out;
    if (producers == ProducerAggregates::Split)
        out.producer_aggregates.emplace();
    dstd::String why;
    const auto from_partials = co_await partials_collect_index_records(
        plan, out, shard_begin, shard_end, progress, &why);
    if (!from_partials.has_value()) co_return from_partials.error();
    if (*from_partials) {
        const auto from_columns = system_collect(
            plan, out.counters, shard_begin, shard_end, progress, &why);
        if (!from_columns.has_value()) co_return from_columns.error();
        if (*from_columns) co_return out;
    }
    // A query that groups or aggregates must not be answered with the events
    // of the scan below, which are rows and not groups.
    if (!is_row_query(plan)) {
        co_return dstd::Error::from_format<
            "collect_index_records: the aggregation tier cannot answer this "
            "grouped "
            "query ({}); build or rebuild the index of the traces">(
            dstd::Condition::Unsupported, why);
    }
    // Scan the raw trace, so collect_index_records returns rows rather than
    // silently none.
    dftracer::utils::dstd::StringIntern intern;
    IndexRecordsFold fold(intern);
    std::array<Fold*, 1> folds{&fold};
    // Raw records have no group key, so the first range has all of them.
    if (shard_begin <= 0) {
        auto vdef = make_vdef(plan, /*for_aggregation=*/false);
        if (!vdef) co_return vdef.error();
        auto fused = co_await fuse(plan, *vdef, folds, intern);
        if (!fused) co_return fused.error();
    }
    out.regular = fold.build_regular();
    auto& totals =
        out.producer_aggregates ? *out.producer_aggregates : out.aggregated;
    if (out.producer_aggregates) out.aggregated = {};
    totals = fold.build_aggregated();
    out.counters = fold.build_counters();
    out.has_producer_aggregates = totals.num_rows() != 0;
    co_return out;
}

bool is_row_query(const ViewPlan& plan) {
    return plan.group_by.empty() && plan.agg.empty() &&
           !plan.auto_numeric_metrics;
}

namespace {

// Order-preserving distinct pushed into the scan. Each worker keeps, per key,
// the first row it saw together with that row's (unit, index) position; the
// slices merge keeping the smallest position and the result is sorted by it.
// The key tags every value with its kind and keeps doubles by bit pattern, so
// it is never coarser than the key of the built column: the rows kept are a
// superset of the host result, which still holds the first occurrence of every
// host key. Where kinds mix in a column the key may be finer than the host's,
// and needs_host_pass() says to dedup the built frame once more.
class DistinctRowFold : public UnitlessFold {
   public:
    struct Key {
        RowKeySource::Kind field = RowKeySource::Kind::Arg;
        std::uint32_t arg_full = dftracer::utils::dstd::StringIntern::NO_ID;
        std::uint32_t arg_bare = dftracer::utils::dstd::StringIntern::NO_ID;
    };

    DistinctRowFold(const dftracer::utils::dstd::StringIntern& intern,
                    dstd::Vector<dstd::String> select, dstd::Vector<Key> keys,
                    double time_scale, bool keep_metadata, bool by_path)
        : intern_(&intern),
          select_(std::move(select)),
          keys_(std::move(keys)),
          kinds_(keys_.size(), 0),
          time_scale_(time_scale),
          keep_metadata_(keep_metadata),
          by_path_(by_path) {}

    bool accepts(const ScanShape&) const override { return true; }
    bool needs_args() const override { return true; }
    bool wants_metadata() const override { return keep_metadata_; }

    dstd::Vector<dstd::String> extra_captures() const override {
        return row_fold_extra_captures(select_);
    }

    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<DistinctRowFold>(
            *intern_, select_, keys_, time_scale_, keep_metadata_, by_path_);
    }

    dstd::Result<void> step(const FoldBatch& batch) override {
        const auto seq = static_cast<std::int64_t>(batch.unit.seq);
        if (seq != cur_seq_) {
            cur_seq_ = seq;
            row_in_unit_ = 0;
        }
        for (const FoldEvent& ev : batch.events) {
            const Position pos{seq, row_in_unit_++};
            if (leaves_out(ev, keep_metadata_)) continue;
            scratch_.clear();
            append_key(ev);
            auto [it, inserted] = index_.try_emplace(scratch_, entries_.size());
            if (inserted) {
                entries_.push_back(Entry{pos, ev});
            } else {
                Entry& e = entries_[it->second];
                if (pos < e.pos) {
                    e.pos = pos;
                    e.ev = ev;
                }
            }
        }
        return {};
    }

    dstd::Result<void> merge(Fold& other) override {
        auto& o = static_cast<DistinctRowFold&>(other);
        for (std::size_t i = 0; i < kinds_.size(); ++i)
            kinds_[i] |= o.kinds_[i];
        for (auto& [key, idx] : o.index_) {
            Entry& src = o.entries_[idx];
            auto [it, inserted] = index_.try_emplace(key, entries_.size());
            if (inserted) {
                entries_.push_back(std::move(src));
            } else {
                Entry& e = entries_[it->second];
                if (src.pos < e.pos) e = std::move(src);
            }
        }
        o.entries_.clear();
        o.index_.clear();
        return {};
    }

    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        co_return true;
    }

    // True when some key column saw a double or more than one value kind, so
    // two rows with distinct fold keys may still be equal in the built column.
    bool needs_host_pass() const {
        for (std::size_t i = 0; i < keys_.size(); ++i) {
            if (keys_[i].field != RowKeySource::Kind::Arg) continue;
            const std::uint8_t m = kinds_[i];
            if ((m & KIND_DBL) || (m & (m - 1))) return true;
        }
        return false;
    }

    // The distinct candidates in first-position order.
    dataframe::DataFrame build() {
        dstd::Vector<std::size_t> order(entries_.size());
        for (std::size_t i = 0; i < order.size(); ++i) order[i] = i;
        std::sort(order.begin(), order.end(),
                  [&](std::size_t a, std::size_t b) {
                      return entries_[a].pos < entries_[b].pos;
                  });
        dstd::Vector<FoldEvent> evs;
        evs.reserve(entries_.size());
        for (std::size_t i : order) evs.push_back(std::move(entries_[i].ev));
        entries_.clear();
        index_.clear();
        return build_row_frame(dstd::Span<const FoldEvent>(evs), *intern_,
                               select_, time_scale_, by_path_);
    }

   private:
    struct Position {
        std::int64_t seq;
        std::int64_t row;
        bool operator<(const Position& o) const {
            return seq != o.seq ? seq < o.seq : row < o.row;
        }
    };
    struct Entry {
        Position pos;
        FoldEvent ev;
    };

    static constexpr std::uint8_t KIND_STR = 1;
    static constexpr std::uint8_t KIND_INT = 2;
    static constexpr std::uint8_t KIND_UINT = 4;
    static constexpr std::uint8_t KIND_DBL = 8;

    static void append_id(dstd::String& out, std::uint32_t id) {
        if (id == dftracer::utils::dstd::StringIntern::NO_ID) {
            out.push_back('\0');
            return;
        }
        out.push_back('\1');
        out.append(reinterpret_cast<const char*>(&id), sizeof(id));
    }

    static void append_word(dstd::String& out, char tag, std::uint64_t v) {
        out.push_back(tag);
        out.append(reinterpret_cast<const char*>(&v), sizeof(v));
    }

    void append_key(const FoldEvent& ev) {
        using Kind = RowKeySource::Kind;
        for (std::size_t j = 0; j < keys_.size(); ++j) {
            const Key& k = keys_[j];
            switch (k.field) {
                case Kind::Name:
                    append_id(scratch_, ev.name_id);
                    break;
                case Kind::Cat:
                    append_id(scratch_, ev.cat_id);
                    break;
                case Kind::Fhash:
                    append_id(scratch_, ev.fhash_id);
                    break;
                case Kind::Hhash:
                    append_id(scratch_, ev.hhash_id);
                    break;
                case Kind::Pid:
                    append_number(ev, duql::BuiltinField::Pid);
                    break;
                case Kind::Tid:
                    append_number(ev, duql::BuiltinField::Tid);
                    break;
                case Kind::Ts:
                    append_number(ev, duql::BuiltinField::Ts, time_scale_);
                    break;
                case Kind::Dur:
                    append_number(ev, duql::BuiltinField::Dur, time_scale_);
                    break;
                case Kind::Ph:
                    append_number(ev, duql::BuiltinField::Ph);
                    break;
                case Kind::Arg:
                case Kind::Refused: {
                    const FoldEvent::ArgValue* v =
                        find_field(ev, k.arg_full, k.arg_bare);
                    if (!v) {
                        scratch_.push_back('\0');
                    } else if (const auto* id = std::get_if<std::uint32_t>(v)) {
                        kinds_[j] |= KIND_STR;
                        scratch_.push_back('\1');
                        scratch_.append(reinterpret_cast<const char*>(id),
                                        sizeof(*id));
                    } else if (const auto* i = std::get_if<std::int64_t>(v)) {
                        kinds_[j] |= KIND_INT;
                        append_word(scratch_, '\2',
                                    static_cast<std::uint64_t>(*i));
                    } else if (const auto* u = std::get_if<std::uint64_t>(v)) {
                        kinds_[j] |= KIND_UINT;
                        append_word(scratch_, '\3', *u);
                    } else {
                        kinds_[j] |= KIND_DBL;
                        std::uint64_t bits;
                        const double d = std::get<double>(*v);
                        std::memcpy(&bits, &d, sizeof(bits));
                        append_word(scratch_, '\4', bits);
                    }
                    break;
                }
            }
        }
    }

    void append_number(const FoldEvent& ev, duql::BuiltinField field,
                       double scale = 1.0) {
        const dstd::Optional<std::uint64_t> v = builtin_number(ev, field);
        if (!v) {
            scratch_.push_back('\0');
            return;
        }
        append_word(scratch_, '\1',
                    scale == 1.0 ? *v
                                 : static_cast<std::uint64_t>(
                                       static_cast<double>(*v) * scale + 0.5));
    }

    const dftracer::utils::dstd::StringIntern* intern_;
    dstd::Vector<dstd::String> select_;
    dstd::Vector<Key> keys_;
    dstd::Vector<std::uint8_t> kinds_;
    double time_scale_;
    bool keep_metadata_;
    bool by_path_;
    std::int64_t cur_seq_ = -1;
    std::int64_t row_in_unit_ = 0;
    dstd::String scratch_;
    dstd::Vector<Entry> entries_;
    dstd::HashMap<dstd::String, std::size_t> index_;
};

}  // namespace

bool distinct_keyable(const ViewPlan& plan,
                      dstd::Span<const std::int64_t> key_idx) {
    const bool by_path = plan_by_path(plan);
    for (std::int64_t at : key_idx) {
        if (at < 0 || static_cast<std::size_t>(at) >= plan.select.size())
            return false;
        if (row_key_source(plan.select[static_cast<std::size_t>(at)], by_path)
                .kind == RowKeySource::Kind::Refused)
            return false;
    }
    return true;
}

namespace {

// Runs `fold` over `plan`'s scan beside the catalog fold, when one is wanted.
coro::CoroTask<dstd::Result<void>> run_row_fold(
    const ViewPlan& plan, const ViewDefinition& vdef, Fold& fold,
    dftracer::utils::dstd::StringIntern& intern) {
    dstd::Vector<Fold*> folds{&fold};
    auto selected = select_catalog_fold(plan, vdef, intern);
    if (!selected) co_return selected.error();
    auto catalog = std::move(*selected);
    if (catalog) folds.push_back(catalog.get());
    auto fused = execute(lower_fused_folds(plan, vdef, folds), intern);
    auto fused_stats = co_await std::move(fused);
    if (!fused_stats) co_return fused_stats.error();
    co_return dstd::Result<void>{};
}

}  // namespace

coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_collect_rows(
    const ViewPlan& plan) {
    auto made = make_vdef(plan, /*for_aggregation=*/false);
    if (!made) co_return made.error();
    ViewDefinition vdef = std::move(*made);
    dftracer::utils::dstd::StringIntern intern;
    const bool by_path = plan_by_path(plan);
    NativeRowFold fold(intern, plan.select, plan.time_scale,
                       metadata_rows(plan), by_path);
    auto ran = run_row_fold(plan, vdef, fold, intern);
    auto ran_ok = co_await std::move(ran);
    if (!ran_ok) co_return ran_ok.error();
    dataframe::DataFrame b = fold.build();
    // sort_col/topk_col name a column the way a caller would select it (bare
    // or "args."-prefixed); canonicalize to match build_row_frame's actual
    // output name before resolving against the built frame.
    co_return sort_topk_window(
        std::move(b), plan,
        plan.sort_col.empty()
            ? dstd::String()
            : canonical_row_column_name(plan.sort_col, by_path),
        plan.topk_col.empty()
            ? dstd::String()
            : canonical_row_column_name(plan.topk_col, by_path));
}

coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_collect_rows_distinct(
    const ViewPlan& plan, dstd::Vector<std::int64_t> key_idx) {
    auto made = make_vdef(plan, /*for_aggregation=*/false);
    if (!made) co_return made.error();
    ViewDefinition vdef = std::move(*made);
    dftracer::utils::dstd::StringIntern intern;
    const bool by_path = plan_by_path(plan);
    dstd::Vector<DistinctRowFold::Key> keys;
    dstd::Vector<dstd::String> subset;
    keys.reserve(key_idx.size());
    subset.reserve(key_idx.size());
    for (std::int64_t at : key_idx) {
        const dstd::String& sel = plan.select[static_cast<std::size_t>(at)];
        const RowKeySource src = row_key_source(sel, by_path);
        DistinctRowFold::Key k;
        k.field = src.kind;
        if (src.kind == RowKeySource::Kind::Arg) {
            k.arg_full = intern.get_or_insert(src.arg_full);
            if (!src.arg_bare.empty())
                k.arg_bare = intern.get_or_insert(src.arg_bare);
        }
        keys.push_back(k);
        subset.push_back(canonical_row_column_name(sel, by_path));
    }
    DistinctRowFold fold(intern, plan.select, std::move(keys), plan.time_scale,
                         metadata_rows(plan), by_path);
    auto ran = run_row_fold(plan, vdef, fold, intern);
    auto ran_ok = co_await std::move(ran);
    if (!ran_ok) co_return ran_ok.error();
    const bool host_pass = fold.needs_host_pass();
    dataframe::DataFrame b = fold.build();
    if (!host_pass) co_return b;
    // The frame holds only the fold's candidates, already in first-position
    // order, so the host first-occurrence dedup runs over far fewer rows.
    auto deduped =
        dataframe::LazyFrame::scan(
            dstd::make_shared<dataframe::InMemorySource>(std::move(b)))
            .unique(std::move(subset));
    auto collecting = deduped.collect();
    co_return co_await std::move(collecting);
}

namespace {

template <class R>
coro::CoroTask<dstd::Result<R>> run_containment_terminal(
    const ViewPlan& plan, ContainmentArgs args,
    R (ContainmentFold::*build)() const) {
    auto made = make_vdef(plan, /*for_aggregation=*/false);
    if (!made) co_return made.error();
    ViewDefinition vdef = std::move(*made);
    dftracer::utils::dstd::StringIntern intern;
    ContainmentFold fold(
        intern, std::move(args.partition), std::move(args.ts),
        std::move(args.dur), std::move(args.name), plan.time_scale,
        std::move(args.group),
        plan_by_path(plan) ? &plan_record_schema(plan) : nullptr);
    std::array<Fold*, 1> folds{&fold};
    auto fused = co_await fuse(plan, vdef, folds, intern);
    if (!fused) co_return fused.error();
    co_return (fold.*build)();
}

}  // namespace

coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_call_tree(
    const ViewPlan& plan, ContainmentArgs args) {
    return run_containment_terminal(plan, std::move(args),
                                    &ContainmentFold::call_tree);
}

coro::CoroTask<dstd::Result<dataframe::DataFrame>> run_flamegraph(
    const ViewPlan& plan, ContainmentArgs args) {
    return run_containment_terminal(plan, std::move(args),
                                    &ContainmentFold::flamegraph);
}

coro::CoroTask<
    dstd::Result<dstd::Pair<dataframe::DataFrame, dataframe::DataFrame>>>
run_containment(const ViewPlan& plan, ContainmentArgs args) {
    return run_containment_terminal(plan, std::move(args),
                                    &ContainmentFold::containment);
}

coro::CoroTask<dstd::Result<dstd::String>> run_flamegraph_partial(
    const ViewPlan& plan, ContainmentArgs args) {
    return run_containment_terminal(plan, std::move(args),
                                    &ContainmentFold::flamegraph_partial);
}

namespace {

// One-byte wire tag prefixing every aggregate partial (distributed merge; never
// persisted), so the merge side can reject a foreign blob. Every partial is now
// a mergeable engine AggState (the scan path and the index-only tier fast path
// both emit it); a partial with any other leading byte is rejected loudly. The
// value changes with the AggState blob layout, so a rank of another build fails
// on the tag instead of misreading the blob.
enum class AggWireTag : std::uint8_t { AggState = 3 };

dstd::Result<dstd::String> encode_agg_partial(const dataframe::AggState& st) {
    DFTRACER_UTILS_TRY(const dstd::String blob, dataframe::agg_serialize(st));
    dstd::String out;
    DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(out, blob.size() + 1));
    out.push_back(static_cast<char>(AggWireTag::AggState));
    out += blob;
    return out;
}

// Merge every partial into one AggState. An empty or unknown-tagged blob is
// rejected, not misparsed.
dstd::Result<dataframe::AggStatePtr> decode_partials(
    dstd::Span<const dstd::StringView> partials) {
    dataframe::AggStatePtr state;
    for (dstd::StringView p : partials) {
        if (p.empty())
            return common::make_error(
                common::ErrorCode::Aggregation,
                "aggregate partial: empty (missing wire tag)");
        if (static_cast<std::uint8_t>(p[0]) !=
            static_cast<std::uint8_t>(AggWireTag::AggState))
            return common::make_error(common::ErrorCode::Aggregation,
                                      "aggregate partial: unknown wire tag");
        auto decoded = dataframe::agg_deserialize(p.substr(1));
        if (!decoded) return decoded.error();
        dataframe::AggStatePtr st = std::move(*decoded);
        if (!state || dataframe::agg_group_count(*state) == 0) {
            state = std::move(st);
        } else if (dataframe::agg_group_count(*st) != 0) {
            // Partials come in shard order and number their rows from 0.
            dataframe::agg_rows_after(*st, *state);
            DFTRACER_UTILS_TRY_VOID(dataframe::agg_merge(*state, *st));
        }
    }
    return state;
}

// An empty engine AggState shaped like `plan`'s aggregation (right specs and
// key columns, zero groups), so a merge with no partials still finalizes to the
// correct empty columns.
dstd::Result<dataframe::AggStatePtr> empty_engine_state(const ViewPlan& plan) {
    auto made = make_agg_input_spec(plan);
    if (!made) return made.error();
    AggInputSpec& spec = *made;
    dataframe::LoweredGroupAggs lowered =
        dataframe::lower_group_aggs(spec.gaggs);
    auto st = dataframe::agg_new(lowered.specs, spec.dyn_specs);
    const std::size_t nkeys =
        (plan.time_bucket_us > 0 ? 1u : 0u) + plan.group_by.size();
    dataframe::agg_seed_begin(*st, nkeys);
    dataframe::agg_seed_finalize(*st);
    return st;
}

}  // namespace

// Distributed materialize: combine the rank-local partials and persist the
// merged rollup.
coro::CoroTask<dstd::Result<void>> run_materialize_partials(
    const ViewPlan& plan, dstd::Vector<dstd::StringView> partials) {
    if (plan.bucket_origin_min && plan.time_bucket_us) {
        ViewPlan resolved = plan;
        auto origin = co_await set_bucket_origin(resolved);
        if (!origin) co_return origin.error();
        co_return co_await run_materialize_partials(resolved,
                                                    std::move(partials));
    }
    if (auto resolved = resolve_record_schema(plan); !resolved)
        co_return resolved.error();
    ensure_schema(plan);
    const dstd::Path rdir =
        dftracer::utils::trace::index::cache::rollup_cache_path(plan);
    if (rdir.empty()) co_return dstd::Result<void>{};
    auto decoded = decode_partials(partials);
    if (!decoded) co_return decoded.error();
    dataframe::AggStatePtr state = std::move(*decoded);
    if (!state) co_return dstd::Result<void>{};
    persist_rollup_state(plan, rdir, *state, " (partials)");
    co_return dstd::Result<void>{};
}

dstd::Result<dstd::Optional<dataframe::DataFrame>> run_reconstruct_if_cached(
    const ViewPlan& plan) {
    if (plan.bucket_origin_min && plan.time_bucket_us) {
        auto origin = resolve_bucket_origin(plan);
        if (!origin) return origin.error();
        return run_reconstruct_if_cached(*origin);
    }
    if (plan.group_by.empty() && plan.agg.empty())
        return dstd::Optional<dataframe::DataFrame>();
    if (auto resolved = resolve_record_schema(plan); !resolved)
        return resolved.error();
    ensure_schema(plan);
    return try_serve_rollup(plan);
}

coro::CoroTask<dstd::Result<ExportStats>> run_scan_batches(
    const dstd::SharedPtr<const ViewPlan>& plan_ptr, std::size_t slot_count,
    std::uint64_t limit,
    const dstd::Function<void(std::size_t, dstd::Span<const dstd::StringView>)>&
        on_batch) {
    bool from_mv = false;
    auto redirected = redirect_reads(*plan_ptr, &from_mv);
    if (!redirected) co_return redirected.error();
    const ViewPlan plan = std::move(*redirected);
    auto made = make_vdef(plan, /*for_aggregation=*/false);
    if (!made) co_return made.error();
    ViewDefinition vdef = std::move(*made);
    // map_batches wants a fixed slot count; treat 0 as 1.
    const BatchFn hand_on =
        [&](std::size_t slot,
            dstd::Span<const dstd::StringView> events) -> dstd::Result<void> {
        on_batch(slot, events);
        return {};
    };
    auto scanned = co_await for_each_scanned_batch(
        plan, vdef, slot_count ? slot_count : 1, limit, hand_on);
    if (!scanned) co_return scanned.error();
    ExportStats stats = *scanned;
    stats.served_from_mv = from_mv;
    co_return stats;
}

// An externally-built Fold joined to the shared scan (the plugin/JIT seam).
// `make` builds it with the scan's intern so ids agree and per-worker slices
// merge; `finalize` runs after the merge; `wants` names the events it uses.
struct FoldFactory {
    dstd::Function<dstd::UniquePtr<Fold>(dftracer::utils::dstd::StringIntern&)>
        make;
    dstd::Function<dstd::Result<void>()> finalize;
    dstd::SharedPtr<const duql::Query> wants;
};

// The events that at least one of the folds wants, or none when one of them
// wants every event.
static dstd::Optional<duql::Query> wanted_events(
    dstd::Span<const FoldFactory> folds) {
    dstd::Optional<duql::Query> out;
    for (std::size_t i = 0; i < folds.size(); ++i) {
        const auto& wants = folds[i].wants;
        if (!wants) return dstd::nullopt;
        if (i != 0 && wants == folds[i - 1].wants) continue;
        out = out ? duql::disjoin(*out, *wants) : *wants;
    }
    return out;
}

struct StreamBranch {
    dstd::SharedPtr<const ViewPlan> plan;
    dstd::SharedPtr<coro::UnboundedChannel<dataframe::Morsel>> channel;
    dstd::SharedPtr<coro::AsyncSemaphore> budget;
    dstd::SharedPtr<const std::atomic<bool>> dropped;
};

struct ViewSessionState {
    dstd::SharedPtr<const ViewPlan> plan;
    dstd::Vector<BranchHooks> branches;
    dstd::Vector<FoldFactory> fold_factories;
    dstd::Vector<StreamBranch> stream_branches;
    dstd::Vector<
        dstd::Function<coro::CoroTask<dstd::Result<void>>(const ScanPlan&)>>
        pre_scans;
    /// The first error a registration kept; run_session ends with it.
    dstd::Optional<dstd::Error> error;
};

dstd::SharedPtr<ViewSessionState> make_view_session_state(
    dstd::SharedPtr<const ViewPlan> plan) {
    auto st = dstd::make_shared<ViewSessionState>();
    st->plan = std::move(plan);
    return st;
}

void add_branch(ViewSessionState& state, BranchHooks hooks) {
    state.branches.push_back(std::move(hooks));
}

void add_stream_branch(
    ViewSessionState& state, dstd::SharedPtr<const ViewPlan> plan,
    dstd::SharedPtr<coro::UnboundedChannel<dataframe::Morsel>> channel,
    dstd::SharedPtr<coro::AsyncSemaphore> budget,
    dstd::SharedPtr<const std::atomic<bool>> dropped) {
    state.stream_branches.push_back({std::move(plan), std::move(channel),
                                     std::move(budget), std::move(dropped)});
}

void add_fold_factory(
    ViewSessionState& state,
    dstd::Function<dstd::UniquePtr<Fold>(dftracer::utils::dstd::StringIntern&)>
        make,
    dstd::Function<dstd::Result<void>()> finalize,
    dstd::SharedPtr<const duql::Query> wants) {
    state.fold_factories.push_back(
        {std::move(make), std::move(finalize), std::move(wants)});
}

void add_pre_scan(
    ViewSessionState& state,
    dstd::Function<coro::CoroTask<dstd::Result<void>>(const ScanPlan&)> pre) {
    state.pre_scans.push_back(std::move(pre));
}

void keep_session_error(ViewSessionState& state, dstd::Error error) {
    if (!state.error) state.error = std::move(error);
}

void add_fold_branch(ViewSessionState& state, Query predicate,
                     dstd::Function<BranchConsumer()> make_consumer,
                     dstd::Function<dstd::Result<void>()> finalize,
                     bool wants_metadata) {
    BranchHooks h;
    h.wants_metadata = wants_metadata;
    h.predicate = std::move(predicate);
    h.make_consumer = std::move(make_consumer);
    h.finalize = std::move(finalize);
    add_branch(state, std::move(h));
}

void add_fold_branch(ViewSessionState& state,
                     dstd::Function<BranchConsumer()> make_consumer,
                     dstd::Function<dstd::Result<void>()> finalize,
                     bool wants_metadata) {
    BranchHooks h;  // predicate unset = match all scanned events
    h.wants_metadata = wants_metadata;
    h.make_consumer = std::move(make_consumer);
    h.finalize = std::move(finalize);
    add_branch(state, std::move(h));
}

void add_selection_fold_branch(ViewSessionState& state,
                               dstd::Function<BranchConsumer()> make_consumer,
                               dstd::Function<dstd::Result<void>()> finalize) {
    auto eq = effective_query(*state.plan);
    if (!eq) {
        keep_session_error(state, eq.error());
        return;
    }
    if (*eq)
        add_fold_branch(state, std::move(**eq), std::move(make_consumer),
                        std::move(finalize));
    else
        add_fold_branch(state, std::move(make_consumer), std::move(finalize));
}

namespace {

// Builds the rollup of `plan` through the engine and stores it. A rollup that
// cannot be built or stored is skipped: the next read builds it again.
coro::CoroTask<dstd::Result<void>> store_rollup(
    dstd::SharedPtr<const ViewPlan> plan) {
    const dstd::Path rdir =
        dftracer::utils::trace::index::cache::rollup_cache_path(*plan);
    if (rdir.empty()) co_return dstd::Result<void>{};
    auto building = build_engine_agg_state(*plan);
    const auto built = co_await std::move(building);
    if (!built || !*built ||
        dftracer::utils::trace::index::cache::has_unsettled_file(*plan))
        co_return dstd::Result<void>{};
    auto db = dftracer::utils::trace::index::cache::open_rollup_db(
        rdir,
        dftracer::utils::trace::index::cache::CacheStore::Mode::ReadWrite);
    if (db) {
        const auto persisted =
            dftracer::utils::trace::index::cache::persist_rollup(
                *db,
                dftracer::utils::trace::index::cache::plan_signature(*plan),
                dftracer::utils::trace::index::cache::rest_signature(*plan),
                plan->time_bucket_us, plan->group_by, **built);
        if (!persisted)
            DFTRACER_UTILS_LOG_WARN("fused rollup materialize skipped: {}",
                                    persisted.error().message());
    }
    co_return dstd::Result<void>{};
}

}  // namespace

void add_materialize_branch(ViewSessionState& state,
                            dstd::Vector<GroupKey> group_by,
                            dstd::Vector<AggSpec> agg) {
    auto plan = dstd::make_shared<ViewPlan>(*state.plan);
    plan->group_by = std::move(group_by);
    plan->agg = std::move(agg);
    plan->schema.reset();
    plan->resolver.reset();
    ensure_schema(*plan);

    BranchHooks h;
    // The engine builds AggState partials from columnar batches, which the
    // session's per-event fold cannot feed, so the materialize branch does no
    // per-event work and (re)builds the rollup through the engine in finalize.
    h.make_consumer = []() -> BranchConsumer {
        return [](json::Value&, dstd::StringView) {};
    };
    if (plan->bucket_origin_min)
        add_pre_scan(state, [plan](const ScanPlan&) {
            return set_bucket_origin(*plan);
        });
    h.finalize_task = [plan] { return store_rollup(plan); };
    add_branch(state, std::move(h));
}

BranchHooks make_export_branch(ExportSink& sink,
                               dstd::SharedPtr<ExportStats> out) {
    // The sink is one shared object, so writes still serialize on its mutex;
    // only the count is per worker.
    auto counts =
        dstd::make_shared<dstd::Vector<dstd::SharedPtr<std::uint64_t>>>();

    BranchHooks h;
    h.make_consumer = [&sink, counts]() -> BranchConsumer {
        auto count = dstd::make_shared<std::uint64_t>(0);
        counts->push_back(count);
        return [&sink, count](json::Value&, dstd::StringView raw) {
            std::lock_guard<std::mutex> lk(SinkAccess::mutex(sink));
            sink.write(raw);
            sink.write("\n");
            ++*count;
        };
    };
    h.finalize = [out, counts]() -> dstd::Result<void> {
        std::uint64_t total = 0;
        for (const auto& c : *counts) total += *c;
        out->events_matched = total;
        return {};
    };
    return h;
}

// Drives the session's raw fold/export branches over the fused scan: parses
// each raw line once, then dispatches to every branch whose predicate matches.
// Sharing one parse across the branches is why they ride one fold instead of
// one fold each. Each slice owns its branches' consumers, so nothing is shared
// between workers; the unsliced fold holds none and only runs finalize.
class BranchDriverFold : public UnitlessFold {
   public:
    // `gate_metadata`: the scan carries metadata records only for the
    // branches that read them, so the others must not see them.
    // `rules`: how the filters of the scan read a field.
    BranchDriverFold(dstd::SharedPtr<dstd::Vector<const BranchHooks*>> branches,
                     bool gate_metadata, duql::FieldRules rules)
        : branches_(std::move(branches)),
          gate_metadata_(gate_metadata),
          rules_(rules) {}

    bool accepts(const ScanShape&) const override { return true; }
    bool wants_raw() const override { return true; }

    dstd::UniquePtr<Fold> slice() const override {
        auto s = dstd::make_unique<BranchDriverFold>(branches_, gate_metadata_,
                                                     rules_);
        s->consumers_.reserve(branches_->size());
        s->unit_consumers_.reserve(branches_->size());
        for (const auto* br : *branches_) {
            s->consumers_.push_back(br->make_consumer ? br->make_consumer()
                                                      : BranchConsumer{});
            s->unit_consumers_.push_back(br->make_unit_consumer
                                             ? br->make_unit_consumer()
                                             : BranchUnitConsumer{});
        }
        return s;
    }

    // One on-demand parse per line serves the metadata gate, every predicate
    // and every consumer, each starting from the beginning of the event.
    dstd::Result<void> step(const FoldBatch& b) override {
        for (dstd::StringView line : b.raw) {
            auto parsed = doc_.parse(line);
            if (!parsed) continue;
            json::Value& event = *parsed;
            if (event.type() != json::Value::Type::Object) continue;
            const bool no_event =
                gate_metadata_ &&
                trace::leaves_out(trace::record_kind(event), false);
            // A line with a syntax error in a part that is read is dropped.
            if (json::detail::ValueAccess::broken(event)) continue;
            for (std::size_t i = 0; i < branches_->size(); ++i) {
                const BranchHooks* br = (*branches_)[i];
                duql::FieldRules rules = rules_;
                rules.args_fallback |= br->matches_alone;
                if (no_event && !br->wants_metadata) continue;
                if (br->predicate &&
                    !query_matches(event, *br->predicate, rules)) {
                    if (json::detail::ValueAccess::broken(event)) break;
                    continue;
                }
                json::detail::ValueAccess::rewind(event);
                if (json::detail::ValueAccess::broken(event)) break;
                if (unit_consumers_[i])
                    unit_consumers_[i](event, line, b.unit.seq);
                else
                    consumers_[i](event, line);
            }
            if (b.notes) b.notes->read(event, false);
        }
        return {};
    }

    // Each slice's consumers hold their own state and the branch reduces them
    // in finalize, so there is nothing to fold slice-to-slice here.
    dstd::Result<void> merge(Fold&) override { return {}; }

    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        for (const auto* br : *branches_) {
            dstd::Result<void> finished;
            if (br->finalize) {
                finished = br->finalize();
            } else if (br->finalize_task) {
                auto finishing = br->finalize_task();
                finished = co_await std::move(finishing);
            }
            if (!finished && !failure_) failure_ = finished.error();
        }
        co_return false;
    }

    /// The first error a branch finalize returned, after the scan.
    const dstd::Optional<dstd::Error>& failure() const { return failure_; }

   private:
    dstd::Optional<dstd::Error> failure_;
    dstd::SharedPtr<dstd::Vector<const BranchHooks*>> branches_;
    bool gate_metadata_;
    duql::FieldRules rules_;
    dstd::Vector<BranchConsumer> consumers_;
    dstd::Vector<BranchUnitConsumer> unit_consumers_;
    json::Document doc_;
};

namespace {

void add_counts(ExportStats& to, const ExportStats& from) {
    to.events_matched += from.events_matched;
    to.events_scanned += from.events_scanned;
    to.lines_invalid += from.lines_invalid;
    to.values_unconverted += from.values_unconverted;
    to.chunks_scanned += from.chunks_scanned;
    to.chunks_skipped += from.chunks_skipped;
    to.chunks_covered += from.chunks_covered;
    to.truncated = to.truncated || from.truncated;
}

}  // namespace

coro::CoroTask<dstd::Result<ExportStats>> run_session(
    dstd::SharedPtr<ViewSessionState> state) {
    if (state->error) co_return *state->error;
    const ViewPlan& plan = *state->plan;
    for (auto& pre : state->pre_scans) {
        auto prepared = pre(state->plan);
        auto done = co_await prepared;
        if (!done) co_return done.error();
    }

    // Serve each match-all aggregation branch from a rollup or the aggregation
    // tier with no scan; collect the rest. A match-all agg branch that must
    // scan carries its full plan (base + group_by/agg) so it can drive an
    // EngineAggFold.
    struct ScanBranch {
        const BranchHooks* br;
        dstd::SharedPtr<ViewPlan> agg_plan;  // set only for a match-all agg
        bool apply_query = false;  // branch EngineAggFold filters per event
    };
    dstd::Vector<ScanBranch> scan_branches;
    scan_branches.reserve(state->branches.size());
    for (const auto& br : state->branches) {
        if (br.agg && !br.predicate) {
            auto full = br.agg->plan
                            ? dstd::make_shared<ViewPlan>(*br.agg->plan)
                            : dstd::make_shared<ViewPlan>(plan);
            if (!br.agg->plan) {
                full->group_by = br.agg->group_by;
                full->agg = br.agg->agg;
                if (br.agg->query) full->query = br.agg->query;
            }
            if (full->bucket_origin_min) {
                auto origin = co_await set_bucket_origin(*full);
                if (!origin) co_return origin.error();
            }
            full->schema.reset();
            full->resolver.reset();
            ensure_schema(*full);
            // A per-branch predicate is not servable from a match-all rollup or
            // the tier; a partial wants the raw (unresolved) map. Both scan.
            if (!br.agg->apply_query && !br.agg->partial_out) {
                if (auto df = try_serve_rollup(*full)) {
                    auto post = apply_agg_post_ops(std::move(*df), *full);
                    if (!post) co_return post.error();
                    *br.agg->out = std::move(*post);
                    continue;
                }
                dataframe::AggStatePtr served;
                const auto try_serve_aggregate_no_scan_ok =
                    co_await try_serve_aggregate_no_scan(*full, served);
                if (!try_serve_aggregate_no_scan_ok.has_value())
                    co_return try_serve_aggregate_no_scan_ok.error();
                if (*try_serve_aggregate_no_scan_ok) {
                    auto finalizing = finalize_scan_result(*served, *full);
                    auto finalized = co_await std::move(finalizing);
                    if (!finalized) co_return finalized.error();
                    auto post =
                        apply_agg_post_ops(std::move(*finalized), *full);
                    if (!post) co_return post.error();
                    *br.agg->out = std::move(*post);
                    continue;
                }
            }
            // It reads events the other branches must not see, so it scans
            // on its own.
            if (scans_by_overlap(*full)) {
                auto st = co_await build_engine_agg_state(*full);
                if (!st) co_return st.error();
                if (br.agg->partial_out) {
                    auto partial = encode_agg_partial(**st);
                    if (!partial) co_return partial.error();
                    *br.agg->partial_out = std::move(*partial);
                } else {
                    auto finalizing = finalize_scan_result(**st, *full);
                    auto finalized = co_await std::move(finalizing);
                    if (!finalized) co_return finalized.error();
                    auto post =
                        apply_agg_post_ops(std::move(*finalized), *full);
                    if (!post) co_return post.error();
                    *br.agg->out = std::move(*post);
                }
                continue;
            }
            scan_branches.push_back(
                {&br, std::move(full), br.agg->apply_query});
            continue;
        }
        scan_branches.push_back({&br, nullptr, false});
    }
    const bool has_factories = !state->fold_factories.empty();
    const bool has_streams = !state->stream_branches.empty();
    if (scan_branches.empty() && !has_factories && !has_streams)
        co_return ExportStats{};

    dstd::Vector<const ScanBranch*> agg_b, raw_b;
    for (const auto& sb : scan_branches)
        (sb.agg_plan ? agg_b : raw_b).push_back(&sb);

    // A lone aggregation with no raw branches runs through the engine (the
    // rollup/tier fast paths already missed above, so this is the scan). A fold
    // factory (plugin) rides the shared fused scan and a partial wants the raw
    // map, so both disqualify it.
    if (agg_b.size() == 1 && raw_b.empty() && !has_factories && !has_streams &&
        !agg_b[0]->br->agg->partial_out) {
        auto agg_state = co_await build_engine_agg_state(*agg_b[0]->agg_plan);
        if (!agg_state) co_return agg_state.error();
        auto finalizing =
            finalize_scan_result(**agg_state, *agg_b[0]->agg_plan);
        auto finalized = co_await std::move(finalizing);
        if (!finalized) co_return finalized.error();
        auto post =
            apply_agg_post_ops(std::move(*finalized), *agg_b[0]->agg_plan);
        if (!post) co_return post.error();
        *agg_b[0]->br->agg->out = std::move(*post);
        co_return ExportStats{};
    }

    // One fused scan drives every branch: an EngineAggFold per aggregation and
    // one BranchDriverFold parsing raw lines for the fold/export branches.
    ViewPlan scan_plan = plan;
    // A scan that feeds folds alone reads the events that one of them wants, so
    // the index can skip whole chunks.
    if (state->branches.empty() && !has_streams)
        if (const auto wanted = wanted_events(state->fold_factories))
            scan_plan.query = scan_plan.query
                                  ? duql::conjoin(*scan_plan.query, *wanted)
                                  : *wanted;
    if (auto resolved = resolve_record_schema(plan); !resolved)
        co_return resolved.error();
    // The branches share one scan, so a view must hold the metadata records
    // when one of them reads those. The base scan does not filter them by the
    // query.
    const bool branch_reads_metadata =
        std::any_of(state->stream_branches.begin(),
                    state->stream_branches.end(),
                    [](const auto& sb) { return metadata_rows(*sb.plan); }) ||
        std::any_of(scan_branches.begin(), scan_branches.end(),
                    [](const auto& sb) {
                        return sb.agg_plan ? metadata_rows(*sb.agg_plan)
                                           : sb.br->wants_metadata;
                    });
    ViewPlan wanted = plan;
    wanted.all_records =
        plan.all_records || (branch_reads_metadata && !metadata_rows(plan));
    // The rows of a trace come in its order, which a saved view need not have.
    const bool gives_rows =
        has_streams || std::any_of(raw_b.begin(), raw_b.end(),
                                   [](const ScanBranch* sb) -> bool {
                                       return bool{sb->br->make_unit_consumer};
                                   });
    dstd::Optional<dstd::Vector<ViewFile>> mv;
    if (!gives_rows && (wanted.all_records == plan.all_records || !plan.query))
        mv = index::cache::find_subsuming_view(wanted);
    // A plugin's store is that of the files its scan reads, so its folds keep
    // the view that they have with no other branch.
    dstd::Optional<dstd::Vector<ViewFile>> own;
    if (has_factories && (gives_rows || wanted.all_records != plan.all_records))
        own = index::cache::find_subsuming_view(plan);
    const auto is_same = [](const ViewFile& a, const ViewFile& b) {
        return a.file_path == b.file_path;
    };
    ExportStats own_stats;
    if (own && !(mv && std::equal(own->begin(), own->end(), mv->begin(),
                                  mv->end(), is_same))) {
        auto alone = make_view_session_state(state->plan);
        alone->fold_factories = std::move(state->fold_factories);
        state->fold_factories.clear();
        auto scan = run_session(std::move(alone));
        auto ran = co_await std::move(scan);
        if (!ran) co_return ran.error();
        own_stats = *ran;
    }
    if (mv) scan_plan.files = std::move(*mv);
    auto made = make_vdef(scan_plan, /*for_aggregation=*/true);
    if (!made) co_return made.error();
    ViewDefinition avdef = std::move(*made);
    // Without metadata in the shared plan, only the branches that read those
    // records may see them.
    const bool gate_metadata = branch_reads_metadata && !avdef.include_metadata;
    if (branch_reads_metadata) avdef.include_metadata = true;
    // Streamed morsels hold the intern their ids resolve through, and outlive
    // this scan in their consumers' hands.
    auto intern_owner =
        dstd::make_shared<dftracer::utils::dstd::StringIntern>();
    dftracer::utils::dstd::StringIntern& intern = *intern_owner;

    // The shared scan binds only its own filter. Each branch evaluates its
    // filter in its fold, so its key sets must not narrow the shared scan.
    dstd::Vector<const duql::Query*> branch_filters;
    auto bind_filter = [&](const ViewPlan& branch) -> dstd::Result<void> {
        if (!branch.query || !branch.build_step) return {};
        branch_filters.push_back(&*branch.query);
        return bind_lookups(branch.build_step);
    };
    dstd::Vector<dstd::UniquePtr<StreamRowFold>> streams;
    streams.reserve(state->stream_branches.size());
    for (const StreamBranch& sb : state->stream_branches) {
        if (auto bound = bind_filter(*sb.plan); !bound) co_return bound.error();
        const bool keep_metadata = metadata_rows(*sb.plan);
        dstd::Vector<dstd::String> named;
        for (const dataframe::Field& f : sb.plan->named_columns)
            named.push_back(f.name);
        auto forms = scan::catalog_forms(*sb.plan);
        if (!forms) co_return forms.error();
        streams.push_back(dstd::make_unique<StreamRowFold>(
            sb.channel, sb.budget, intern_owner, sb.plan->select,
            sb.plan->time_scale, keep_metadata, false, sb.plan, sb.dropped,
            plan_by_path(*sb.plan), false, std::move(*forms), std::move(named),
            sb.plan->scalar_columns));
    }

    dstd::Vector<dstd::UniquePtr<EngineAggFold>> aggs(agg_b.size());
    dstd::Vector<dstd::UniquePtr<IndexRuleFold>> rule_aggs(agg_b.size());
    // The rules of a branch that folds frames unless it meets a record of
    // several calls.
    dstd::Vector<dstd::Optional<AggQuery>> undecided(agg_b.size());
    for (std::size_t i = 0; i < agg_b.size(); ++i) {
        if (agg_b[i]->apply_query)
            if (auto bound = bind_filter(*agg_b[i]->agg_plan); !bound)
                co_return bound.error();
        auto rules = scan_rules(*agg_b[i]->agg_plan);
        if (!rules) co_return rules.error();
        if (rules->undecided) {
            undecided[i] = std::move(rules->query);
        } else if (rules->query) {
            auto rule = IndexRuleFold::make(*agg_b[i]->agg_plan,
                                            std::move(*rules->query), intern,
                                            agg_b[i]->apply_query);
            if (!rule) co_return rule.error();
            rule_aggs[i] = std::move(*rule);
            continue;
        }
        auto spec = make_agg_input_spec(*agg_b[i]->agg_plan);
        if (!spec) co_return spec.error();
        aggs[i] = dstd::make_unique<EngineAggFold>(*agg_b[i]->agg_plan, intern,
                                                   std::move(*spec),
                                                   agg_b[i]->apply_query);
    }

    dstd::UniquePtr<BranchDriverFold> raw_fold;
    if (!raw_b.empty()) {
        auto branches = dstd::make_shared<dstd::Vector<const BranchHooks*>>();
        branches->reserve(raw_b.size());
        for (const auto* sb : raw_b) {
            branches->push_back(sb->br);
            const auto& predicate = sb->br->predicate;
            if (predicate && predicate->has_expressions())
                branch_filters.push_back(&*predicate);
        }
        raw_fold = dstd::make_unique<BranchDriverFold>(
            std::move(branches), gate_metadata, avdef.field_rules(nullptr));
    }

    // Externally-built folds (plugins), constructed with the shared intern so
    // ids agree and per-worker slices merge.
    dstd::Vector<dstd::UniquePtr<Fold>> factory_folds;
    factory_folds.reserve(state->fold_factories.size());
    for (auto& ff : state->fold_factories)
        if (auto f = ff.make(intern)) factory_folds.push_back(std::move(f));

    dstd::Vector<Fold*> fold_ptrs;
    fold_ptrs.reserve(aggs.size() + factory_folds.size() + 1);
    for (std::size_t i = 0; i < agg_b.size(); ++i)
        fold_ptrs.push_back(rule_aggs[i]
                                ? static_cast<Fold*>(rule_aggs[i].get())
                                : static_cast<Fold*>(aggs[i].get()));
    if (raw_fold) fold_ptrs.push_back(raw_fold.get());
    for (auto& f : factory_folds) fold_ptrs.push_back(f.get());
    for (auto& f : streams) fold_ptrs.push_back(f.get());

    // A scan cap (viz-style early-out) applies only to a pure raw session; an
    // aggregation or plugin must see every event, and its limit is
    // post-aggregation.
    const std::uint64_t scan_cap =
        (agg_b.empty() && !has_factories && !has_streams) ? plan.limit : 0;
    auto fused = execute(lower_fused_folds(scan_plan, avdef, fold_ptrs), intern,
                         nullptr, scan_cap);
    auto fused_stats = co_await std::move(fused);
    if (!fused_stats) co_return fused_stats.error();
    ExportStats stats = *fused_stats;
    add_counts(stats, own_stats);

    if (raw_fold && raw_fold->failure()) co_return *raw_fold->failure();
    // One more scan answers every branch that met such a record.
    dstd::Vector<Fold*> reread;
    for (std::size_t i = 0; i < agg_b.size(); ++i) {
        if (!undecided[i] || !aggs[i]->saw_call_totals()) continue;
        auto rule =
            IndexRuleFold::make(*agg_b[i]->agg_plan, std::move(*undecided[i]),
                                intern, agg_b[i]->apply_query);
        if (!rule) co_return rule.error();
        rule_aggs[i] = std::move(*rule);
        aggs[i].reset();
        reread.push_back(rule_aggs[i].get());
    }
    if (!reread.empty()) {
        auto again =
            execute(lower_fused_folds(scan_plan, avdef, reread), intern);
        auto again_stats = co_await std::move(again);
        if (!again_stats) co_return again_stats.error();
    }
    for (const auto* query : branch_filters)
        if (auto checked = check_lookups(*query); !checked)
            co_return checked.error();
    for (std::size_t i = 0; i < agg_b.size(); ++i) {
        dataframe::AggState& branch_state =
            rule_aggs[i] ? rule_aggs[i]->state() : aggs[i]->state();
        // A partial serializes the mergeable AggState for a distributed merge;
        // a collect finalizes it (rank/resolver relabel) into the DataFrame.
        if (agg_b[i]->br->agg->partial_out) {
            auto partial = encode_agg_partial(branch_state);
            if (!partial) co_return partial.error();
            *agg_b[i]->br->agg->partial_out = std::move(*partial);
            continue;
        }
        auto finalizing =
            finalize_scan_result(branch_state, *agg_b[i]->agg_plan);
        auto finalized = co_await std::move(finalizing);
        if (!finalized) co_return finalized.error();
        auto post =
            apply_agg_post_ops(std::move(*finalized), *agg_b[i]->agg_plan);
        if (!post) co_return post.error();
        *agg_b[i]->br->agg->out = std::move(*post);
    }
    // Factory folds published their results in Fold::finalize during the fuse;
    // let the caller pull them (while the folds are still alive here).
    for (auto& ff : state->fold_factories) {
        if (!ff.finalize) continue;
        auto finished = ff.finalize();
        if (!finished) co_return finished.error();
    }
    co_return stats;
}

// export_counters with bounded memory: workers aggregate their share of chunks
// into in-memory maps, spilling to sorted runs when over budget; the runs are
// k-way merged and streamed to the sink, so peak memory stays bounded no matter
// the group cardinality.
coro::CoroTask<dstd::Result<ExportStats>> run_export_counters(
    const ViewPlan& plan, ExportSink& sink) {
    if (plan.bucket_origin_min && plan.time_bucket_us) {
        ViewPlan resolved = plan;
        auto origin = co_await set_bucket_origin(resolved);
        if (!origin) co_return origin.error();
        co_return co_await run_export_counters(resolved, sink);
    }
    ensure_schema(plan);
    auto made = make_vdef(plan, /*for_aggregation=*/true);
    if (!made) co_return made.error();
    ViewDefinition vdef = std::move(*made);
    dftracer::utils::dstd::StringIntern intern;
    auto spec = make_agg_input_spec(plan);
    if (!spec) co_return spec.error();
    EngineAggFold agg(plan, intern, std::move(*spec));
    std::array<Fold*, 1> folds{&agg};
    auto stats = co_await fuse(plan, vdef, folds, intern);
    if (!stats) co_return stats.error();
    if (auto emitted = emit_counters_from_state(agg.state(), plan, sink);
        !emitted)
        co_return emitted.error();
    co_return *stats;
}

// Rank-local counter aggregation for distributed runs: aggregate this view's
// (shard of) files in memory and serialize the groups into an opaque partial
// buffer. The transport (MPI etc.) lives in the caller; only bytes cross ranks.
coro::CoroTask<dstd::Result<dstd::String>> run_aggregate_partial(
    const ViewPlan& plan) {
    // Index-only fast path: the EVENT-only tier answers without reading traces
    // (a sharded reader merges straight from indexes). Everything else scans;
    // both emit the same mergeable AggState wire partial.
    const bool has_occupancy =
        std::any_of(plan.agg.begin(), plan.agg.end(),
                    [](const AggSpec& s) { return is_occupancy_op(s.op); });
    if (plan.phase != Phase::Counters && !plan.auto_numeric_metrics &&
        !has_occupancy) {
        dataframe::AggStatePtr served;
        const auto from_partials = co_await partials_collect(plan, served);
        if (!from_partials.has_value()) co_return from_partials.error();
        if (*from_partials) co_return encode_agg_partial(*served);
    }
    auto state = co_await build_engine_agg_state(plan);
    if (!state) co_return state.error();
    co_return encode_agg_partial(**state);
}

namespace {

struct PartialsMerge {
    ViewPlan plan;
    // Null when no partial holds a group.
    dataframe::AggStatePtr state;
};

// The plan with its schema and bucket origin resolved, and the merged partials.
dstd::Result<PartialsMerge> open_merge(
    const ViewPlan& plan, dstd::Span<const dstd::StringView> partials) {
    if (auto resolved = resolve_record_schema(plan); !resolved)
        return resolved.error();
    auto origin = resolve_bucket_origin(plan);
    if (!origin) return origin.error();
    ensure_schema(*origin);
    auto decoded = decode_partials(partials);
    if (!decoded) return decoded.error();
    return PartialsMerge{std::move(*origin), std::move(*decoded)};
}

}  // namespace

// Merge partials and emit each combined group as a ph=2 counter event.
dstd::Result<ExportStats> merge_counters_partials(
    const ViewPlan& plan, dstd::Span<const dstd::StringView> partials,
    ExportSink& sink) {
    auto merge = open_merge(plan, partials);
    if (!merge) return merge.error();
    auto& [p, state] = *merge;
    ExportStats st;
    if (state) {
        if (auto emitted = emit_counters_from_state(*state, p, sink); !emitted)
            return emitted.error();
        st.events_matched =
            static_cast<std::uint64_t>(dataframe::agg_group_count(*state));
    }
    return st;
}

// Merge partials into a materialized DataFrame (distributed collect()).
dstd::Result<dataframe::DataFrame> merge_partials_to_table(
    const ViewPlan& plan, dstd::Span<const dstd::StringView> partials) {
    auto merge = open_merge(plan, partials);
    if (!merge) return merge.error();
    auto& [p, state] = *merge;
    if (!state) {
        auto empty = empty_engine_state(p);
        if (!empty) return empty.error();
        state = std::move(*empty);
    }
    return finalize_scan_result(*state, p).get();
}

}  // namespace dftracer::utils::trace::views::detail
