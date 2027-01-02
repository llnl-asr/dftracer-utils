// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_VIEW_SCANNER_UTILITY_H
#define DFTRACER_UTILS_TRACE_VIEWS_VIEW_SCANNER_UTILITY_H

#include <dftracer/utils/common/config.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/intern_cache.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <dftracer/utils/trace/views/view_definition.h>
#include <dftracer/utils/trace/views/view_plan.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::trace::views {

/// Whether @p query keeps @p event, as the scan decides it.
bool query_matches(json::Value& event, const duql::Query& query,
                   const duql::FieldRules& rules);

/// The paths, each with its type, of the first data events of the units that
/// one worker reads, for an answer with no rows.
class PathNotes {
   public:
    /// `row_seen`, one of all workers, ends the noting once an event is a row
    /// of the answer. Null for a scan that several answers share, where no
    /// event tells that each of them has a row.
    PathNotes(const ViewDefinition& view, std::atomic<bool>* row_seen)
        : view_(&view), row_seen_(row_seen) {}

    /// Notes the next events under the file of a unit.
    void start_unit(dstd::StringView file,
                    const dftracer::utils::store::SourceStat& revision);
    bool is_open() const {
        return left_ > 0 &&
               !(row_seen_ && row_seen_->load(std::memory_order_relaxed));
    }
    bool is_shared() const { return row_seen_ == nullptr; }

    /// Takes a data event that the scan has parsed; metadata is passed over.
    /// `plain` is whether its line holds no backslash.
    void read(json::Value& event, bool plain);
    /// Ends the noting of a scan for one answer: it gave a data event to its
    /// folds.
    void end_at_row() {
        if (row_seen_ && !row_seen_->load(std::memory_order_relaxed))
            row_seen_->store(true, std::memory_order_relaxed);
    }
    /// Adds the notes to `into`, by file.
    void add_to(detail::ScannedCatalogs& into) const;

   private:
    // What a decode needs, cleared often since it holds values too.
    struct Scratch {
        dftracer::utils::dstd::StringIntern intern;
        detail::FoldEventBuffer events;
        detail::DecodeHints hints;
    };

    const ViewDefinition* view_;
    std::atomic<bool>* row_seen_;
    std::size_t left_ = 0;
    std::size_t path_count_ = 0;
    dstd::StringView file_;
    dftracer::utils::store::SourceStat revision_;
    detail::ScannedCatalogs files_;
    dstd::UniquePtr<Scratch> scratch_;
};
dstd::Result<void> check_lookups(const duql::Query& query);

struct ViewScannerInput {
    dstd::Path file_path;
    dstd::Path index_path;
    std::size_t checkpoint_size = dftracer::utils::trace::index::gzip::
        CheckpointIndexer::DEFAULT_CHECKPOINT_SIZE;
    std::size_t start_byte = 0;
    std::size_t end_byte = 0;
    std::uint64_t checkpoint_idx = 0;
    /// ScanUnit::seq, for UnfitValues.
    std::size_t unit_seq = 0;
    /// Reads through this indexer when set. Tasks over one file share it, so
    /// its member table loads once.
    dstd::SharedPtr<dftracer::utils::trace::index::gzip::CheckpointIndexer>
        indexer;
    std::size_t batch_size = 4 * 1024 * 1024;  // IO buffer size
    ViewDefinition view;
    dstd::Optional<duql::Query> query;

    /// Fold mode: when set, the scanner parses each matching event once and
    /// emits an owned interned FoldEvent (in ViewScannerBatch::fold_events)
    /// instead of a string_view, so the fold consumer does not re-parse. The
    /// intern table is shared across workers for consistent ids.
    dftracer::utils::dstd::StringIntern* fold_intern = nullptr;
    /// Where fold mode decodes events. The caller keeps one per worker across
    /// units so its slots keep their capacity; null uses a buffer private to
    /// the scan. The events a batch exposes live here until the generator is
    /// resumed.
    detail::FoldEventBuffer* fold_buffer = nullptr;
    /// A cache in front of `fold_intern` that the caller keeps per worker, so
    /// it stays warm across units. Null makes one for the scan.
    dftracer::utils::dstd::InternCache* fold_cache = nullptr;
    bool fold_needs_args = false;
    /// Top-level fields (type, ph, ...) to capture raw into each FoldEvent's
    /// args, for schemaless Field group keys the POD does not natively carry.
    /// Non-owning; the pointee outlives the scan. Null = capture nothing.
    const dstd::Vector<dstd::String>* fold_extra_fields = nullptr;
    /// In fold mode, also keep each matching event's raw line in `events` (for
    /// a raw fold that parses it itself). Ignored when fold_intern is null -
    /// the non-fold scan already yields raw lines in `events`.
    bool fold_keep_raw = false;
    /// In fold mode, enumerate every scalar leaf of each event into
    /// FoldEvent::schema_leaves for schemaless column discovery (the index
    /// build). Ignored when fold_intern is null.
    bool fold_capture_schema = false;
    /// With fold_capture_schema, leave the values at `never_index` paths out
    /// of the decoded events; set only when no fold reads them.
    bool fold_skip_never_indexed = false;
    /// When set, without fold_capture_schema, the scan notes its events here,
    /// except a line of a shared scan that it gives raw: the fold that parses
    /// it notes that one. The caller keeps it.
    PathNotes* notes = nullptr;

    ViewScannerInput& with_file_path(dstd::Path path);
    ViewScannerInput& with_index_path(dstd::Path path);
    ViewScannerInput& with_checkpoint_size(std::size_t sz);
    ViewScannerInput& with_byte_range(std::size_t start, std::size_t end);
    ViewScannerInput& with_checkpoint_idx(std::uint64_t idx);
    ViewScannerInput& with_batch_size(std::size_t sz);
    ViewScannerInput& with_view(const ViewDefinition& v);
};

struct ExportStats;
struct ViewScannerBatch;

/// The values of built-in fields that a scan read as null since they do not fit
/// the field, for one warning at its end.
struct UnfitValues {
    std::uint64_t count = 0;
    /// Where the first one is: ScanUnit::seq, the line in the unit from 1, and
    /// the field.
    std::size_t unit = 0;
    std::uint64_t line = 0;
    duql::BuiltinField field = duql::BuiltinField::None;

    /// Counts `fields`, a set of duql::field_bit(), of one line.
    void add(std::uint16_t fields, std::size_t in_unit, std::uint64_t at_line);
    void merge(const UnfitValues& o);
    /// Logs one warning if there are any. `at_line` is the line of the first
    /// one in `file`, 0 when nobody knows it.
    void warn(dstd::PathView file, std::uint64_t at_line) const;
};

/// One worker's share of a scan's counts.
struct ScanCounts {
    std::uint64_t events_matched = 0;
    std::uint64_t events_scanned = 0;
    std::uint64_t lines_invalid = 0;
    std::uint64_t values_unconverted = 0;
    UnfitValues unfit;

    void add(const ViewScannerBatch& b);
    void add_to(ExportStats& st) const;
};

struct ViewScannerBatch {
    /// Event lines. In stream mode these are string_view into the
    /// decompressed chunk (zero copy, valid until next generator resume).
    /// Metadata events use owned strings stored in owned_events.
    dstd::Vector<dstd::StringView> events;
    /// Owned storage for metadata events that outlive their source chunk.
    /// Uses deque so push_back doesn't invalidate string_view refs.
    dstd::Deque<dstd::String> owned_events;
    /// Fold mode (ViewScannerInput::fold_intern set): each matching event
    /// parsed once into an owned FoldEvent, so `events` stays empty. Borrowed
    /// from the scan's buffer; valid until the next generator resume.
    dstd::Span<const detail::FoldEvent> fold_events;
    std::uint64_t events_matched = 0;
    std::uint64_t events_scanned = 0;
    std::uint64_t lines_invalid = 0;
    std::uint64_t values_unconverted = 0;
    UnfitValues unfit;
};

inline void ScanCounts::add(const ViewScannerBatch& b) {
    events_matched += b.events_matched;
    events_scanned += b.events_scanned;
    lines_invalid += b.lines_invalid;
    values_unconverted += b.values_unconverted;
    if (b.unfit.count) unfit.merge(b.unfit);
}

struct ViewScannerUtility {
    /// The batches of one unit. A failed read, or a lookup that failed on a
    /// record, is a last error result, after which the generator ends.
    coro::AsyncGenerator<dstd::Result<ViewScannerBatch>> operator()(
        const ViewScannerInput& input);
};

}  // namespace dftracer::utils::trace::views

#endif  // DFTRACER_UTILS_TRACE_VIEWS_VIEW_SCANNER_UTILITY_H
