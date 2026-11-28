// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_PLAN_FILE_INDEX_DATA_H
#define DFTRACER_UTILS_TRACE_INDEX_PLAN_FILE_INDEX_DATA_H

#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/extensions/kinds/payloads.h>
#include <dftracer/utils/trace/index/extensions/scalable_bloom_filter.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/store/file.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::index::plan {

using trace::index::store::IndexExtension;

/// One granule's value counts; the map is decompressed on first use.
struct GranuleCounts {
    std::uint64_t observed = 0;
    dstd::Vector<std::uint8_t> compressed;
    mutable dstd::Optional<dstd::StringViewMap<std::uint64_t>> values;

    const dstd::StringViewMap<std::uint64_t>* get() const;
};

/// Whether a dftracer path is a field every record carries at its top level
/// (pid, tid, ts, dur, ph, id, or below one), which the catalog leaves out.
bool unrecorded(dstd::StringView path);

/// One file's index data for pruning, shared by the Conditions built for one
/// query. Each kind's data for a path is read the first time a leaf needs it,
/// and only when that kind is current for the file.
struct FileIndexData {
    /// Borrowed; both outlive the FileIndexData.
    const trace::index::Snapshot* snapshot = nullptr;
    const trace::index::FileRef* file = nullptr;
    /// The file was indexed by path, so no field is a dftracer fixed field.
    bool by_path = false;
    std::uint64_t total_chunks = 0;
    dstd::Set<std::uint64_t> all_chunks;
    /// Lines per chunk from the member table: a chunk whose lines are not all
    /// observed records holds records the kinds never saw.
    dstd::HashMap<std::uint64_t, std::uint64_t> chunk_lines;
    /// The first index read error, or corrupt evidence, met while answering.
    /// A failed read finds no evidence, which only keeps more chunks, so the
    /// caller of the Conditions reads this after it evaluates them.
    dstd::Optional<dstd::Error> error;

    /// Keeps `e` as @ref error unless an earlier one is held.
    void fail(dstd::Error e) {
        if (!error) error = std::move(e);
    }

    using Zones =
        dstd::HashMap<std::uint64_t, trace::index::extensions::kinds::Zone>;
    using Counts = dstd::HashMap<std::uint64_t, GranuleCounts>;
    using Blooms = dstd::HashMap<std::uint64_t,
                                 trace::index::extensions::ScalableBloomFilter>;

    /// Whether `path` is a dftracer fixed dimension, built from the record's
    /// top-level field.
    bool fixed_field(dstd::StringView path) const;
    /// The name the evidence answering a query on `path` is stored under, or
    /// nullopt when no evidence answers it: `args.<k>` reads the args key
    /// `k` unless `k` is a fixed dimension, and a bare dftracer path that a
    /// record may hold at its top level, where the evaluator looks first
    /// and the args evidence does not, has none. The accessors below take
    /// query paths and map them through this.
    const dstd::Optional<dstd::String>& evidence_name(dstd::StringView path);

    const Zones& zones(dstd::StringView path);
    const Counts& counts(dstd::StringView path);
    const Blooms& blooms(dstd::StringView path);
    using Catalog =
        dstd::Vector<dstd::Pair<dstd::String, trace::index::store::PathStat>>;
    /// The file's path catalog; empty when it is not current.
    const Catalog& catalog();

    /// Whether `path` may hold strings, so a number literal on it is also
    /// probed by its text. True when the catalog does not say.
    bool may_hold_strings(dstd::StringView path);

    /// The type of the column `path` is in the file's catalog (an integer
    /// path is Int64, one with unsigned values above int64 Uint64), or
    /// Unknown when the catalog does not say or the values have several types.
    dataframe::TypeId path_type(dstd::StringView path);

    /// The file-level bloom of `path`; nullptr when there is none.
    const trace::index::extensions::ScalableBloomFilter* file_bloom(
        dstd::StringView path);

    /// Chunks holding the value of canonical hash `value_hash` (see
    /// @ref dstd::hash::value_hash_int64) of `path` per its postings; empty
    /// when the postings name none.
    const dstd::Set<std::uint64_t>& posting_chunks(dstd::StringView path,
                                                   std::uint64_t value_hash);
    /// Whether the file holds that value of `path` per its postings; nullopt
    /// when the file has no postings for the path, or postings of another
    /// hash version.
    dstd::Optional<bool> posting_contains(dstd::StringView path,
                                          std::uint64_t value_hash);

   private:
    bool current(IndexExtension ext);

    /// The granules of the evidence of `ext` for `path`, decoded by
    /// `fill(out, granule, bytes)` into the entry of `cache`. A failed read
    /// leaves the entry empty and is kept as @ref error.
    template <class Cache, class Fill>
    const auto& evidence(Cache& cache, dstd::StringView path,
                         IndexExtension ext, Fill fill);

    dstd::HashMap<std::uint16_t, bool> current_;
    dstd::Optional<Catalog> catalog_;
    dstd::StringViewMap<dstd::Optional<dstd::String>> evidence_names_;
    dstd::StringViewMap<Zones> zones_;
    dstd::StringViewMap<Counts> counts_;
    dstd::StringViewMap<Blooms> blooms_;
    dstd::StringViewMap<
        dstd::Optional<trace::index::extensions::ScalableBloomFilter>>
        file_blooms_;
    dstd::StringViewMap<dstd::Set<std::uint64_t>> posting_chunks_;
    dstd::StringViewMap<bool> posting_membership_;
    dstd::StringViewMap<bool> has_postings_;
};

}  // namespace dftracer::utils::trace::index::plan

#endif  // DFTRACER_UTILS_TRACE_INDEX_PLAN_FILE_INDEX_DATA_H
