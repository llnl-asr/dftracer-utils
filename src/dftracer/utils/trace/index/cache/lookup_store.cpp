// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/common/versions.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/pattern_engine.h>
#include <dftracer/utils/duql/syntax/tree.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/cache/lookup_store.h>
#include <dftracer/utils/trace/index/cache/plan_inputs.h>
#include <dftracer/utils/trace/index/cache/rollup_store.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/views/view_plan.h>

#include <algorithm>
#include <system_error>

namespace dftracer::utils::trace::index::cache {

namespace {

constexpr dstd::StringView VALUE_KEY = "\x01";
// The size of an entry counts the signature that names it.
constexpr std::uint64_t SIG_BYTES = 8;

}  // namespace

dstd::Path lookup_cache_path(const trace::views::detail::ViewPlan& plan) {
    // A pin selects other rows at the same file stat, which a key cannot see.
    if (trace::views::detail::has_pin(plan)) return {};
    const dstd::Path dir = cache_dir(plan);
    return dir.empty() ? dir : trace::index::lookups_dir(dir);
}

dstd::Optional<std::uint64_t> lookup_signature(
    const trace::views::detail::ViewPlan& plan, dstd::StringView side_text) {
    if (!plan.record_schema)
        dstd::fatal(
            "lookup signature: the plan's record schema is not resolved");
    dstd::String sig;
    auto add = [&](dstd::StringView s) {
        sig.append(s);
        sig.push_back('\0');
    };
    add(side_text);
    add(DFTRACER_UTILS_DUQL_VERSION_STRING);
    add(duql::TEXT_RULES);
    // The stored rows are in the order of the files and their lines.
    add("rows=in order");
    add(dstd::to_string(plan.record_schema->params_hash()));
    PlanSnapshots snaps;
    for (const auto& f : plan.files) {
        const auto opened = snaps.open(f);
        if (!opened.has_value() || *opened == nullptr) return dstd::nullopt;
        const trace::index::Snapshot& snapshot = **opened;
        const dstd::String logical = fileio::get_logical_path(f.file_path);
        common::InputFileStat now;
        dftracer::utils::common::stat_input(f.file_path, now);
        const SourceStat now_stat{static_cast<std::uint64_t>(now.mtime_ns),
                                  now.size};
        if (snapshot.freshness(logical, now_stat) !=
            trace::index::Freshness::Current)
            return dstd::nullopt;
        const auto found = snapshot.file(logical);
        if (!found) return dstd::nullopt;
        const auto& file = *found;
        if (!file) return dstd::nullopt;
        const auto hash = trace::index::file_hash(snapshot, *file);
        if (!hash) return dstd::nullopt;
        add(logical);
        add(dstd::to_string(*hash));
        add(dstd::to_string(file->stat().mtime));
        add(dstd::to_string(file->stat().size));
    }
    return dftracer::utils::dstd::hash::xxh3_64(sig);
}

dstd::SharedPtr<CacheStore> open_lookup_db(dstd::PathView path,
                                           CacheStore::Mode mode) {
    return CacheStore::open(path, mode);
}

dstd::Result<dstd::Optional<dstd::String>> read_lookup(CacheStore& db,
                                                       std::uint64_t sig) {
    auto value = db.get(sig, VALUE_KEY);
    if (!value) return value;
    if (*value) {
        auto touched = db.touch(sig);
        if (!touched) return touched.error();
    }
    return value;
}

dstd::Result<bool> lookup_exists(const CacheStore& db, std::uint64_t sig) {
    auto value = db.get(sig, VALUE_KEY);
    if (!value) return value.error();
    return value->has_value();
}

dstd::Result<void> persist_lookup(CacheStore& db, std::uint64_t sig,
                                  dstd::StringView value) {
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> entries;
    entries.emplace_back(VALUE_KEY, value);
    return db.put(sig, entries,
                  2 * (1 + SIG_BYTES) + value.size() + USAGE_BYTES);
}

}  // namespace dftracer::utils::trace::index::cache
