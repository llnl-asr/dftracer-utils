// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/file_index_data.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/chunk_columns.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/system_metrics.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/schema.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_system_collect.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <utility>

namespace dftracer::utils::trace::views::detail {

namespace {

using trace::index::plan::StoredZero;

constexpr dstd::StringView SYS_CATEGORY = "sys";

// The args that mark a record as an already aggregated counter, which the
// counters of an index records read do not take a second time.
bool is_preagg_count(dstd::StringView path) {
    return path == "count" || path == "dftu_cnt" || path == "dft_cnt";
}

// The two hash args a counter group does not keep as metrics.
bool is_hash_arg(dstd::StringView path) {
    return path == "hhash" || path == "fhash";
}

// The plan's time_bucket and group_by do not apply here, as the counters keep
// their own (host, name, time_bucket) grain.

// One index root the plan reads: its snapshot and the plan files it holds.
struct Root {
    trace::index::Snapshot snapshot;
    std::uint64_t params_hash = 0;
    dstd::Vector<const ViewFile*> files;
};

// Each root the plan names with the plan files it holds, in the order the
// plan names them, or nothing with the reason in `why`. A root serves the
// files of every dir that shares it, so the plan may cover only some of them;
// each plan file needs current aggregation data. All roots need one interval,
// as the counters keep their time bucket in it.
dstd::Optional<dstd::Vector<Root>> covering_roots(const ViewPlan& plan,
                                                  std::uint64_t& interval_us,
                                                  dstd::String& why) {
    const auto past_pin = is_past_pin(plan);
    if (plan.files.empty() || !past_pin.has_value() || *past_pin) {
        why = "no files, or an index past the view's pin";
        return dstd::nullopt;
    }
    dstd::Vector<Root> roots;
    dstd::Map<dstd::Path, std::size_t> at;
    bool seen_interval = false;
    for (const auto& f : plan.files) {
        if (f.index_path.empty()) {
            why = "a file with no index";
            return dstd::nullopt;
        }
        auto it = at.find(f.index_path);
        if (it == at.end()) {
            // An index that cannot be read has no covering columns.
            auto snapshot = snapshot_of(plan, f.index_path);
            if (!snapshot) {
                why = "an unreadable index";
                return dstd::nullopt;
            }
            const auto config =
                trace::index::schemas::dft::agg::tier::read_config(*snapshot);
            if (!config || !*config) {
                why = "an index with no aggregation config";
                return dstd::nullopt;
            }
            const std::uint64_t interval = (*config)->time_interval_us;
            if (seen_interval && interval != interval_us) {
                why = "indexes with other aggregation intervals";
                return dstd::nullopt;
            }
            seen_interval = true;
            interval_us = interval;
            roots.push_back({std::move(*snapshot), (*config)->params_hash, {}});
            it = at.emplace(f.index_path, roots.size() - 1).first;
        }
        Root& root = roots[it->second];
        const auto found =
            root.snapshot.file(fileio::get_logical_path(f.file_path));
        if (!found || !*found) {
            why = found ? dstd::String("a file missing from its index")
                        : dstd::String(found.error().message());
            return dstd::nullopt;
        }
        const auto& file = *found;
        if (root.snapshot.extension(
                *file, trace::index::store::IndexExtension::Agg,
                root.params_hash) != trace::index::Freshness::Current) {
            why = "a file whose aggregation data is stale";
            return dstd::nullopt;
        }
        trace::index::plan::FileIndexData data;
        const auto bound =
            trace::index::plan::bind_file(data, root.snapshot, *file);
        using duql::BuiltinField;
        const bool is_held =
            bound.has_value() && *bound &&
            data.holds_builtin(BuiltinField::Ph) &&
            data.holds_builtin(BuiltinField::Cat) &&
            data.stored_zero(BuiltinField::Name) != StoredZero::Unknown &&
            data.stored_zero(BuiltinField::Hhash) != StoredZero::Unknown &&
            data.stored_zero(BuiltinField::Ts) == StoredZero::Value;
        if (!is_held || data.error) {
            why = "an index that does not hold the fields as a scan reads them";
            return dstd::nullopt;
        }
        root.files.push_back(&f);
    }
    return roots;
}

struct GroupKey {
    std::uint16_t shard = 0;
    dstd::String host;
    dstd::String name;
    std::uint64_t time_bucket = 0;
};

bool operator<(const GroupKey& a, const GroupKey& b) {
    if (a.shard != b.shard) return a.shard < b.shard;
    if (a.host != b.host) return a.host < b.host;
    if (a.name != b.name) return a.name < b.name;
    return a.time_bucket < b.time_bucket;
}

struct GroupKeyLess {
    bool operator()(const GroupKey& a, const GroupKey& b) const {
        return a < b;
    }
};

using Groups =
    dstd::Map<GroupKey,
              trace::index::schemas::dft::agg::SystemAggregationMetrics,
              GroupKeyLess>;

bool holds_row(const trace::index::schemas::dft::agg::ChunkColumn& column,
               std::uint64_t row) {
    return std::binary_search(column.rows.begin(), column.rows.end(), row);
}

double value_of(const trace::index::schemas::dft::agg::ChunkColumn& column,
                std::size_t at) {
    switch (column.kind) {
        case trace::index::schemas::dft::agg::ColumnKind::Int64:
            return static_cast<double>(column.int64_at(at));
        case trace::index::schemas::dft::agg::ColumnKind::Uint64:
            return static_cast<double>(column.uint64_at(at));
        case trace::index::schemas::dft::agg::ColumnKind::Double:
            return column.double_at(at);
    }
    return 0.0;
}

// end() when the column does not hold the row.
std::size_t row_index(
    const trace::index::schemas::dft::agg::ChunkColumn& column,
    std::uint64_t row) {
    const auto it =
        std::lower_bound(column.rows.begin(), column.rows.end(), row);
    if (it == column.rows.end() || *it != row) return column.bits.size();
    return static_cast<std::size_t>(it - column.rows.begin());
}

// Fills `out` with the group of a sys counter row, false for any other row.
bool counter_group(
    const trace::index::schemas::dft::agg::ChunkColumns& block, std::uint64_t r,
    const trace::index::schemas::dft::agg::AggregationConfig& cfg,
    GroupKey& out,
    trace::index::schemas::dft::agg::SystemAggregationMetrics& out_metrics) {
    if (block.phase[r] !=
        static_cast<std::uint8_t>(trace::RecordPhase::Counter))
        return false;
    const dstd::String& cat = block.texts[block.cat[r]];
    if (dstd::StringView(cat) != SYS_CATEGORY) return false;
    for (const trace::index::schemas::dft::agg::ChunkColumn& column :
         block.columns) {
        if (holds_row(column, r) && is_preagg_count(block.texts[column.path]))
            return false;
    }
    const dstd::String& host = block.texts[block.host[r]];
    const dstd::String& name = block.texts[block.name[r]];
    const std::uint64_t bucket =
        trace::index::schemas::dft::agg::compute_time_bucket(block.ts[r], cfg);
    out.host = host;
    out.name = name;
    out.time_bucket = bucket;
    out.shard = trace::index::schemas::dft::agg::system_shard(host, name);
    out_metrics.count += 1;
    out_metrics.update_timestamp(block.ts[r]);
    for (const trace::index::schemas::dft::agg::ChunkColumn& column :
         block.columns) {
        const std::size_t at = row_index(column, r);
        if (at == column.bits.size()) continue;
        const dstd::StringView path = block.texts[column.path];
        if (is_hash_arg(path)) continue;
        out_metrics.update_metric(path, value_of(column, at));
    }
    return true;
}

// One row per group whose shard lies in [begin, end), a column per metric name
// (the sorted union) and NaN where a group lacks one.
dataframe::DataFrame build_counters_frame(const Groups& groups, int shard_begin,
                                          int shard_end) {
    const std::int64_t begin = shard_begin;
    const std::int64_t end =
        shard_end <= 0 ? trace::index::schemas::dft::agg::AGG_KEY_NUM_SHARDS
                       : shard_end;
    const auto kept = [&](const GroupKey& key) {
        return static_cast<std::int64_t>(key.shard) >= begin &&
               static_cast<std::int64_t>(key.shard) < end;
    };
    dstd::Set<dstd::String> name_set;
    for (const auto& [key, metrics] : groups) {
        if (!kept(key)) continue;
        if (metrics.metrics)
            for (const auto& [n, _] : *metrics.metrics) name_set.insert(n);
    }
    dstd::Vector<dstd::String> metric_names(name_set.begin(), name_set.end());

    // Per-metric means, so the value columns stay Float64.
    dstd::Vector<dstd::String> hosts, names;
    dstd::Vector<double> time_bucket, ts, te, count;
    dstd::Vector<dstd::Vector<double>> metric_vals(metric_names.size());
    for (const auto& [key, metrics] : groups) {
        if (!kept(key)) continue;
        hosts.push_back(key.host);
        names.push_back(key.name);
        time_bucket.push_back(static_cast<double>(key.time_bucket));
        ts.push_back(static_cast<double>(metrics.ts));
        te.push_back(static_cast<double>(metrics.te));
        count.push_back(static_cast<double>(metrics.count));
        for (std::size_t i = 0; i < metric_names.size(); ++i) {
            double v = std::numeric_limits<double>::quiet_NaN();
            if (metrics.metrics) {
                const auto it = metrics.metrics->find(metric_names[i]);
                if (it != metrics.metrics->end()) v = it->second.mean();
            }
            metric_vals[i].push_back(v);
        }
    }

    dataframe::DataFrame b;
    auto add_str = [&](dstd::StringView nm, dstd::Span<const dstd::String> v) {
        dstd::Vector<dstd::StringView> views;
        views.reserve(v.size());
        for (const auto& s : v) views.emplace_back(s);
        b.names.emplace_back(nm);
        b.columns.push_back(dataframe::Series::strings(views));
    };
    auto add_f64 = [&](dstd::StringView nm, dstd::Span<const double> v) {
        b.names.emplace_back(nm);
        b.columns.push_back(dataframe::Series::flat_f64(
            v.data(), static_cast<std::int64_t>(v.size())));
    };
    add_str("host_hash", hosts);
    add_str("name", names);
    add_f64("time_bucket", time_bucket);
    add_f64("ts", ts);
    add_f64("te", te);
    add_f64("count", count);
    for (std::size_t i = 0; i < metric_names.size(); ++i)
        add_f64(metric_names[i], metric_vals[i]);
    return b;
}

}  // namespace

dstd::Result<bool> system_collect(const ViewPlan& plan,
                                  dataframe::DataFrame& out_table,
                                  int shard_begin, int shard_end,
                                  const ProgressFn*, dstd::String* why_out) {
    std::uint64_t interval_us = 0;
    dstd::String why;
    const auto roots = covering_roots(plan, interval_us, why);
    if (!roots) {
        if (why_out) *why_out = std::move(why);
        return false;
    }
    if (shard_end <= 0)
        shard_end = trace::index::schemas::dft::agg::AGG_KEY_NUM_SHARDS;
    trace::index::schemas::dft::agg::AggregationConfig cfg;
    cfg.time_interval_us = interval_us;

    Groups groups;
    for (const Root& root : *roots) {
        for (const ViewFile* f : root.files) {
            const auto found =
                root.snapshot.file(fileio::get_logical_path(f->file_path));
            if (!found || !*found) {
                if (why_out)
                    *why_out = found ? dstd::String(
                                           "a file missing from its "
                                           "index")
                                     : dstd::String(found.error().message());
                return false;
            }
            const auto& file = *found;
            const auto walked = trace::index::for_each_agg_chunk_columns(
                root.snapshot, *file,
                [&](std::uint64_t,
                    const trace::index::schemas::dft::agg::ChunkColumns&
                        block) {
                    for (std::uint64_t r = 0; r < block.rows; ++r) {
                        GroupKey key;
                        trace::index::schemas::dft::agg::
                            SystemAggregationMetrics metrics;
                        if (!counter_group(block, r, cfg, key, metrics))
                            continue;
                        auto it = groups.find(key);
                        if (it == groups.end())
                            it =
                                groups
                                    .emplace(std::move(key), std::move(metrics))
                                    .first;
                        else
                            it->second.merge_from(metrics);
                    }
                    return true;
                });
            if (!walked) return walked.error();
        }
    }

    out_table = build_counters_frame(groups, shard_begin, shard_end);
    return true;
}

}  // namespace dftracer::utils::trace::views::detail
