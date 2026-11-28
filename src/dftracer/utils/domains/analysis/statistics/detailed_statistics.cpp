// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/analysis/statistics/detailed_statistics.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/internal/utils.h>

#include <cmath>
#include <cstdint>

namespace dftracer::utils::domains::analysis::statistics {

// --- DistributionStats ---

void DistributionStats::update(double value) {
    histogram.add(static_cast<std::uint64_t>(value));
    sketch.add(value);
    sum += value;
    sum_sq += value * value;
}

void DistributionStats::merge(const DistributionStats& other) {
    histogram.merge(other.histogram);
    sketch.merge(other.sketch);
    sum += other.sum;
    sum_sq += other.sum_sq;
}

std::uint64_t DistributionStats::count() const {
    return histogram.total_count();
}

double DistributionStats::mean() const {
    if (count() == 0) return 0.0;
    return sum / static_cast<double>(count());
}

double DistributionStats::stddev() const {
    auto n = count();
    if (n < 2) return 0.0;
    double dn = static_cast<double>(n);
    double m = mean();
    double variance = (sum_sq - dn * m * m) / (dn - 1.0);
    return variance > 0.0 ? std::sqrt(variance) : 0.0;
}

// --- IOEventMetrics ---

void IOEventMetrics::merge(const IOEventMetrics& other) {
    duration.merge(other.duration);
    size.merge(other.size);
    bandwidth.merge(other.bandwidth);
    offset.merge(other.offset);
}

// --- DetailedStatistics ---

void DetailedStatistics::merge(const DetailedStatistics& other) {
    duration.merge(other.duration);

    trace::internal::merge_entries(grouped_duration, other.grouped_duration);
    trace::internal::merge_entries(grouped_io, other.grouped_io);

    for (const auto& [key, cat] : other.group_key_category) {
        group_key_category.emplace(key, cat);
    }

    events_scanned += other.events_scanned;
    chunks_scanned += other.chunks_scanned;
    chunks_skipped += other.chunks_skipped;
}

namespace {
struct Percentile {
    const char* key;
    double q;
};

constexpr Percentile PERCENTILES[] = {
    {"p10", 0.1}, {"p25", 0.25}, {"p50", 0.5}, {"p75", 0.75},
    {"p90", 0.9}, {"p95", 0.95}, {"p99", 0.99}};

void write_distribution_json(dstd::String& ss, const DistributionStats& dist) {
    ss += "{\"count\":";
    trace::internal::append_value(ss, dist.count());
    ss += ",\"sum\":";
    trace::internal::append_value(ss, dist.sum);
    ss += ",\"mean\":";
    trace::internal::append_value(ss, dist.mean());
    ss += ",\"stddev\":";
    trace::internal::append_value(ss, dist.stddev());

    if (dist.count() > 0 && !dist.sketch.empty()) {
        ss += ",\"min\":";
        trace::internal::append_value(ss, dist.sketch.min());
        ss += ",\"max\":";
        trace::internal::append_value(ss, dist.sketch.max());
        ss += ",\"percentiles\":{";
        dstd::fmt_append_join<",">(
            ss, PERCENTILES, [&dist](dstd::String& o, const Percentile& p) {
                o += '"';
                o += p.key;
                o += "\":";
                trace::internal::append_value(o, dist.sketch.quantile(p.q));
            });
        ss += '}';
    }

    ss += ",\"histogram\":";
    trace::internal::append_value(ss, dist.histogram.to_json_detailed());
    ss += '}';
}

void write_io_metrics_json(dstd::String& ss, const IOEventMetrics& io) {
    ss += "{\"duration\":";
    write_distribution_json(ss, io.duration);
    ss += ",\"size\":";
    write_distribution_json(ss, io.size);
    if (io.bandwidth.count() > 0) {
        ss += ",\"bandwidth\":";
        write_distribution_json(ss, io.bandwidth);
    }
    if (io.offset.count() > 0) {
        ss += ",\"offset\":";
        write_distribution_json(ss, io.offset);
    }
    ss += '}';
}

template <class Groups, class Write>
void write_grouped_json(dstd::String& ss, dstd::StringView name,
                        const Groups& groups, Write write) {
    if (groups.empty()) return;
    ss += ",\"";
    ss += name;
    ss += "\":{";
    dstd::fmt_append_join<",">(ss, groups,
                               [&write](dstd::String& o, const auto& kv) {
                                   o += '"';
                                   trace::internal::append_value(o, kv.first);
                                   o += "\":";
                                   write(o, kv.second);
                               });
    ss += '}';
}
}  // namespace

dstd::String DetailedStatistics::to_json() const {
    dstd::String ss;
    ss += '{';

    ss += "\"events_scanned\":";
    trace::internal::append_value(ss, events_scanned);
    ss += ",\"chunks_scanned\":";
    trace::internal::append_value(ss, chunks_scanned);
    ss += ",\"chunks_skipped\":";
    trace::internal::append_value(ss, chunks_skipped);

    ss += ",\"duration\":";
    write_distribution_json(ss, duration);

    write_grouped_json(ss, "grouped_duration", grouped_duration,
                       write_distribution_json);
    write_grouped_json(ss, "grouped_io", grouped_io, write_io_metrics_json);

    ss += '}';
    return ss;
}

}  // namespace dftracer::utils::domains::analysis::statistics
