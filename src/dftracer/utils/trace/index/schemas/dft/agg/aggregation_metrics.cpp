// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_metrics.h>

#include <cmath>

namespace dftracer::utils::trace::index::schemas::dft::agg {

void MetricStats::merge_from(const MetricStats& other) {
    stat.merge(other.stat);
    if (other.sketch) {
        if (!sketch) sketch = dstd::make_unique<DDSketch>(sketch_accuracy);
        sketch->merge(*other.sketch);
    }
}

double MetricStats::stddev() const {
    if (stat.n < 2 || !(stat.cm2 > 0.0)) return 0.0;
    return std::sqrt(stat.cm2 / (static_cast<double>(stat.n) - 1.0));
}

double MetricStats::skewness() const { return stat.skewness(); }

double MetricStats::kurtosis() const { return stat.kurtosis(); }

}  // namespace dftracer::utils::trace::index::schemas::dft::agg
