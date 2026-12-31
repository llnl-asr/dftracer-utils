// SPDX-License-Identifier: MIT
#include <dftracer/utils/trace/index/event_cost.h>

namespace dftracer::utils::trace::index::event_cost {

std::atomic<std::uint64_t> g_bloom_levels{0};
std::atomic<std::uint64_t> g_counts_maps{0};
std::atomic<std::uint64_t> g_charge_peak{0};
std::atomic<std::uint64_t> g_build_intern_bytes{0};
std::atomic<std::uint64_t> g_agg_table_bytes{0};

}  // namespace dftracer::utils::trace::index::event_cost
