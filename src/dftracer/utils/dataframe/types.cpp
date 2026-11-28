// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/cached_state.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>

#include <mutex>

namespace dftracer::utils::dataframe {

namespace {

struct Tables {
    dstd::Deque<dstd::String> names{dstd::String()};
    dstd::StringViewMap<std::uint32_t> ids;
};

using Zones = CachedState<Tables>;

}  // namespace

std::uint32_t intern_timezone(dstd::StringView name) {
    if (name.empty()) return 0;
    Zones& z = Zones::get();
    const std::lock_guard<std::mutex> lock(z.mutex);
    Tables& t = z.locked();
    if (const auto it = t.ids.find(name); it != t.ids.end()) return it->second;
    const auto id = static_cast<std::uint32_t>(t.names.size());
    t.names.emplace_back(name);
    t.ids.emplace(dstd::String(name), id);
    return id;
}

dstd::StringView timezone_name(std::uint32_t id) {
    Zones& z = Zones::get();
    const std::lock_guard<std::mutex> lock(z.mutex);
    return z.locked().names.at(id);
}

}  // namespace dftracer::utils::dataframe
