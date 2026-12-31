// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/to_chars.h>

namespace dftracer::utils::common {

template <>
dstd::Optional<dstd::StringView> Env::get<dstd::StringView>(
    dstd::StringView name) {
    const dstd::String key(name);
    const dstd::StringView value = dstd::internal::environment_value(key);
    if (value.empty()) return dstd::nullopt;
    return value;
}

template <>
dstd::Optional<int> Env::get<int>(dstd::StringView name) {
    auto value = get<dstd::StringView>(name);
    if (!value.has_value()) {
        return dstd::nullopt;
    }

    return dstd::from_chars<int>(*value);
}

template <>
dstd::Optional<std::uint64_t> Env::get<std::uint64_t>(dstd::StringView name) {
    auto value = get<dstd::StringView>(name);
    if (!value.has_value()) {
        return dstd::nullopt;
    }

    return dstd::from_chars<std::uint64_t>(*value);
}

}  // namespace dftracer::utils::common
