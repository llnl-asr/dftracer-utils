// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_VALUE_PATH_H
#define DFTRACER_UTILS_JSON_VALUE_PATH_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/json/value.h>

namespace dftracer::utils::json {

/// What `fn` reads of the value that @ref Value::find_path gives for `path`
/// below `node`; empty when it gives none.
template <typename Fn>
auto at_raw_path(Value& node, dstd::StringView path, Fn&& fn)
    -> dstd::Optional<decltype(fn(node))> {
    if (auto hit = node.find_path(path)) return fn(*hit);
    return dstd::nullopt;
}

}  // namespace dftracer::utils::json

#endif  // DFTRACER_UTILS_JSON_VALUE_PATH_H
