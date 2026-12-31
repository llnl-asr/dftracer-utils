// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_SYMBOLIZE_INTERNAL_H
#define DFTRACER_UTILS_COMMON_SYMBOLIZE_INTERNAL_H

#include <dftracer/utils/dstd/string.h>

#include <cstdint>

namespace dftracer::utils::common::detail {

struct FoundSymbol {
    /// The full name in the source, such as "ns::fn(int)", or empty.
    dstd::String name;
    /// The path of the program or library that holds the address.
    dstd::String module;
    /// From the start of the module.
    std::uint64_t offset = 0;
    bool has_module = false;
};

/// What the system knows of the code at @p address. @ref FoundSymbol::module is
/// set only when there is no name.
FoundSymbol find_symbol(const void* address);

}  // namespace dftracer::utils::common::detail

#endif  // DFTRACER_UTILS_COMMON_SYMBOLIZE_INTERNAL_H
