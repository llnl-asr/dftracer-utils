// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_WASM_PAGE_FILES_H
#define DFTRACER_UTILS_WASM_PAGE_FILES_H

#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>

#include <cstdint>

namespace dftracer::utils::wasm {

/// Puts the file `id` of the page at `path`, which makes the folders above it.
/// Each read asks the page for the bytes, so nothing is copied. Call it on the
/// thread that started the program. Any other thread can read the file, and the
/// starting thread must not, because it is the one that gets the bytes.
dstd::Result<void> add_page_file(dstd::PathView path, int id,
                                 std::uint64_t size, std::uint64_t mtime_ns);

}  // namespace dftracer::utils::wasm

#endif  // DFTRACER_UTILS_WASM_PAGE_FILES_H
