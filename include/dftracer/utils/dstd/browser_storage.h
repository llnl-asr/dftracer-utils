// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_BROWSER_STORAGE_H
#define DFTRACER_UTILS_DSTD_BROWSER_STORAGE_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/path.h>

namespace dftracer::utils::dstd {

/// Mounts the private storage that the browser keeps for a website at `at`, a
/// new name directly under the root, such as `/data`. Only for Emscripten, with
/// `-sWASMFS`. It fails on the main thread, which must not block, and with
/// @ref Condition::Timeout while another program holds the storage, such as a
/// second tab.
///
/// Files stay after the page closes, but a time set with @ref fs::set_mtime_ns
/// does not. A folder rename that a closed page cut is finished here. There are
/// no symbolic links.
Expected<void, Error> mount_browser_storage(PathView at);

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_BROWSER_STORAGE_H
