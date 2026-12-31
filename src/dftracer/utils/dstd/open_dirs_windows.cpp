// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/open_dirs.h>
#include <dftracer/utils/dstd/os_windows.h>

namespace dftracer::utils::dstd {

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
void detail::refuse_open_dir_moves(bool /*refuse*/) noexcept {}
#endif

bool internal::can_move_open_dirs() noexcept { return false; }

bool internal::wait_to_move_dir(int attempt) noexcept {
    // 255 ms in all.
    constexpr int ATTEMPTS = 8;
    if (attempt >= ATTEMPTS) return false;
    ::Sleep(DWORD{1} << attempt);
    return true;
}

}  // namespace dftracer::utils::dstd
