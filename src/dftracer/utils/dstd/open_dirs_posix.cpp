// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/open_dirs.h>

#include <atomic>

namespace dftracer::utils::dstd {

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

namespace {
constinit std::atomic<bool> g_refuse_moves{false};
}  // namespace

void detail::refuse_open_dir_moves(bool refuse) noexcept {
    g_refuse_moves.store(refuse, std::memory_order_relaxed);
}

bool internal::can_move_open_dirs() noexcept {
    return !g_refuse_moves.load(std::memory_order_relaxed);
}

#else

bool internal::can_move_open_dirs() noexcept { return true; }

#endif

bool internal::wait_to_move_dir(int /*attempt*/) noexcept { return false; }

}  // namespace dftracer::utils::dstd
