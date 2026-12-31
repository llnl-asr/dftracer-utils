// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_OPEN_DIRS_H
#define DFTRACER_UTILS_DSTD_OPEN_DIRS_H

#include <dftracer/utils/dstd/error.h>

namespace dftracer::utils::dstd::internal {

/// True when a directory can be renamed while a file or directory in it is
/// open. Windows refuses that, so there a directory in use is removed where it
/// is. An entry in use can be removed on every system.
bool can_move_open_dirs() noexcept;

/// Waits before the retry `attempt`, from 0, of a rename of a directory that
/// this process has closed. A virus scanner or an indexer may still hold a file
/// in it for a moment. False when a retry cannot help.
bool wait_to_move_dir(int attempt) noexcept;

/// The result of `move`, a rename of a directory that this process has closed,
/// run again while @ref wait_to_move_dir allows it.
template <class Move>
auto move_closed_dir(Move move) {
    auto moved = move();
    for (int attempt = 0;
         !moved.has_value() && moved.error().is(Condition::Io) &&
         wait_to_move_dir(attempt);
         ++attempt) {
        moved = move();
    }
    return moved;
}

}  // namespace dftracer::utils::dstd::internal

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
namespace dftracer::utils::dstd::detail {

/// While set, @ref internal::can_move_open_dirs says false on each system.
void refuse_open_dir_moves(bool refuse) noexcept;

}  // namespace dftracer::utils::dstd::detail
#endif

#endif  // DFTRACER_UTILS_DSTD_OPEN_DIRS_H
