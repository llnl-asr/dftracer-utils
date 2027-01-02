// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_OPEN_DIRS_H
#define DFTRACER_UTILS_DSTD_OPEN_DIRS_H

#include <dftracer/utils/dstd/error.h>

#include <utility>

namespace dftracer::utils::dstd::internal {

/// True when a directory can be renamed while a file or directory in it is
/// open. Windows refuses that, so there a directory in use is removed where it
/// is. An entry in use can be removed on every system.
bool can_move_open_dirs() noexcept;

/// Waits before the retry `attempt`, from 0, of a call that another process can
/// fail for a moment. False when a retry cannot help.
bool wait_to_retry(int attempt) noexcept;

/// The result of `call`, run again while its error is `condition` and
/// @ref wait_to_retry allows it.
template <class Call>
auto retry_on(Condition condition, Call call) {
    auto result = call();
    for (int attempt = 0; !result.has_value() && result.error().is(condition) &&
                          wait_to_retry(attempt);
         ++attempt) {
        result = call();
    }
    return result;
}

/// The result of `move`, a rename of a directory that this process has closed.
/// A virus scanner or an indexer may still hold a file in it for a moment.
template <class Move>
auto move_closed_dir(Move move) {
    return retry_on(Condition::Io, std::move(move));
}

}  // namespace dftracer::utils::dstd::internal

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
namespace dftracer::utils::dstd::detail {

/// While set, @ref internal::can_move_open_dirs says false on each system.
void refuse_open_dir_moves(bool refuse) noexcept;

}  // namespace dftracer::utils::dstd::detail
#endif

#endif  // DFTRACER_UTILS_DSTD_OPEN_DIRS_H
