// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_CORO_MONITOR_H
#define DFTRACER_UTILS_CORO_MONITOR_H

namespace dftracer::utils::coro::detail {

/// Installs the coroutine monitor as the @ref CoroutineHooks table when
/// DFTRACER_UTILS_MONITOR or DFTRACER_UTILS_MONITOR_FILE asks for it. Reads the
/// environment once. Modes:
///   1 or summary -> aggregate table at exit
///   tree         -> call tree at exit
///   deep         -> tree that also has the co_await'd tasks that neither
///                   suspend nor start another coroutine
///   trace        -> one log line per coroutine
void install_monitor_from_env();

/// Registers the fork handler of the monitor once. A caller that starts the
/// monitor under a lock of its own registers the handler of that lock after
/// this, so a fork takes the two in the same order.
void install_monitor_fork_hooks() noexcept;

}  // namespace dftracer::utils::coro::detail

#endif  // DFTRACER_UTILS_CORO_MONITOR_H
