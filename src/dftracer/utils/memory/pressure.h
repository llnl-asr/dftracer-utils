// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_PRESSURE_H
#define DFTRACER_UTILS_MEMORY_PRESSURE_H

#include <cstddef>
#include <optional>

namespace dftracer::utils::memory::detail {

/// Anonymous plus shared memory of this process in bytes: RssAnon and
/// RssShmem of /proc/self/status on Linux, `phys_footprint` on macOS, the
/// private commit on Windows. Zero when unreadable. Opens files and allocates
/// nothing through this library.
std::size_t read_process_memory() noexcept;

/// The memory counted against read_process_limit(), in bytes. In a cgroup it is
/// the anonymous plus shared memory of every process of the group, else
/// read_process_memory(). Zero when unreadable.
std::size_t read_limit_memory() noexcept;

/// The memory limit of the process cgroup, or of the nearest ancestor that
/// has one. On Windows the smaller limit of its job, for one process or for all
/// of them. Zero when there is none, always on macOS.
std::size_t read_process_limit() noexcept;

/// What the process can still take below such a limit, the file cache of a
/// cgroup counted as free. The limit with the least room wins. Empty with no
/// limit.
std::optional<std::size_t> read_limit_room();

/// read_free_memory() with no cache. Empty when unreadable.
std::optional<std::size_t> read_free_memory_now() noexcept;

/// The smaller of the free memory of the machine and the room below a limit,
/// each empty when it is not known. 1 GiB when neither is, never zero.
std::size_t available_within(std::optional<std::size_t> machine,
                             std::optional<std::size_t> room) noexcept;

/// Available memory with no cgroup limit: MemAvailable on Linux, the free,
/// inactive and speculative pages on macOS, on Windows the smaller of the
/// free memory and the commit that is left, else 1 GiB. Opens files and
/// allocates nothing through this library. A recent reading is used again,
/// so two reads close in time agree.
std::size_t read_free_memory() noexcept;

/// The memory of the machine, zero when unreadable. It does not move with the
/// load, so a cap taken from it is the same for every process.
std::size_t read_physical_memory() noexcept;

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_PRESSURE_H
