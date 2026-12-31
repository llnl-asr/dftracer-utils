// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FILE_PROBE_H
#define DFTRACER_UTILS_DSTD_FILE_PROBE_H

#include <cerrno>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dstd::detail {

/// The kinds of system calls that a test can plan a fault for.
enum class FileCall : std::uint8_t {
    /// The opens of fs.
    Open,
    /// The writes of File and fs.
    Write,
    /// The closes of File, fs and runtime io.
    Close,
    /// The renames of File, Dir and fs, but no exchange of two entries.
    Rename,
    /// Each call of runtime io but a close and, on its pool, a wait or a call
    /// that moves the bytes of a socket. io_uring did the work before it takes
    /// the fault.
    IoOp
};

/// How a system call ends. A close closes the file with every one of them.
enum class FileFault : std::uint8_t {
    None,
    /// EINTR, with nothing done.
    Interrupted,
    /// About half of the bytes.
    Short,
    /// 0 bytes and no error.
    Zero,
    /// EIO, with nothing done.
    Failed,
    /// EOPNOTSUPP, with nothing done.
    Unsupported
};

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
/// The positioned writes of every File take `bytes` more bytes, and a write
/// that needs more fails with ENOSPC, as on a full disk. Below zero turns it
/// off.
void set_disk_room(std::int64_t bytes) noexcept;

/// Takes `bytes` of the room of @ref set_disk_room. False with ENOSPC when they
/// do not fit.
bool take_disk_room(std::size_t bytes) noexcept;

/// The call of kind `call` after the next `skip` ones of this process runs
/// `before` and then ends with `fault`, once. A second plan for the same kind
/// replaces the first.
void plan_file_fault(FileCall call, FileFault fault, std::uint32_t skip = 0,
                     void (*before)() = nullptr) noexcept;

/// Drops the plan for `call`. False when no call took it.
bool drop_file_fault(FileCall call) noexcept;

/// While on, one of three writes of File and fs is interrupted and one is
/// short. Gives the number of short ones since it was last turned on.
std::uint32_t cut_writes(bool is_on) noexcept;

FileFault take_file_fault(FileCall call) noexcept;
#else
constexpr bool take_disk_room(std::size_t) noexcept { return true; }
constexpr FileFault take_file_fault(FileCall) noexcept {
    return FileFault::None;
}
#endif

/// `io(size)`, or the fault that a test planned for this call.
template <class Io>
auto probed(FileCall call, std::size_t size, Io io) -> decltype(io(size)) {
    switch (take_file_fault(call)) {
        case FileFault::None:
            break;
        case FileFault::Interrupted:
            if (call == FileCall::Close) io(size);
            errno = EINTR;
            return -1;
        case FileFault::Short:
            return io((size + 1) / 2);
        case FileFault::Zero:
            if (call == FileCall::Close) io(size);
            return 0;
        case FileFault::Failed:
            if (call == FileCall::Close) io(size);
            errno = EIO;
            return -1;
        case FileFault::Unsupported:
            if (call == FileCall::Close) io(size);
            errno = EOPNOTSUPP;
            return -1;
    }
    return io(size);
}

}  // namespace dftracer::utils::dstd::detail

#endif  // DFTRACER_UTILS_DSTD_FILE_PROBE_H
