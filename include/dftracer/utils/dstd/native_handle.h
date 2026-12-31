// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_NATIVE_HANDLE_H
#define DFTRACER_UTILS_DSTD_NATIVE_HANDLE_H

#include <cstdint>

namespace dftracer::utils::dstd {

/// The operating system's handle of an open file and of a socket: a file
/// descriptor on Unix, a HANDLE and a SOCKET on Windows.
#ifdef _WIN32
using NativeHandle = std::intptr_t;
using NativeSocket = std::uintptr_t;
#else
using NativeHandle = int;
using NativeSocket = int;
#endif

/// No file. Compare with it: a valid handle can be negative on Windows.
inline constexpr NativeHandle INVALID_HANDLE = static_cast<NativeHandle>(-1);

/// No socket.
inline constexpr NativeSocket INVALID_SOCKET_HANDLE =
    static_cast<NativeSocket>(-1);

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_NATIVE_HANDLE_H
