// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_BACKEND_TYPE_H
#define DFTRACER_UTILS_RUNTIME_IO_BACKEND_TYPE_H

namespace dftracer::utils::runtime::io {

/// Backend selection preference.
enum class IoBackendType {
    Auto,     ///< Runtime detection: io_uring > epoll/kqueue+threadpool >
              ///< threadpool, and on Windows io_ring > iocp
    IoUring,  ///< Force io_uring (Linux only, fails if unavailable)
    EpollThreadpool,   ///< Force epoll + thread pool (Linux only)
    KqueueThreadpool,  ///< Force kqueue + thread pool (macOS/BSD only)
    Threadpool,        ///< Force pure thread pool (Windows runs Iocp for it)
    IoRing,  ///< Force I/O rings, and the port of Iocp for sockets (Windows 11
             ///< only, fails if unavailable)
    Iocp     ///< Force a completion port for sockets + thread pool for files
             ///< (Windows only)
};

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_BACKEND_TYPE_H
