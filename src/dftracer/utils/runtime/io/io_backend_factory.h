// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_IO_BACKEND_FACTORY_H
#define DFTRACER_UTILS_RUNTIME_IO_IO_BACKEND_FACTORY_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/io_thread_pool.h>

#include <cstddef>
#include <memory>

namespace dftracer::utils::runtime::io {

/// Create the best available I/O backend for this system, or the error that
/// names a bad $DFTRACER_UTILS_IO_BACKEND value or a forced backend that cannot
/// run.
/// @param pool_size         Most threads the I/O thread pool runs.
/// @param backend_type      Backend selection (AUTO = runtime detection).
/// @param batch_threshold   Waiting operations that wake a pool thread.
/// @param pool_options      Whether the pool starts full and how long an idle
///                          thread lives.
dstd::Result<dstd::UniquePtr<IoBackend>> make_io_backend(
    std::size_t pool_size = 4, IoBackendType backend_type = IoBackendType::Auto,
    unsigned batch_threshold = 16, IoPoolOptions pool_options = {});

/// What each system defines for @ref make_io_backend: whether this build has a
/// backend that a user can name.
bool has_backend(IoBackendType type) noexcept;

/// The other part of it. @p forced says that the user named the backend, so
/// nothing else may take its place.
dstd::Result<dstd::UniquePtr<IoBackend>> make_system_backend(
    IoBackendType backend_type, bool forced, std::size_t pool_size,
    unsigned batch_threshold, IoPoolOptions pool_options);

/// The error for the value @p value of $DFTRACER_UTILS_IO_BACKEND.
dstd::Unexpected<dstd::Error> bad_backend_env(dstd::StringView value,
                                              dstd::StringView why);

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_IO_BACKEND_FACTORY_H
