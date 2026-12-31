// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/runtime/io/io_backend_factory.h>
#include <dftracer/utils/runtime/io/thread_pool_backend.h>

#ifdef __linux__
#include <dftracer/utils/runtime/io/epoll_thread_pool_backend.h>
#endif
#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
#include <dftracer/utils/runtime/io/kqueue_thread_pool_backend.h>
#endif

#ifdef DFTRACER_UTILS_HAVE_IO_URING
#include <dftracer/utils/runtime/io/io_uring_backend.h>
#endif

namespace dftracer::utils::runtime::io {

namespace {

constexpr bool HAVE_EPOLL =
#ifdef __linux__
    true;
#else
    false;
#endif

constexpr bool HAVE_KQUEUE =
#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
    true;
#else
    false;
#endif

constexpr bool HAVE_IO_URING =
#ifdef DFTRACER_UTILS_HAVE_IO_URING
    true;
#else
    false;
#endif

#ifdef DFTRACER_UTILS_HAVE_IO_URING
dstd::UniquePtr<IoUringBackend> make_io_uring(std::size_t pool_size,
                                              IoPoolOptions pool_options) {
    const auto idle = common::Env::get<std::uint64_t>(
        common::constants::io_settings::SQPOLL_IDLE_ENV);
    return dstd::make_unique<IoUringBackend>(
        pool_size, pool_options, 0U, 0U,
        static_cast<unsigned>(idle.value_or(
            common::constants::io_settings::DEFAULT_SQPOLL_IDLE_MS)));
}
#endif

}  // namespace

bool has_backend(IoBackendType type) noexcept {
    switch (type) {
        case IoBackendType::Auto:
        case IoBackendType::Threadpool:
            return true;
        case IoBackendType::EpollThreadpool:
            return HAVE_EPOLL;
        case IoBackendType::KqueueThreadpool:
            return HAVE_KQUEUE;
        case IoBackendType::IoUring:
            return HAVE_IO_URING;
        case IoBackendType::IoRing:
        case IoBackendType::Iocp:
            break;
    }
    return false;
}

dstd::Result<dstd::UniquePtr<IoBackend>> make_system_backend(
    IoBackendType backend_type, [[maybe_unused]] bool forced,
    std::size_t pool_size, unsigned batch_threshold,
    IoPoolOptions pool_options) {
    if (backend_type == IoBackendType::IoRing ||
        backend_type == IoBackendType::Iocp)
        return common::make_error<
            "I/O backend: only Windows has io_ring and iocp">(
            common::ErrorCode::InvalidArgument);
    // Explicit backend selection (non-AUTO).
    if (backend_type == IoBackendType::Threadpool) {
        DFTRACER_UTILS_LOG_INFO("I/O backend: using threadpool ({} threads)",
                                pool_size);
        return dstd::make_unique<ThreadPoolBackend>(pool_size, batch_threshold,
                                                    pool_options);
    }

#ifdef __linux__
    if (backend_type == IoBackendType::EpollThreadpool) {
        DFTRACER_UTILS_LOG_INFO(
            "I/O backend: using epoll+threadpool ({} threads)", pool_size);
        return dstd::make_unique<EpollThreadPoolBackend>(
            pool_size, batch_threshold, pool_options);
    }
#endif

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
    if (backend_type == IoBackendType::KqueueThreadpool) {
        DFTRACER_UTILS_LOG_INFO(
            "I/O backend: using kqueue+threadpool ({} threads)", pool_size);
        return dstd::make_unique<KqueueThreadPoolBackend>(
            pool_size, batch_threshold, pool_options);
    }
#endif

#ifdef DFTRACER_UTILS_HAVE_IO_URING
    if (backend_type == IoBackendType::IoUring) {
        auto uring = make_io_uring(pool_size, pool_options);
        if (uring->probe()) {
            DFTRACER_UTILS_LOG_INFO("{}", "I/O backend: using io_uring");
            return uring;
        }
        if (forced) {
            return bad_backend_env("io_uring", "failed its runtime probe");
        }
        DFTRACER_UTILS_LOG_ERROR("{}",
                                 "io_uring selected but runtime probe failed");
        // Fall through to AUTO detection.
    }
#endif

// Valgrind before 3.23.0 delivers no signals inside io_uring_enter
// (https://bugs.kde.org/show_bug.cgi?id=428364), so its scheduler cannot
// preempt the completion thread and the executor hangs in its start. epoll
// takes signals.
#if defined(DFTRACER_UTILS_HAVE_IO_URING) && \
    !defined(DFTRACER_UTILS_VALGRIND_MODE)
    {
        auto uring = make_io_uring(pool_size, pool_options);
        if (uring->probe()) {
            DFTRACER_UTILS_LOG_INFO("{}", "I/O backend: using io_uring");
            return uring;
        }
        DFTRACER_UTILS_LOG_INFO("{}",
                                "io_uring runtime probe failed, falling back");
    }
#elif defined(DFTRACER_UTILS_HAVE_IO_URING)
    DFTRACER_UTILS_LOG_INFO("{}",
                            "I/O backend: skipping io_uring (Valgrind mode)");
#endif

#ifdef DFTRACER_UTILS_VALGRIND_MODE
    // The epoll/kqueue completion thread only waits for shutdown today, so
    // under Valgrind use the plain thread pool to avoid an extra instrumented
    // thread and poll fd per executor.
    DFTRACER_UTILS_LOG_INFO(
        "I/O backend: using threadpool (Valgrind mode, {} threads)", pool_size);
    return dstd::make_unique<ThreadPoolBackend>(pool_size, batch_threshold,
                                                pool_options);
#elif defined(__linux__)
    DFTRACER_UTILS_LOG_INFO("I/O backend: using epoll+threadpool ({} threads)",
                            pool_size);
    return dstd::make_unique<EpollThreadPoolBackend>(pool_size, batch_threshold,
                                                     pool_options);
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
    DFTRACER_UTILS_LOG_INFO("I/O backend: using kqueue+threadpool ({} threads)",
                            pool_size);
    return dstd::make_unique<KqueueThreadPoolBackend>(
        pool_size, batch_threshold, pool_options);
#else
    DFTRACER_UTILS_LOG_INFO("I/O backend: using threadpool ({} threads)",
                            pool_size);
    return dstd::make_unique<ThreadPoolBackend>(pool_size, batch_threshold,
                                                pool_options);
#endif
}

}  // namespace dftracer::utils::runtime::io
