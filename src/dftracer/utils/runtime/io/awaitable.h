// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_AWAITABLE_H
#define DFTRACER_UTILS_RUNTIME_IO_AWAITABLE_H

#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/runtime/io/backend.h>

#include <coroutine>
#include <cstdint>

namespace dftracer::utils::coro {
class Executor;
}  // namespace dftracer::utils::coro

namespace dftracer::utils::runtime::io {

/// An @ref IoOp that a coroutine awaits. It lives in the coroutine frame.
/// Awaiting it gives the value of the system call or a negative errno. The call
/// starts when it is awaited, so a task that stops before the await never made
/// it. With no backend it runs on the awaiting thread.
struct IoAwaitable : IoOp {
    std::coroutine_handle<> waiter{};

    /// The executor that resumes the task.
    coro::Executor* resume_on = nullptr;

    IoBackend* backend = nullptr;

    bool await_ready() noexcept {
        if (backend) return false;
        run_here();
        return true;
    }

    void await_suspend(std::coroutine_handle<> h) noexcept;

    std::int64_t await_resume() const noexcept { return result; }

   private:
    void run_here() noexcept;
};

/// An @ref IoAwaitable that makes a file or a socket. Until the call ends
/// @ref result is @ref NOT_ENDED, so 0 always means that the operation holds a
/// new handle that nobody took.
struct NewHandleAwaitable : IoAwaitable {
    static constexpr std::int64_t NOT_ENDED = 1;

    NewHandleAwaitable() noexcept { result = NOT_ENDED; }
    NewHandleAwaitable(NewHandleAwaitable&& other) noexcept
        : IoAwaitable(other) {
        other.result = NOT_ENDED;
    }
    NewHandleAwaitable& operator=(NewHandleAwaitable&&) = delete;

    /// True at once for an operation that failed before the submit.
    bool await_ready() noexcept {
        return result != NOT_ENDED || IoAwaitable::await_ready();
    }

   protected:
    ~NewHandleAwaitable() = default;
};

/// Awaiting it gives the new file or an errno. It closes a file that nobody
/// took.
struct FileAwaitable : NewHandleAwaitable {
    FileAwaitable() noexcept = default;
    FileAwaitable(FileAwaitable&&) noexcept = default;
    ~FileAwaitable();

    dstd::Expected<dstd::File, int> await_resume() noexcept;
};

/// Awaiting it gives the new socket or an errno. It closes a socket that nobody
/// took.
struct SocketAwaitable : NewHandleAwaitable {
    SocketAwaitable() noexcept = default;
    SocketAwaitable(SocketAwaitable&&) noexcept = default;
    ~SocketAwaitable();

    dstd::Expected<dstd::ScopedSocket, int> await_resume() noexcept;
};

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_AWAITABLE_H
