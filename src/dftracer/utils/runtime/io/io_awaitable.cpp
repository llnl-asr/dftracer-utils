// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/hooks.h>
#include <dftracer/utils/runtime/io/awaitable.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>

#include <cerrno>
#include <utility>

namespace dftracer::utils::runtime::io {

namespace {

void resume_waiter(IoOp& op) noexcept {
    auto& self = static_cast<IoAwaitable&>(op);
    self.resume_on->post(self.waiter);
}

}  // namespace

void IoAwaitable::await_suspend(std::coroutine_handle<> h) noexcept {
    waiter = h;
    if (coro::Executor* current = coro::Executor::current()) {
        resume_on = current;
    }
    complete = &resume_waiter;
    // Coroutines reached by symmetric transfer never pass through the executor
    // queue until they suspend here; register now (parent = the resuming
    // ancestor) so the I/O completion's re-enqueue does not orphan them.
    if (const coro::CoroutineHooks* hooks = coro::coroutine_hooks()) {
        hooks->enqueue(hooks->user, h.address(), coro::CoroutineOrigin::Io);
    }
    backend->submit(*this);
}

void IoAwaitable::run_here() noexcept { result = run_blocking(*this); }

FileAwaitable::~FileAwaitable() {
    if (result == 0) (void)await_resume();
}

dstd::Expected<dstd::File, int> FileAwaitable::await_resume() noexcept {
    if (result != 0) return dstd::Unexpected(static_cast<int>(-result));
    result = -EBADF;
    return dstd::File::from_native_handle(
        std::exchange(handle, dstd::INVALID_HANDLE));
}

SocketAwaitable::~SocketAwaitable() {
    if (result == 0) (void)await_resume();
}

dstd::Expected<dstd::ScopedSocket, int>
SocketAwaitable::await_resume() noexcept {
    if (result != 0) return dstd::Unexpected(static_cast<int>(-result));
    result = -EBADF;
    dstd::NativeSocket& made = kind == IoOpKind::Accept ? accepted : socket;
    return dstd::ScopedSocket(std::exchange(made, dstd::INVALID_SOCKET_HANDLE));
}

}  // namespace dftracer::utils::runtime::io
