// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/hooks.h>
#include <dftracer/utils/runtime/io/awaitable.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <sys/socket.h>

#include <cerrno>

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

void IoAwaitable::run_here() noexcept {
    if (kind != IoOpKind::Accept) {
        result = run_blocking(*this);
        return;
    }
    // A socket left blocking, unlike one a backend accepts: the blocking
    // recv and send that follow here must wait.
    result = ::accept(handle, addr, addrlen);
    if (result < 0) result = -errno;
}

}  // namespace dftracer::utils::runtime::io
