// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>

#include <atomic>

namespace dftracer::utils::dataframe {

namespace {
std::atomic<ParallelForFn> g_backend{nullptr};
void* g_ctx = nullptr;
ParallelThreadsFn g_threads = nullptr;
thread_local bool SERIAL_HERE = false;
}  // namespace

void set_parallel_backend(ParallelForFn fn, void* ctx,
                          ParallelThreadsFn threads) {
    g_ctx = ctx;
    g_threads = threads;
    g_backend.store(fn, std::memory_order_release);
}

bool parallel_backend_installed() {
    return g_backend.load(std::memory_order_acquire) != nullptr;
}

std::size_t parallel_threads() {
    if (g_backend.load(std::memory_order_acquire) == nullptr || SERIAL_HERE)
        return 1;
    const std::size_t n = g_threads != nullptr ? g_threads(g_ctx)
                                               : common::hardware_concurrency();
    return n == 0 ? 1 : n;
}

namespace {

struct ScopedBody {
    void (*body)(void*, std::int64_t, std::int64_t);
    void* ctx;
    memory::Pool& pool;
    void* user;
    bool is_granted;
};

// A backend of plain threads knows nothing of the scopes of its caller.
void run_scoped(void* ctx, std::int64_t begin, std::int64_t end) {
    const ScopedBody& in = *static_cast<const ScopedBody*>(ctx);
    const memory::detail::Scope scope(in.pool, in.user);
    const memory::detail::GrantedScope granted(in.is_granted);
    in.body(in.ctx, begin, end);
}

}  // namespace

namespace detail {
void parallel_for_dispatch(std::int64_t n, std::int64_t grain,
                           void (*body)(void*, std::int64_t, std::int64_t),
                           void* body_ctx) {
    if (n <= 0) return;
    ParallelForFn fn = g_backend.load(std::memory_order_acquire);
    if (fn == nullptr || n <= grain || SERIAL_HERE) {
        body(body_ctx, 0, n);
        return;
    }
    ScopedBody scoped{body, body_ctx, memory::detail::current_pool(),
                      memory::detail::task_user(),
                      memory::detail::GrantedScope::is_open()};
    fn(g_ctx, n, grain, &run_scoped, &scoped);
}

SerialScope::SerialScope(bool on) : prev(SERIAL_HERE) {
    SERIAL_HERE = prev || on;
}
SerialScope::~SerialScope() { SERIAL_HERE = prev; }
}  // namespace detail

}  // namespace dftracer::utils::dataframe
