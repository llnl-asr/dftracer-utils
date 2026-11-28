// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_HOST_PLUGIN_TASK_H
#define DFTRACER_UTILS_PLUGINS_HOST_PLUGIN_TASK_H

#include <dftracer/utils/common/c_api.h>
#include <dftracer/utils/common/c_api_error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>
#include <dftracer/utils/dataframe/internal/run_counters.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/abi_context.h>
#include <dftracer/utils/plugins/task_abi.h>

namespace dftracer::utils::plugins::host {

/// The error of a plugin callback @p what that returned the negative
/// @p status, carrying the message it set on @p ctx.
inline dstd::Error plugin_error(const plugins::AbiContext& ctx,
                                dftu_status status, dstd::StringView what) {
    dstd::StringView message = ctx.message();
    if (message.empty()) message = "failed";
    return dstd::Error::from_format<"{}: {}">(common::to_condition(status),
                                              what, message);
}

/// Owns a handle a plugin call wrote and frees it when the holder dies, which
/// covers a coroutine frame destroyed by a stop.
template <class T, void (*Free)(T*)>
class AbiHandle {
   public:
    AbiHandle() = default;
    explicit AbiHandle(T* p) : p_(p) {}
    AbiHandle(const AbiHandle&) = delete;
    AbiHandle& operator=(const AbiHandle&) = delete;
    ~AbiHandle() {
        if (p_) Free(p_);
    }

    T** slot() { return &p_; }
    T* get() const { return p_; }
    T* release() {
        T* p = p_;
        p_ = nullptr;
        return p;
    }

   private:
    T* p_ = nullptr;
};

/// Awaits the task a plugin returned and frees it, giving its status (DFTU_OK
/// or DFTU_END). A stop of the caller ends the caller as stopped; a failed task
/// gives its error, and a task that throws is a failed task.
inline coro::CoroTask<dstd::Result<dftu_status>> await_plugin_task(
    ::dftu_task* t) {
    plugins::AbiTask* task = plugins::abi_task(t);
    const dftu_status status = co_await plugins::run_abi_task(task);
    if (task->stopped) {
        plugins::free_abi_task(t);
        co_await coro::stop_here();
    }
    if (status < 0) {
        dstd::Error failure = plugins::abi_task_error(*task);
        plugins::free_abi_task(t);
        co_return failure;
    }
    plugins::free_abi_task(t);
    co_return status;
}

/// The narrow callback of a plugin cursor: offers @p predicate to the plugin
/// through `call(ctx, expr, &applied, &task)` and gives whether it applied it.
/// A failed call or task only logs, since the engine then applies the
/// predicate itself. @p what names the callback in the log; @p available says
/// whether the plugin has one.
template <class Call>
coro::CoroTask<bool> narrow_plugin(const dataframe::Expr& predicate,
                                   dstd::StringView owner,
                                   dstd::StringView what,
                                   dataframe::RunCounters* counters,
                                   bool available, Call call) {
    if (!available) co_return false;
    std::int32_t applied = 0;
    AbiHandle<::dftu_expr, ::dftu_expr_free> h(
        dataframe::expr_handle_wrap(predicate));
    const coro::CancelView cancel = co_await coro::this_coro::cancel_view;
    plugins::AbiContext ctx(cancel, owner, counters);
    ::dftu_task* t = nullptr;
    const dftu_status status = call(ctx.get(), h.get(), &applied, &t);
    bool awaited_ok = status >= 0;
    if (status < 0) {
        if (t) plugins::free_abi_task(t);
        DFTRACER_UTILS_LOG_WARN("{}", plugin_error(ctx, status, what).format());
    } else if (t) {
        auto awaiting = await_plugin_task(t);
        auto awaited = co_await std::move(awaiting);
        awaited_ok = awaited.has_value();
        if (!awaited_ok)
            DFTRACER_UTILS_LOG_WARN("{} failed: {}", what,
                                    awaited.error().c_str());
    }
    const bool narrowed = awaited_ok && applied != 0;
    co_return narrowed;
}

}  // namespace dftracer::utils::plugins::host

#endif  // DFTRACER_UTILS_PLUGINS_HOST_PLUGIN_TASK_H
