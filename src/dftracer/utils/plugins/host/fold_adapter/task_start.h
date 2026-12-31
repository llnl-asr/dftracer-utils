// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_TASK_START_H
#define DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_TASK_START_H

#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/host_status.h>
#include <dftracer/utils/plugins/task_abi.h>

#include <utility>

namespace dftracer::utils::plugins::host {

inline dftu_status refuse(::dftu_ctx* ctx, dstd::StringView op,
                          dstd::StringView why) {
    return host_fail(ctx, DFTU_E_INVALID, dstd::fmt<"{}: {}">(op, why));
}

// `make(task)` builds the body before the call returns.
template <class Make>
dftu_status start_task(::dftu_ctx* ctx, ::dftu_task** out, Make&& make) {
    if (out == nullptr)
        return host_fail(ctx, DFTU_E_INVALID, "the task slot is NULL");
    *out = plugins::make_abi_task(std::forward<Make>(make));
    return DFTU_OK;
}

}  // namespace dftracer::utils::plugins::host

#endif  // DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_TASK_START_H
