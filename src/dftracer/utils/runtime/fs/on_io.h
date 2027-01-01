// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_FS_ON_IO_H
#define DFTRACER_UTILS_RUNTIME_FS_ON_IO_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/runtime/io/ops.h>

#include <cstdint>
#include <type_traits>
#include <utility>

namespace dftracer::utils::runtime::fs::detail {

template <typename Fn>
struct IoCall {
    Fn* fn;
    dstd::Optional<std::invoke_result_t<Fn&>> result;

    static std::int64_t run(void* context) noexcept {
        auto* call = static_cast<IoCall*>(context);
        call->result.emplace((*call->fn)());
        return 0;
    }
};

// A call with no I/O thread free stays queued and holds no worker.
template <typename Fn>
coro::CoroTask<std::invoke_result_t<Fn&>> on_io(Fn fn) {
    IoCall<Fn> call{&fn, dstd::nullopt};
    runtime::io::IoAwaitable op =
        runtime::io::call(&IoCall<Fn>::run, static_cast<void*>(&call));
    co_await op;
    co_return std::move(*call.result);
}

}  // namespace dftracer::utils::runtime::fs::detail

#endif  // DFTRACER_UTILS_RUNTIME_FS_ON_IO_H
