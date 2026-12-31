// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_IO_START_H
#define DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_IO_START_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/host/fold_adapter/task_start.h>
#include <dftracer/utils/runtime/io/ops.h>

#include <cstddef>
#include <cstdint>
#include <utility>

// How the calls of dftu.svc.io start and end their tasks.
namespace dftracer::utils::plugins::host {

/// Sets the calls of `table` that only some systems have. The others refuse
/// with DFTU_E_UNSUPPORTED.
void add_system_calls(dftu_io& table);
void add_linux_calls(dftu_io& table);

/// A negative result is -errno from the I/O layer; it fails the task as
/// DFTU_E_IO (DFTU_E_NOT_FOUND for ENOENT, DFTU_E_INVALID for EINVAL and EBADF,
/// DFTU_E_UNSUPPORTED for ENOSYS, EOPNOTSUPP and ENOTSUP).
bool io_ok(plugins::AbiTask* task, dstd::StringView op, std::int64_t result);

// A number that no handle of this system has gives the invalid one, so the
// operation fails with EBADF and never reaches another file.
template <class Native>
Native native_of(std::int64_t handle) {
    const auto native = static_cast<Native>(handle);
    return static_cast<std::int64_t>(native) == handle
               ? native
               : static_cast<Native>(-1);
}

inline dstd::NativeHandle file_of(std::int64_t file) {
    return native_of<dstd::NativeHandle>(file);
}

inline dstd::NativeSocket socket_of(std::int64_t socket) {
    return native_of<dstd::NativeSocket>(socket);
}

// Stores the result of an operation that did not fail in `slot`, if any.
template <class Slot>
void end_io(plugins::AbiTask* task, dstd::StringView op, std::int64_t result,
            Slot* slot) {
    if (io_ok(task, op, result) && slot != nullptr)
        *slot = static_cast<Slot>(result);
}

// The same for a new file or socket, which closes unless the slot takes it.
template <class Owner>
void end_io(plugins::AbiTask* task, dstd::StringView op,
            dstd::Expected<Owner, int> made, std::int64_t* slot) {
    if (io_ok(task, op, made ? 0 : -made.error()))
        *slot = static_cast<std::int64_t>(made->release());
}

// Runs one I/O call and stores what it gives in `slot`. `op` is a literal.
template <class Slot, class Make>
coro::CoroTask<void> io_body(plugins::AbiTask* task, dstd::StringView op,
                             Slot* slot, Make make) {
    auto call = make();
    auto result = co_await call;
    end_io(task, op, std::move(result), slot);
}

// The caller's result slot must outlive the task.
template <class Slot, class Make>
dftu_status io_start(::dftu_ctx* ctx, ::dftu_task** out, dstd::StringView op,
                     Slot* slot, Make make) {
    return start_task(ctx, out, [&](plugins::AbiTask* task) {
        return io_body<Slot>(task, op, slot, std::move(make));
    });
}

// The path is copied into the task: the plugin's buffer need not outlive the
// call. `make(copy)` gives the I/O call.
template <class Slot, class Make>
dftu_status io_path_start(::dftu_ctx* ctx, ::dftu_task** out,
                          dstd::StringView op, dstd::StringView path,
                          Slot* slot, Make make) {
    if (path.data() == nullptr) return refuse(ctx, op, "path is NULL");
    return io_start(ctx, out, op, slot,
                    [make, copy = dstd::String(path)] { return make(copy); });
}

// The same for a call on two paths.
template <class Make>
dftu_status io_paths_start(::dftu_ctx* ctx, ::dftu_task** out,
                           dstd::StringView op, dstd::StringView first,
                           dstd::StringView second, Make make) {
    if (first.data() == nullptr || second.data() == nullptr)
        return refuse(ctx, op, "a path is NULL");
    return io_start(ctx, out, op, static_cast<std::int64_t*>(nullptr),
                    [make, first_copy = dstd::String(first),
                     second_copy = dstd::String(second)] {
                        return make(first_copy, second_copy);
                    });
}

// The calls that make a file or a socket refuse a NULL slot, which would leak
// it.
template <class Make>
dftu_status new_handle_start(::dftu_ctx* ctx, ::dftu_task** out,
                             dstd::StringView op, std::int64_t* slot,
                             Make make) {
    if (slot == nullptr) return refuse(ctx, op, "the result slot is NULL");
    return io_start(ctx, out, op, slot, std::move(make));
}

// `make(pieces)` gives the call on the buffers, which the caller keeps.
template <class Make>
dftu_status buffers_start(::dftu_ctx* ctx, ::dftu_task** out,
                          dstd::StringView op, const dftu_buffer* buffers,
                          std::int32_t count, std::int64_t* out_n, Make make) {
    if (count < 0 || (buffers == nullptr && count > 0))
        return refuse(ctx, op, "the buffers are NULL or their count negative");
    // The cast is safe: the layouts match, as io.cpp checks.
    const dstd::Span<const runtime::io::Buffer> pieces(
        reinterpret_cast<const runtime::io::Buffer*>(buffers),
        static_cast<std::size_t>(count));
    return io_start(ctx, out, op, out_n, [=] { return make(pieces); });
}

}  // namespace dftracer::utils::plugins::host

#endif  // DFTRACER_UTILS_PLUGINS_HOST_FOLD_ADAPTER_IO_START_H
