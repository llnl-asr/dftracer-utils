// SPDX-License-Identifier: MIT
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>

namespace dftracer::utils::runtime::io {

namespace {

// These block in a call that no cancel ends, so a shutdown must not wait for
// them.
bool outlasts_cancel(IoOpKind kind) noexcept {
    return kind == IoOpKind::Connect || kind == IoOpKind::Waitid ||
           kind == IoOpKind::FutexWait || kind == IoOpKind::FutexWaitv;
}

}  // namespace

ThreadPoolFileOps::ThreadPoolFileOps(std::size_t pool_size,
                                     unsigned batch_threshold,
                                     IoPoolOptions pool_options)
    : pool_(pool_size, batch_threshold, pool_options) {}

void ThreadPoolFileOps::submit(IoOp& op) {
    if (!outlasts_cancel(op.kind)) pool_.begin_tracked();
    pool_.submit([this, &op] {
        // The completion may end the operation.
        const bool tracked = !outlasts_cancel(op.kind);
        execute(op);
        if (tracked) pool_.end_tracked();
    });
}

void ThreadPoolFileOps::execute(IoOp& op) noexcept {
    op.result = run_until_cancel(op, pool_);
    op.complete(op);
}

std::size_t ThreadPoolFileOps::poll(int /*timeout_ms*/) {
    return pool_.flush();
}

int ThreadPoolFileOps::flush() { return static_cast<int>(pool_.flush()); }

void ThreadPoolFileOps::cancel_pending() {
    pool_.cancel();
    end_blocking_calls(pool_);
}

}  // namespace dftracer::utils::runtime::io
