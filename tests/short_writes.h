// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_SHORT_WRITES_H
#define DFTRACER_UTILS_TESTS_SHORT_WRITES_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/runtime/io/thread_pool_backend.h>
#include <dftracer/utils/runtime/runtime.h>

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>

namespace dftu_utils_test {

/// Interrupts every second write to the disk and gives the others at most MOST
/// of their bytes, as the kernel may do for any write.
class ShortWrites final
    : public dftracer::utils::runtime::io::ThreadPoolBackend {
   public:
    static constexpr std::size_t MOST = 1000;

    void submit(dftracer::utils::runtime::io::IoOp& op) override {
        using Kind = dftracer::utils::runtime::io::IoOpKind;
        if (op.kind == Kind::Write || op.kind == Kind::Pwrite) {
            if (count_.fetch_add(1) % 2 == 0) {
                op.kind = Kind::Call;
                op.call = [](void*) noexcept -> std::int64_t {
                    errno = EINTR;
                    return -1;
                };
                interrupted.fetch_add(1);
            } else if (op.length > MOST) {
                op.length = MOST;
                cut.fetch_add(1);
            }
        }
        ThreadPoolBackend::submit(op);
    }

    /// The config of a runtime with this backend.
    static dftracer::utils::ExecutorConfig config() {
        cut = 0;
        interrupted = 0;
        return {.thread_count = 2, .io_backend_factory = [](void*) {
                    return dftracer::utils::dstd::UniquePtr<
                        dftracer::utils::runtime::io::IoBackend>(
                        dftracer::utils::dstd::make_unique<ShortWrites>());
                }};
    }

    /// The writes since the last config() that ended early.
    static inline std::atomic<int> cut{0};
    static inline std::atomic<int> interrupted{0};

   private:
    std::atomic<unsigned> count_{0};
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_SHORT_WRITES_H
