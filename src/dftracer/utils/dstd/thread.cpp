// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/thread_probe.h>
#include <dftracer/utils/memory/detail/heap.h>

#include <atomic>
#include <cerrno>
#include <cstring>
#include <new>

namespace dftracer::utils::dstd {

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
namespace {
std::atomic<int> g_skipped_creates{0};
std::atomic<int> g_failing_creates{0};

bool take_one(std::atomic<int>& left) noexcept {
    int n = left.load(std::memory_order_relaxed);
    while (n > 0 &&
           !left.compare_exchange_weak(n, n - 1, std::memory_order_relaxed)) {
    }
    return n > 0;
}

bool take_create_failure() noexcept {
    return !take_one(g_skipped_creates) && take_one(g_failing_creates);
}
}  // namespace

void detail::fail_thread_creates(int count, int skip) noexcept {
    g_skipped_creates.store(skip, std::memory_order_relaxed);
    g_failing_creates.store(count, std::memory_order_relaxed);
}
#endif

namespace {

struct Trampoline {
    void (*run)(void*);
    void* arg;
};

}  // namespace

void Thread::run_start(void* raw) noexcept {
    UniquePtr<Trampoline> t(static_cast<Trampoline*>(raw));
    t->run(t->arg);
}

std::size_t Thread::Id::hash() const noexcept {
    if (!set_) return 0;
    // pthread_t is an integer on Linux and a pointer on macOS, and on both a
    // handle equals another under pthread_equal only when the bytes match.
    static_assert(sizeof(NativeId) <= sizeof(std::uint64_t));
    std::uint64_t bits = 0;
    std::memcpy(&bits, &id_, sizeof(id_));
    return static_cast<std::size_t>(hash::splitmix64(bits));
}

Thread& Thread::operator=(Thread&& other) noexcept {
    if (this != &other) {
        join();
        handle_ = other.handle_;
        joinable_ = other.joinable_;
        other.joinable_ = false;
    }
    return *this;
}

int Thread::create(void (*run)(void*), void* arg,
                   std::size_t stack_size) noexcept {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    if (take_create_failure()) return EAGAIN;
#endif
    void* raw = memory::detail::try_allocate_kept(sizeof(Trampoline),
                                                  alignof(Trampoline));
    if (raw == nullptr) return ENOMEM;
    auto* t = ::new (raw) Trampoline{run, arg};
    const int rc = create_native(t, stack_size);
    if (rc != 0) {
        t->~Trampoline();
        memory::detail::deallocate(t, sizeof(Trampoline));
        return rc;
    }
    joinable_ = true;
    return 0;
}

Error Thread::make_error(int rc) {
    // A constant text: a formatted one allocates, and that would replace the
    // heap's reason for the refusal.
    if (rc == ENOMEM)
        return Error::from_format<"cannot create a thread: out of memory">(
            Condition::OutOfMemory);
    return Error::from_format<"cannot create a thread: {}">(
        Condition::Internal, internal::errno_text(rc));
}

void Thread::launch(void (*run)(void*), void* arg, std::size_t stack_size) {
    const int rc = create(run, arg, stack_size);
    if (rc != 0) {
        char detail[32];
        const FmtResult text = fmt_to<"error {}">(detail, sizeof(detail), rc);
        fatal("cannot create a thread", {detail, text.size});
    }
}

}  // namespace dftracer::utils::dstd
