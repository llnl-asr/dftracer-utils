// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MEMORY_STOPPED_AT_H
#define DFTRACER_UTILS_TESTS_MEMORY_STOPPED_AT_H

#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>

#include <atomic>
#include <thread>
#include <utility>

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES

namespace memory_test {

/// Runs a function on another thread and stops it at its first @p point, until
/// finish().
class StoppedAt {
   public:
    template <class Body>
    StoppedAt(dftracer::utils::memory::detail::CapProbe point, Body body) {
        stop_point = point;
        is_stopped.store(false);
        may_go.store(false);
        dftracer::utils::memory::detail::set_cap_probe(on_probe);
        thread_ = std::thread([body = std::move(body)]() mutable {
            t_will_stop = true;
            body();
            CHECK_FALSE(t_will_stop);
            is_stopped.store(true, std::memory_order_release);
        });
        while (!is_stopped.load(std::memory_order_acquire))
            std::this_thread::yield();
    }
    ~StoppedAt() { finish(); }
    StoppedAt(const StoppedAt&) = delete;
    StoppedAt& operator=(const StoppedAt&) = delete;

    void finish() {
        if (!thread_.joinable()) return;
        may_go.store(true, std::memory_order_release);
        thread_.join();
        dftracer::utils::memory::detail::set_cap_probe(nullptr);
    }

   private:
    static void on_probe(
        dftracer::utils::memory::detail::CapProbe point) noexcept {
        if (!t_will_stop || point != stop_point) return;
        t_will_stop = false;
        is_stopped.store(true, std::memory_order_release);
        while (!may_go.load(std::memory_order_acquire))
            std::this_thread::yield();
    }

    static inline dftracer::utils::memory::detail::CapProbe stop_point{};
    static inline std::atomic<bool> is_stopped{false};
    static inline std::atomic<bool> may_go{false};
    static inline thread_local bool t_will_stop = false;
    std::thread thread_;
};

}  // namespace memory_test

#endif

#endif  // DFTRACER_UTILS_TESTS_MEMORY_STOPPED_AT_H
