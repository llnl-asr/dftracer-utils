// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_MOST_READ_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_MOST_READ_H

#include <dftracer/utils/memory/settings.h>

#include <atomic>
#include <cstddef>

namespace dftu_utils_test {

// The most that `read` gives at a request for heap memory.
class Most {
   public:
    explicit Most(std::size_t (*read)()) : before_(read()) {
        g_read = read;
        g_most.store(before_);
        dftracer::utils::memory::detail::set_request_probe(
            [](std::size_t, bool) noexcept {
                const std::size_t now = g_read();
                std::size_t most = g_most.load();
                while (now > most && !g_most.compare_exchange_weak(most, now)) {
                }
                return true;
            });
    }
    ~Most() { dftracer::utils::memory::detail::set_request_probe(nullptr); }
    Most(const Most&) = delete;
    Most& operator=(const Most&) = delete;

    // Beside those of before.
    std::size_t bytes() const { return g_most.load() - before_; }

   private:
    static inline std::atomic<std::size_t> g_most{0};
    static inline std::size_t (*g_read)() = nullptr;
    std::size_t before_;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_MOST_READ_H
