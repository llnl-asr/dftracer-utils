// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/random.h>
#include <sys/random.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>

namespace dftracer::utils::dstd {

Result<std::uint64_t> random_bits() {
    std::uint64_t bits = 0;
    if (::getentropy(&bits, sizeof(bits)) != 0)
        return internal::errno_error(errno, "getentropy");
    return bits;
}

std::uint64_t unique_bits() noexcept {
    static std::atomic<std::uint64_t> calls{0};
    std::uint64_t bits = hash::splitmix64(system_now_ns());
    bits = hash::splitmix64(bits ^ static_cast<std::uint64_t>(::getpid()));
    bits = hash::splitmix64(bits ^ reinterpret_cast<std::uintptr_t>(&calls));
    return hash::splitmix64(bits ^
                            calls.fetch_add(1, std::memory_order_relaxed));
}

}  // namespace dftracer::utils::dstd
