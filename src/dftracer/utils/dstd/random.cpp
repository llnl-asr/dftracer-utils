// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/random.h>

#include <atomic>

namespace dftracer::utils::dstd {

std::uint64_t unique_bits() noexcept {
    static std::atomic<std::uint64_t> calls{0};
    std::uint64_t bits = hash::splitmix64(system_now_ns());
    bits = hash::splitmix64(bits ^ internal::process_id());
    bits = hash::splitmix64(bits ^ reinterpret_cast<std::uintptr_t>(&calls));
    return hash::splitmix64(bits ^
                            calls.fetch_add(1, std::memory_order_relaxed));
}

}  // namespace dftracer::utils::dstd
