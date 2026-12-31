// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/random.h>
#include <windows.h>
// After windows.h, which it needs.
#include <bcrypt.h>

#include <cerrno>

namespace dftracer::utils::dstd {

Result<std::uint64_t> random_bits() {
    std::uint64_t bits = 0;
    if (::BCryptGenRandom(nullptr, reinterpret_cast<PUCHAR>(&bits),
                          sizeof(bits), BCRYPT_USE_SYSTEM_PREFERRED_RNG) < 0)
        return internal::errno_error(EIO, "BCryptGenRandom");
    return bits;
}

}  // namespace dftracer::utils::dstd
