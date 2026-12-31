// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/random.h>
#include <sys/random.h>
#include <unistd.h>

#include <cerrno>

namespace dftracer::utils::dstd {

Result<std::uint64_t> random_bits() {
    std::uint64_t bits = 0;
    if (::getentropy(&bits, sizeof(bits)) != 0)
        return internal::errno_error(errno, "getentropy");
    return bits;
}

}  // namespace dftracer::utils::dstd
