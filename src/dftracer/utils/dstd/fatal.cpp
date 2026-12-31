// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <cstdlib>
#include <cstring>

namespace dftracer::utils::dstd {

void fatal(StringView what, StringView detail) noexcept {
    const int fd = memory::detail::fatal_fd();
    // One write, so two threads do not mix their lines. A text that does not
    // fit goes out in parts.
    char line[4096];
    std::size_t size = 0;
    for (const StringView part :
         {StringView("dftracer-utils fatal: "), what,
          StringView(detail.empty() ? "" : ": "), detail, StringView("\n")}) {
        if (part.empty()) continue;
        if (part.size() > sizeof(line) - size) {
            (void)internal::write_all(fd, StringView(line, size));
            size = 0;
        }
        if (part.size() > sizeof(line)) {
            (void)internal::write_all(fd, part);
            continue;
        }
        std::memcpy(line + size, part.data(), part.size());
        size += part.size();
    }
    (void)internal::write_all(fd, StringView(line, size));
    internal::write_backtrace(fd);
    std::abort();
}

}  // namespace dftracer::utils::dstd
