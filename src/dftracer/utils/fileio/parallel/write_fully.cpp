// SPDX-License-Identifier: MIT
#include <dftracer/utils/fileio/parallel/write_fully.h>
#include <dftracer/utils/runtime/io/io.h>

#include <cerrno>
#include <cstddef>

namespace dftracer::utils::fileio::parallel {

coro::CoroTask<int> write_fully(dstd::NativeHandle file, dstd::ByteView data,
                                dstd::Optional<std::uint64_t> offset) {
    std::size_t done = 0;
    while (done < data.size()) {
        const auto left = data.subspan(done);
        auto writing = offset
                           ? runtime::io::pwrite(file, left.data(), left.size(),
                                                 *offset + done)
                           : runtime::io::write(file, left.data(), left.size());
        const std::int64_t n = co_await writing;
        if (n == -EINTR) continue;
        if (n <= 0) co_return n < 0 ? static_cast<int>(n) : -EIO;
        done += static_cast<std::size_t>(n);
    }
    co_return 0;
}

}  // namespace dftracer::utils::fileio::parallel
