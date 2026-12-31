// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/os.h>

namespace dftracer::utils::dstd {

File::~File() {
    if (is_open()) internal::drop_handle(handle_);
}

File::File(File&& other) noexcept : handle_(other.release()) {}

File& File::operator=(File&& other) noexcept {
    if (this != &other) {
        if (is_open()) internal::drop_handle(handle_);
        handle_ = other.release();
    }
    return *this;
}

Expected<fs::FileStat, Error> File::stat() const { return stat_of(handle_); }

Expected<void, Error> File::read_exact_at(std::uint64_t offset,
                                          Span<std::uint8_t> out) const {
    std::size_t done = 0;
    while (done < out.size()) {
        auto n = read_at(offset + done, out.subspan(done));
        if (!n) return Unexpected(n.error());
        if (*n == 0) {
            return Unexpected(
                Error(Condition::Io, "read: end of file before the request"));
        }
        done += *n;
    }
    return {};
}

Expected<void, Error> File::write_all_at(std::uint64_t offset,
                                         ByteView data) const {
    std::size_t done = 0;
    while (done < data.size()) {
        auto n = write_at(offset + done, data.subspan(done));
        if (!n) return Unexpected(n.error());
        if (*n == 0)
            return Unexpected(Error(Condition::Io, "write: wrote 0 bytes"));
        done += *n;
    }
    return {};
}

Expected<void, Error> File::write_all_vectored_at(
    std::uint64_t offset, Span<const ByteView> data) const {
    std::size_t skip = 0;
    for (;;) {
        data = internal::skip_written(data, skip);
        if (data.empty()) return {};
        // The rest of a buffer that was cut goes alone.
        auto n = skip != 0 ? write_at(offset, data.front().subspan(skip))
                           : write_vectored_at(offset, data);
        if (!n) return Unexpected(n.error());
        if (*n == 0)
            return Unexpected(Error(Condition::Io, "write: wrote 0 bytes"));
        offset += *n;
        skip += *n;
    }
}

Expected<void, Error> File::advise(Advice advice) const {
    return advise(advice, 0, 0);
}

}  // namespace dftracer::utils::dstd
