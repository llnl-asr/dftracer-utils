// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file_buffer.h>
#include <dftracer/utils/dstd/os.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>

namespace dftracer::utils::dstd {

FileWriter::FileWriter(const File& file, Span<std::uint8_t> buffer,
                       std::uint64_t offset)
    : file_(file), buffer_(buffer), base_(offset) {}
Expected<void, Error> FileWriter::write(ByteView data) {
    if (failed_) return Unexpected(*failed_);
    if (data.empty()) return {};
    if (data.size() > std::numeric_limits<std::uint64_t>::max() - offset())
        return Unexpected(internal::errno_error(EINVAL, "write offset"));
    if (data.size() >= buffer_.size()) {
        const ByteView parts[] = {{buffer_.data(), used_}, data};
        auto result = file_.write_all_vectored_at(base_, parts);
        if (!result) {
            failed_ = result.error();
            return result;
        }
        base_ = offset() + data.size();
        used_ = 0;
        return {};
    }
    if (data.size() > buffer_.size() - used_) {
        auto result = flush();
        if (!result) return result;
    }
    std::memcpy(buffer_.data() + used_, data.data(), data.size());
    used_ += data.size();
    return {};
}

Expected<void, Error> FileWriter::flush() {
    if (failed_) return Unexpected(*failed_);
    auto result = file_.write_all_at(base_, {buffer_.data(), used_});
    if (!result) {
        failed_ = result.error();
        return result;
    }
    base_ += used_;
    used_ = 0;
    return result;
}

FileReader::FileReader(const File& file, Span<std::uint8_t> buffer,
                       std::uint64_t offset)
    : file_(file), buffer_(buffer), offset_(offset) {}
void FileReader::seek(std::uint64_t offset) {
    offset_ = offset;
    first_ = end_ = 0;
}
std::uint64_t FileReader::size() {
    if (size_) return *size_;
    auto result = file_.size();
    if (!result) return 0;
    size_ = *result;
    return *size_;
}

Expected<ByteView, Error> FileReader::view(std::size_t n) {
    if (n > buffer_.size())
        return Unexpected(internal::errno_error(EINVAL, "view size"));
    if (!n) return ByteView{};
    if (end_ - first_ < n) {
        end_ -= first_;
        if (end_) std::memmove(buffer_.data(), buffer_.data() + first_, end_);
        first_ = 0;
        while (end_ < n) {
            auto read = file_.read_at(offset_ + end_, buffer_.subspan(end_));
            if (!read) return Unexpected(read.error());
            if (!*read)
                return Unexpected(
                    Error(Condition::Io, "unexpected end of file"));
            end_ += *read;
        }
    }
    ByteView result(buffer_.data() + first_, n);
    first_ += n;
    offset_ += n;
    return result;
}

Expected<void, Error> FileReader::read_into(Span<std::uint8_t> out) {
    const auto count = std::min(out.size(), end_ - first_);
    if (count) std::memcpy(out.data(), buffer_.data() + first_, count);
    const auto rest = out.subspan(count);
    if (rest.empty()) {
        first_ += count;
        offset_ += count;
        return {};
    }
    // One call fills the rest of out and then refills the buffer. The buffer
    // gets bytes only after the rest of out is full, so a failure leaves it
    // as it was.
    const Span<std::uint8_t> parts[] = {rest, buffer_};
    auto read = file_.read_vectored_at(offset_ + count, parts);
    if (!read) return Unexpected(read.error());
    std::size_t buffered = 0;
    if (*read < rest.size()) {
        auto tail =
            file_.read_exact_at(offset_ + count + *read, rest.subspan(*read));
        if (!tail) return tail;
    } else {
        buffered = *read - rest.size();
    }
    first_ = 0;
    end_ = buffered;
    offset_ += out.size();
    return {};
}
}  // namespace dftracer::utils::dstd
