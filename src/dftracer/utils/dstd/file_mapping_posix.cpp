// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file_mapping.h>
#include <dftracer/utils/dstd/os.h>
#include <sys/mman.h>
#include <unistd.h>

#include <cerrno>

namespace dftracer::utils::dstd {

FileMapping::~FileMapping() {
    if (!bytes_.empty())
        (void)::munmap(const_cast<std::uint8_t*>(bytes_.data()), bytes_.size());
}

namespace {

Expected<Span<const std::uint8_t>, Error> map(const File& file, int sharing,
                                              std::uint64_t offset,
                                              std::size_t size) {
    void* const start =
        ::mmap(nullptr, size, PROT_READ, sharing, file.native_handle(),
               static_cast<off_t>(offset));
    if (start == MAP_FAILED)
        return Unexpected(internal::errno_error(errno, "cannot map the file"));
    return Span<const std::uint8_t>(static_cast<const std::uint8_t*>(start),
                                    size);
}

}  // namespace

Expected<FileMapping, Error> FileMapping::open(const File& file,
                                               std::size_t size) {
    const auto bytes = map(file, MAP_PRIVATE, 0, size);
    if (!bytes) return Unexpected(bytes.error());
    (void)::madvise(const_cast<std::uint8_t*>(bytes->data()), size,
                    MADV_SEQUENTIAL);
    return FileMapping(*bytes);
}

Expected<FileMapping, Error> FileMapping::open_part(const File& file,
                                                    std::uint64_t offset,
                                                    std::size_t size) {
    const auto bytes = map(file, MAP_SHARED, offset, size);
    if (!bytes) return Unexpected(bytes.error());
    return FileMapping(*bytes);
}

std::size_t FileMapping::alignment() noexcept {
    static const long page = ::sysconf(_SC_PAGESIZE);
    return page > 0 ? static_cast<std::size_t>(page) : 4096;
}

}  // namespace dftracer::utils::dstd
