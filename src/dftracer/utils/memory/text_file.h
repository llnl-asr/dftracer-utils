// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_TEXT_FILE_H
#define DFTRACER_UTILS_MEMORY_TEXT_FILE_H

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <span>
#include <string_view>

namespace dftracer::utils::memory::detail {

/// A small text file of the kernel, such as /proc/meminfo, open for reading.
/// This library links no library of ours, so it cannot use dstd::File.
class TextFile {
   public:
    /// Opens the path that is @p dir followed by @p leaf. errno says why a file
    /// is not open.
    explicit TextFile(std::string_view dir,
                      std::string_view leaf = {}) noexcept {
        char path[4096];
        if (dir.size() + leaf.size() >= sizeof(path)) {
            errno = ENAMETOOLONG;
            return;
        }
        *std::copy(leaf.begin(), leaf.end(),
                   std::copy(dir.begin(), dir.end(), path)) = '\0';
        file_ = std::fopen(path, "r");
    }
    ~TextFile() {
        if (file_) std::fclose(file_);
    }
    TextFile(const TextFile&) = delete;
    TextFile& operator=(const TextFile&) = delete;

    bool is_open() const noexcept { return file_ != nullptr; }

    /// Puts the next line with its newline in @p buffer, or the next part of a
    /// line that is longer, with a '\0' after it, and sets @p line to it. False
    /// at the end and when the file is not open.
    bool next_line(std::span<char> buffer, std::string_view& line) noexcept {
        if (!file_ ||
            !std::fgets(buffer.data(), static_cast<int>(buffer.size()), file_))
            return false;
        line = buffer.data();
        return true;
    }

    /// The next bytes of the file, 0 at the end and when it is not open.
    std::size_t read(std::span<char> out) noexcept {
        return file_ ? std::fread(out.data(), 1, out.size(), file_) : 0;
    }

   private:
    std::FILE* file_ = nullptr;
};

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_TEXT_FILE_H
