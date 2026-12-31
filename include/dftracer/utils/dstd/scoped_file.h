// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_SCOPED_FILE_H
#define DFTRACER_UTILS_DSTD_SCOPED_FILE_H

#include <cstdio>

namespace dftracer::utils::dstd {

/// Move-only owner of a FILE* that fcloses it on destruction. A null handle
/// closes nothing.
class ScopedFile {
   public:
    ScopedFile() = default;
    explicit ScopedFile(std::FILE* f) noexcept : f_(f) {}
    ~ScopedFile() { reset(); }

    ScopedFile(ScopedFile&& other) noexcept : f_(other.f_) {
        other.f_ = nullptr;
    }
    ScopedFile& operator=(ScopedFile&& other) noexcept {
        if (this != &other) {
            reset(other.f_);
            other.f_ = nullptr;
        }
        return *this;
    }

    ScopedFile(const ScopedFile&) = delete;
    ScopedFile& operator=(const ScopedFile&) = delete;

    /// Closes the current file, if any, and adopts @p f.
    void reset(std::FILE* f = nullptr) noexcept {
        if (f_) std::fclose(f_);
        f_ = f;
    }

    std::FILE* release() noexcept {
        std::FILE* f = f_;
        f_ = nullptr;
        return f;
    }

    std::FILE* get() const noexcept { return f_; }
    explicit operator bool() const noexcept { return f_ != nullptr; }

   private:
    std::FILE* f_ = nullptr;
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_SCOPED_FILE_H
