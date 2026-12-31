// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MAPPED_PAGES_H
#define DFTRACER_UTILS_TESTS_MAPPED_PAGES_H

#include <doctest/doctest.h>

#include <cstddef>

#ifdef _WIN32
#include <windows.h>
#else
#include <sys/mman.h>
#endif

namespace dftu_utils_test {

// Zeroed pages of the system. A page takes memory only once it is written.
class MappedPages {
   public:
    explicit MappedPages(std::size_t size) : size_(size) {
#ifdef _WIN32
        data_ = ::VirtualAlloc(nullptr, size, MEM_RESERVE | MEM_COMMIT,
                               PAGE_READWRITE);
        REQUIRE(data_ != nullptr);
#else
        data_ = ::mmap(nullptr, size, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANON, -1, 0);
        REQUIRE(data_ != MAP_FAILED);
#endif
    }
    ~MappedPages() {
#ifdef _WIN32
        ::VirtualFree(data_, 0, MEM_RELEASE);
#else
        ::munmap(data_, size_);
#endif
    }
    MappedPages(const MappedPages&) = delete;
    MappedPages& operator=(const MappedPages&) = delete;

    char* data() const { return static_cast<char*>(data_); }

    // From here on a read of the `size` bytes at `offset` faults.
    void forbid(std::size_t offset, std::size_t size) {
#ifdef _WIN32
        DWORD before = 0;
        REQUIRE(::VirtualProtect(data() + offset, size, PAGE_NOACCESS,
                                 &before) != 0);
#else
        REQUIRE(::mprotect(data() + offset, size, PROT_NONE) == 0);
#endif
    }

   private:
    void* data_;
    [[maybe_unused]] std::size_t size_;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_MAPPED_PAGES_H
