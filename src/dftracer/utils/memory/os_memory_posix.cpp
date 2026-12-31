// SPDX-License-Identifier: MIT
#include <cxxabi.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/os_memory.h>
#include <dlfcn.h>
#include <sys/mman.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if defined(__linux__)
#include <sys/syscall.h>
#endif

#if defined(__SANITIZE_THREAD__)
#define DFTRACER_UTILS_MEMORY_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define DFTRACER_UTILS_MEMORY_TSAN 1
#endif
#endif

namespace dftracer::utils::memory::detail {

namespace {

// The heap maps with system calls, not the libc symbols. A tracer that wraps
// munmap (DFTracer) allocates in its wrapper and reaches this heap again.
// ThreadSanitizer forgets a range's history only through the libc calls it
// intercepts, so a sanitized build uses those. macOS has no syscall().
#if defined(__linux__) && !defined(DFTRACER_UTILS_MEMORY_TSAN)
void* os_mmap(void* addr, std::size_t bytes, int flags) noexcept {
    return reinterpret_cast<void*>(::syscall(
        SYS_mmap, addr, bytes, PROT_READ | PROT_WRITE, flags, -1, off_t{0}));
}
int os_munmap(void* addr, std::size_t bytes) noexcept {
    return static_cast<int>(::syscall(SYS_munmap, addr, bytes));
}
[[maybe_unused]] int os_madvise(void* addr, std::size_t bytes,
                                int advice) noexcept {
    return static_cast<int>(::syscall(SYS_madvise, addr, bytes, advice));
}
#else
void* os_mmap(void* addr, std::size_t bytes, int flags) noexcept {
    return ::mmap(addr, bytes, PROT_READ | PROT_WRITE, flags, -1, 0);
}
int os_munmap(void* addr, std::size_t bytes) noexcept {
    return ::munmap(addr, bytes);
}
[[maybe_unused]] int os_madvise(void* addr, std::size_t bytes,
                                int advice) noexcept {
    return ::madvise(addr, bytes, advice);
}
#endif

void* map_or_null(std::size_t bytes, int more_flags = 0) noexcept {
    void* raw = os_mmap(nullptr, bytes, MAP_PRIVATE | MAP_ANON | more_flags);
    return raw == MAP_FAILED ? nullptr : raw;
}

}  // namespace

#if defined(__EMSCRIPTEN__)
// Its munmap refuses a part of a mapping, so a range cut to its alignment would
// stay for good.
void* reserve_range(std::size_t bytes) noexcept {
    void* base = c_library_allocate(bytes, HEAP_SPAN_SIZE);
    return base == nullptr ? nullptr : std::memset(base, 0, bytes);
}

bool release_range(void* base, std::size_t) noexcept {
    c_library_free(base);
    return true;
}
#else
void* reserve_range(std::size_t bytes) noexcept {
    constexpr std::uintptr_t MASK = HEAP_SPAN_SIZE - 1;
    const std::size_t total = bytes + HEAP_SPAN_SIZE;
    void* raw = map_or_null(total);
    if (raw == nullptr) return nullptr;
    const auto start = reinterpret_cast<std::uintptr_t>(raw);
    const std::uintptr_t base = (start + MASK) & ~MASK;
    if (base > start) os_munmap(raw, base - start);
    const std::uintptr_t tail = start + total - (base + bytes);
    if (tail > 0) os_munmap(reinterpret_cast<void*>(base + bytes), tail);
    return reinterpret_cast<void*>(base);
}

bool release_range(void* base, std::size_t bytes) noexcept {
    return os_munmap(base, bytes) == 0;
}
#endif

bool unback_range(void* p, std::size_t bytes) noexcept {
#if defined(__APPLE__)
    // MADV_FREE_REUSABLE leaves the pages in the resident size until the
    // kernel is short of memory, so a purge would not lower what the process
    // holds. A fresh mapping over the range frees them now.
    return os_mmap(p, bytes, MAP_FIXED | MAP_PRIVATE | MAP_ANON) != MAP_FAILED;
#else
    return os_madvise(p, bytes, MADV_DONTNEED) == 0;
#endif
}

void* move_range([[maybe_unused]] void* base,
                 [[maybe_unused]] std::size_t old_bytes,
                 [[maybe_unused]] void* target,
                 [[maybe_unused]] std::size_t new_bytes) noexcept {
#if defined(__linux__)
    void* moved = target == nullptr
                      ? ::mremap(base, old_bytes, new_bytes, 0)
                      : ::mremap(base, old_bytes, new_bytes,
                                 MREMAP_MAYMOVE | MREMAP_FIXED, target);
    if (moved != MAP_FAILED) return moved;
#endif
    return nullptr;
}

void advise_huge_pages([[maybe_unused]] void* base,
                       [[maybe_unused]] std::size_t bytes) noexcept {
#if defined(__linux__) && defined(MADV_HUGEPAGE)
    os_madvise(base, bytes, MADV_HUGEPAGE);
#endif
}

void advise_small_pages([[maybe_unused]] void* base,
                        [[maybe_unused]] std::size_t bytes) noexcept {
#if defined(__linux__) && defined(MADV_NOHUGEPAGE)
    os_madvise(base, bytes, MADV_NOHUGEPAGE);
#endif
}

void* map_table(std::size_t bytes) noexcept { return map_or_null(bytes); }

void unmap_table(void* table, std::size_t bytes) noexcept {
    os_munmap(table, bytes);
}

void* map_sparse(std::size_t bytes) noexcept {
    return map_or_null(bytes, MAP_NORESERVE);
}

void unmap_sparse(void* table, std::size_t bytes) noexcept {
    os_munmap(table, bytes);
}

// posix_memalign, not aligned_alloc: aligned_alloc rounds the size up to the
// alignment, and the slack would hide an overrun from ASan.
void* c_library_allocate(std::size_t size, std::size_t align) noexcept {
    void* p = nullptr;
    return ::posix_memalign(&p, align, size) == 0 ? p : nullptr;
}

void c_library_free(void* p) noexcept { std::free(p); }

std::size_t page_size() noexcept {
    static const auto bytes = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    return bytes;
}

std::size_t online_processors() noexcept {
    const long n = ::sysconf(_SC_NPROCESSORS_ONLN);
    return static_cast<std::size_t>(n > 0 ? n : 1);
}

std::ptrdiff_t write_some(int fd, std::string_view text) noexcept {
    ssize_t n;
    do {
        n = ::write(fd, text.data(), text.size());
    } while (n < 0 && errno == EINTR);
    return n;
}

void describe_site(std::uintptr_t site, char* out,
                   std::size_t capacity) noexcept {
    Dl_info info{};
    void* address = reinterpret_cast<void*>(site);
    if (::dladdr(address, &info) == 0) {
        std::snprintf(out, capacity, "0x%llx",
                      static_cast<unsigned long long>(site));
        return;
    }
    if (info.dli_sname != nullptr) {
        int status = 0;
        char* name =
            abi::__cxa_demangle(info.dli_sname, nullptr, nullptr, &status);
        std::snprintf(
            out, capacity, "%s+0x%llx",
            status == 0 && name != nullptr ? name : info.dli_sname,
            static_cast<unsigned long long>(
                site - reinterpret_cast<std::uintptr_t>(info.dli_saddr)));
        std::free(name);
        return;
    }
    std::snprintf(out, capacity, "%s+0x%llx",
                  info.dli_fname != nullptr ? info.dli_fname : "?",
                  static_cast<unsigned long long>(
                      site - reinterpret_cast<std::uintptr_t>(info.dli_fbase)));
}

}  // namespace dftracer::utils::memory::detail
