// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/os_memory.h>
#include <io.h>
#include <malloc.h>
#include <windows.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <limits>

namespace dftracer::utils::memory::detail {

namespace {

constexpr std::size_t CHUNK_BITS = 64;

using ChunkBits = std::atomic<std::uint64_t>;

// The bits of the chunks lie in front of the table, in room of their own. It
// keeps the 64 KiB alignment that the system gives.
constexpr std::size_t SPARSE_HEAD = std::size_t{64} << 10;
constexpr std::size_t SPARSE_MAX =
    SPARSE_HEAD / sizeof(ChunkBits) * CHUNK_BITS * SPARSE_CHUNK;

ChunkBits& bits_of(const void* table, std::size_t chunk) noexcept {
    return const_cast<ChunkBits*>(reinterpret_cast<const ChunkBits*>(
        static_cast<const char*>(table) - SPARSE_HEAD))[chunk / CHUNK_BITS];
}

constexpr std::uint64_t chunk_bit(std::size_t chunk) noexcept {
    return std::uint64_t{1} << (chunk % CHUNK_BITS);
}

}  // namespace

void* reserve_range(std::size_t bytes) noexcept {
    MEM_ADDRESS_REQUIREMENTS where{};
    where.Alignment = HEAP_SPAN_SIZE;
    MEM_EXTENDED_PARAMETER parameter{};
    parameter.Type = MemExtendedParameterAddressRequirements;
    parameter.Pointer = &where;
    return ::VirtualAlloc2(nullptr, nullptr, bytes, MEM_RESERVE, PAGE_READWRITE,
                           &parameter, 1);
}

bool back_range(void* p, std::size_t bytes) noexcept {
    return ::VirtualAlloc(p, bytes, MEM_COMMIT, PAGE_READWRITE) != nullptr;
}

bool unback_range(void* p, std::size_t bytes) noexcept {
    return ::VirtualFree(p, bytes, MEM_DECOMMIT) != 0;
}

bool release_range(void* base, std::size_t) noexcept {
    return ::VirtualFree(base, 0, MEM_RELEASE) != 0;
}

void* move_range(void*, std::size_t, void*, std::size_t) noexcept {
    return nullptr;
}

void advise_huge_pages(void*, std::size_t) noexcept {}
void advise_small_pages(void*, std::size_t) noexcept {}

void* map_table(std::size_t bytes) noexcept {
    return ::VirtualAlloc(nullptr, bytes, MEM_RESERVE | MEM_COMMIT,
                          PAGE_READWRITE);
}

void unmap_table(void* table, std::size_t) noexcept {
    (void)::VirtualFree(table, 0, MEM_RELEASE);
}

void* map_sparse(std::size_t bytes) noexcept {
    if (bytes > SPARSE_MAX) return nullptr;
    // Whole chunks, as the last one is backed whole too.
    const std::size_t chunks = (bytes + SPARSE_CHUNK - 1) / SPARSE_CHUNK;
    void* raw = ::VirtualAlloc(nullptr, SPARSE_HEAD + chunks * SPARSE_CHUNK,
                               MEM_RESERVE, PAGE_READWRITE);
    if (raw == nullptr) return nullptr;
    if (!back_range(raw, SPARSE_HEAD)) {
        (void)::VirtualFree(raw, 0, MEM_RELEASE);
        return nullptr;
    }
    return static_cast<char*>(raw) + SPARSE_HEAD;
}

void unmap_sparse(void* table, std::size_t) noexcept {
    (void)::VirtualFree(static_cast<char*>(table) - SPARSE_HEAD, 0,
                        MEM_RELEASE);
}

bool back_sparse(void* table, std::size_t offset, std::size_t bytes) noexcept {
    const std::size_t last = (offset + bytes - 1) / SPARSE_CHUNK;
    for (std::size_t chunk = offset / SPARSE_CHUNK; chunk <= last; ++chunk) {
        const std::size_t at = chunk * SPARSE_CHUNK;
        if (is_sparse_backed(table, at)) continue;
        if (!back_range(static_cast<char*>(table) + at, SPARSE_CHUNK))
            return false;
        // After the pages, so who sees the bit can read them.
        bits_of(table, chunk)
            .fetch_or(chunk_bit(chunk), std::memory_order_release);
    }
    return true;
}

bool is_sparse_backed(const void* table, std::size_t offset) noexcept {
    const std::size_t chunk = offset / SPARSE_CHUNK;
    return (bits_of(table, chunk).load(std::memory_order_acquire) &
            chunk_bit(chunk)) != 0;
}

void* c_library_allocate(std::size_t size, std::size_t align) noexcept {
    return ::_aligned_malloc(size, align);
}

void c_library_free(void* p) noexcept { ::_aligned_free(p); }

std::size_t page_size() noexcept {
    SYSTEM_INFO info{};
    ::GetSystemInfo(&info);
    return info.dwPageSize;
}

std::size_t online_processors() noexcept {
    return std::max<std::size_t>(
        ::GetActiveProcessorCount(ALL_PROCESSOR_GROUPS), 1);
}

std::ptrdiff_t write_some(int fd, std::string_view text) noexcept {
    return ::_write(fd, text.data(),
                    static_cast<unsigned>(std::min<std::size_t>(
                        text.size(), std::numeric_limits<int>::max())));
}

void describe_site(std::uintptr_t site, char* out,
                   std::size_t capacity) noexcept {
    HMODULE module = nullptr;
    wchar_t wide[MAX_PATH];
    char file[3 * MAX_PATH];
    int size = 0;
    if (::GetModuleHandleExW(GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
                                 GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                             reinterpret_cast<const wchar_t*>(site),
                             &module) != 0) {
        const DWORD units = ::GetModuleFileNameW(module, wide, MAX_PATH);
        size = ::WideCharToMultiByte(CP_UTF8, 0, wide, static_cast<int>(units),
                                     file, static_cast<int>(sizeof(file)),
                                     nullptr, nullptr);
    }
    const std::uintptr_t base =
        size != 0 ? reinterpret_cast<std::uintptr_t>(module) : 0;
    std::snprintf(out, capacity, "%.*s%s0x%llx", size, file,
                  size != 0 ? "+" : "",
                  static_cast<unsigned long long>(site - base));
}

}  // namespace dftracer::utils::memory::detail
