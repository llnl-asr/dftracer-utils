// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_OS_MEMORY_H
#define DFTRACER_UTILS_MEMORY_OS_MEMORY_H

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace dftracer::utils::memory::detail {

/// Whether @ref move_range can grow a range without a copy.
#if defined(__linux__)
inline constexpr bool OS_MOVES_RANGES = true;
#else
inline constexpr bool OS_MOVES_RANGES = false;
#endif

/// Whether addresses cost next to nothing until they are backed, so that a huge
/// block takes more of them than it needs and grows in its place.
#ifdef _WIN32
inline constexpr bool OS_RESERVES_AHEAD = true;
#else
inline constexpr bool OS_RESERVES_AHEAD = false;
#endif

/// Addresses for @p bytes, aligned to HEAP_SPAN_SIZE. Null when the system
/// refuses. Only what @ref back_range backed may be used.
void* reserve_range(std::size_t bytes) noexcept;

/// Makes a part of a reserved range usable; a page new to it reads zero, and
/// one that is backed already keeps its bytes. False changes nothing. Unix
/// backs a page at its first use.
#ifdef _WIN32
bool back_range(void* p, std::size_t bytes) noexcept;
#else
inline bool back_range(void*, std::size_t) noexcept { return true; }
#endif

/// Gives the memory of a part of a reserved range back and keeps its addresses.
/// Until the next @ref back_range it may not be read.
bool unback_range(void* p, std::size_t bytes) noexcept;

/// Ends the whole range that @ref reserve_range gave. @p bytes is its size.
bool release_range(void* base, std::size_t bytes) noexcept;

/// Grows a whole range to @p new_bytes with its contents, in its place when
/// @p target is null, else over the reserved range @p target of that size. Null
/// when the system refuses, and always without OS_MOVES_RANGES.
void* move_range(void* base, std::size_t old_bytes, void* target,
                 std::size_t new_bytes) noexcept;

/// Asks for transparent huge pages, or for none. A hint, and only on Linux.
void advise_huge_pages(void* base, std::size_t bytes) noexcept;
void advise_small_pages(void* base, std::size_t bytes) noexcept;

/// Zeroed memory for a table of this library, all of it usable. Null when the
/// system refuses.
void* map_table(std::size_t bytes) noexcept;
void unmap_table(void* table, std::size_t bytes) noexcept;

/// A part of a sparse table that is backed as one.
inline constexpr std::size_t SPARSE_CHUNK = std::size_t{1} << 20;

/// A zeroed table of which few pages are used. Null when the system refuses.
/// @ref back_sparse comes before the first store in a chunk and
/// @ref is_sparse_backed before a read; a chunk that is not backed counts as
/// zeros. Safe from any thread.
void* map_sparse(std::size_t bytes) noexcept;
void unmap_sparse(void* table, std::size_t bytes) noexcept;
#ifdef _WIN32
bool back_sparse(void* table, std::size_t offset, std::size_t bytes) noexcept;
bool is_sparse_backed(const void* table, std::size_t offset) noexcept;
#else
inline bool back_sparse(void*, std::size_t, std::size_t) noexcept {
    return true;
}
inline bool is_sparse_backed(const void*, std::size_t) noexcept { return true; }
#endif

/// A block of the C library, aligned to @p align, a power of two of at least
/// the size of a pointer. Null when there is no memory.
void* c_library_allocate(std::size_t size, std::size_t align) noexcept;
void c_library_free(void* p) noexcept;

std::size_t page_size() noexcept;
/// At least 1.
std::size_t online_processors() noexcept;

/// Writes the start of @p text to the file descriptor @p fd and returns how
/// many bytes, or a number below 1 on an error.
std::ptrdiff_t write_some(int fd, std::string_view text) noexcept;

/// The name of the code address @p site for a report, as text that ends with a
/// '\0'. May allocate from the C library.
void describe_site(std::uintptr_t site, char* out,
                   std::size_t capacity) noexcept;

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_OS_MEMORY_H
