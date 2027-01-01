// SPDX-License-Identifier: MIT
// V8 checks memory.fill and memory.copy against a size that it keeps per
// thread. When another thread has just grown the memory, that size is too small
// and a write to a new block traps. memory.grow of 0 pages updates it. The
// compiler writes these instructions into the code, so each new block needs the
// update, and the C library fills its own blocks with the functions here.
#include <emscripten/heap.h>
#include <malloc.h>
#include <stdlib.h>
#include <string.h>

#include <cerrno>
#include <cstddef>
#include <cstdint>

namespace {

constexpr std::uint64_t WASM_PAGE_BYTES = 64 * 1024;

// The end of the memory as this thread saw it last. A global of WebAssembly
// belongs to one thread and starts as 0. A thread_local would be written before
// Emscripten sets its address, because the start of a thread allocates.
// clang-format off
__asm__(".globaltype dftu_seen_end, i64\n"
        "dftu_seen_end:\n");
// clang-format on

void see(const void* block, std::size_t size) noexcept {
    std::uint64_t seen_end;
    __asm__ volatile("global.get dftu_seen_end\nlocal.set %0" : "=r"(seen_end));
    if (std::uint64_t{reinterpret_cast<std::uintptr_t>(block)} + size <=
        seen_end) [[likely]]
        return;
    const std::size_t pages = __builtin_wasm_memory_grow(0, 0);
    if (pages == SIZE_MAX) return;
    seen_end = pages * WASM_PAGE_BYTES;
    __asm__ volatile("local.get %0\nglobal.set dftu_seen_end"
                     :
                     : "r"(seen_end));
}

void* seen(void* block, std::size_t size) noexcept {
    if (block != nullptr) see(block, size);
    return block;
}

// Shared, because a call of memmove can become a bare memory.copy. The
// instruction traps on a bad address even for 0 bytes.
void copy(void* to, const void* from, std::size_t size) noexcept {
    if (size == 0) return;
    see(to, size);
    see(from, size);
    __builtin_wasm_memory_copy(0, 0, to, from, size);
}

}  // namespace

// Weak, so that a program or a sanitizer can still bring its own. The library
// comes before the C library, whose weak ones then stay out. free is here so
// that a call of it alone does not bring in those of the C library.
[[gnu::weak]] void free(void* block) { emscripten_builtin_free(block); }

[[gnu::weak]] void* malloc(std::size_t size) {
    return seen(emscripten_builtin_malloc(size), size);
}

[[gnu::weak]] void* calloc(std::size_t count, std::size_t size) {
    // emmalloc does not check the product.
    if (size != 0 && count > SIZE_MAX / size) {
        errno = ENOMEM;
        return nullptr;
    }
    return seen(emscripten_builtin_calloc(count, size), count * size);
}

[[gnu::weak]] void* realloc(void* block, std::size_t size) {
    return seen(emscripten_builtin_realloc(block, size), size);
}

[[gnu::weak]] void* memalign(std::size_t align, std::size_t size) {
    return seen(emscripten_builtin_memalign(align, size), size);
}

[[gnu::weak]] int posix_memalign(void** block, std::size_t align,
                                 std::size_t size) {
    if (align % sizeof(void*) != 0 || align == 0 || (align & (align - 1)) != 0)
        return EINVAL;
    void* made = memalign(align, size);
    if (made == nullptr) return ENOMEM;
    *block = made;
    return 0;
}

[[gnu::weak]] void* aligned_alloc(std::size_t align, std::size_t size) {
    if (align == 0 || (align & (align - 1)) != 0 || size % align != 0) {
        errno = EINVAL;
        return nullptr;
    }
    return memalign(align, size);
}

[[gnu::weak]] void* memset(void* to, int value, std::size_t size) {
    if (size != 0) {
        see(to, size);
        __builtin_wasm_memory_fill(0, to, value, size);
    }
    return to;
}

[[gnu::weak]] void* memmove(void* to, const void* from, std::size_t size) {
    copy(to, from, size);
    return to;
}

[[gnu::weak]] void* memcpy(void* __restrict to, const void* __restrict from,
                           std::size_t size) {
    copy(to, from, size);
    return to;
}
