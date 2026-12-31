// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <doctest/doctest.h>
#include <malloc.h>
#include <memory/fresh_process.h>
#include <stdlib.h>
#include <sys/wait.h>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <latch>
#include <thread>
#include <vector>

namespace {

constexpr int THREADS = 8;
// A third to a half of the runs trap with the malloc of the C library.
constexpr int RUNS = 6;
constexpr std::size_t THREAD_BYTES = std::size_t{600} << 20;

// Fills only the end, so the memory grows by GB and few pages are touched.
void* make(unsigned way, std::size_t size) {
    constexpr std::size_t FILLED = 600;
    void* block = nullptr;
    switch (way % 5) {
        case 0:
            block = malloc(size);
            break;
        case 1:
            return calloc(1, FILLED);
        case 2:
            block = realloc(malloc(FILLED), size);
            break;
        case 3:
            block = aligned_alloc(64, size / 64 * 64);
            size = size / 64 * 64;
            break;
        default:
            posix_memalign(&block, 64, size);
    }
    if (block == nullptr) return nullptr;
    std::memset(static_cast<char*>(block) + size - FILLED, 0, FILLED);
    return block;
}

void grow(unsigned seed, std::latch& ready) {
    ready.arrive_and_wait();
    unsigned x = seed;
    for (std::size_t made = 0; made < THREAD_BYTES;) {
        x = x * 1664525U + 1013904223U;
        const std::size_t size = 1000 + (x >> 8) % 60000;
        if (make(x >> 28, size) == nullptr) std::abort();
        made += size;
    }
}

}  // namespace

TEST_CASE("wasm_malloc - child: threads allocate while the memory grows" *
          doctest::skip()) {
    fresh_process::announce();
    std::vector<std::thread> threads;
    std::latch ready(THREADS + 1);
    for (unsigned t = 0; t < THREADS; ++t)
        threads.emplace_back([&ready, t] { grow(t, ready); });
    ready.arrive_and_wait();
    for (std::thread& thread : threads) thread.join();
}

TEST_CASE("wasm_malloc - a new block can be written while the memory grows") {
    for (int i = 0; i < RUNS; ++i) {
        const auto child = fresh_process::run(
            "wasm_malloc - child: threads allocate while the memory grows");
        REQUIRE(child.announced);
        REQUIRE(WIFEXITED(child.status));
        REQUIRE(WEXITSTATUS(child.status) == 0);
    }
}

TEST_CASE("wasm_malloc - the replacements keep the contract of the C library") {
    // Volatile, or the compiler refuses the size. The memory ends at 8 GB.
    volatile std::size_t huge = std::size_t{1} << 40;
    volatile std::size_t two = 2;
    CHECK(calloc(huge, 4) == nullptr);
    errno = 0;
    CHECK(calloc(std::size_t{1} << 63, two) == nullptr);
    CHECK(errno == ENOMEM);

    auto* text = static_cast<char*>(malloc(100));
    REQUIRE(text != nullptr);
    std::memset(text, 'x', 100);
    text = static_cast<char*>(realloc(text, 1 << 20));
    REQUIRE(text != nullptr);
    CHECK(text[0] == 'x');
    CHECK(text[99] == 'x');
    CHECK(realloc(text, huge) == nullptr);
    CHECK(text[99] == 'x');
    text = static_cast<char*>(realloc(text, 10));
    REQUIRE(text != nullptr);
    CHECK(text[9] == 'x');
    free(text);

    void* block = nullptr;
    CHECK(posix_memalign(&block, 3, 8) == EINVAL);
    CHECK(posix_memalign(&block, 24, 8) == EINVAL);
    CHECK(posix_memalign(&block, 4096, 8) == 0);
    CHECK(reinterpret_cast<std::uintptr_t>(block) % 4096 == 0);
    free(block);

    CHECK(aligned_alloc(two + 1, 9) == nullptr);
    CHECK(aligned_alloc(64, 65) == nullptr);
    block = aligned_alloc(256, 512);
    REQUIRE(block != nullptr);
    CHECK(reinterpret_cast<std::uintptr_t>(block) % 256 == 0);
    free(block);
}

TEST_CASE("wasm_malloc - memset, memcpy and memmove write the right bytes") {
    // Volatile, or the compiler writes the instructions in place of the calls.
    void* (*volatile set)(void*, int, std::size_t) = memset;
    void* (*volatile copy)(void*, const void*, std::size_t) = memcpy;
    void* (*volatile move)(void*, const void*, std::size_t) = memmove;
    char text[] = "0123456789";
    CHECK(move(text + 2, text, 5) == text + 2);
    CHECK(std::strcmp(text, "0101234789") == 0);
    CHECK(move(text, text + 2, 5) == text);
    CHECK(std::strcmp(text, "0123434789") == 0);
    CHECK(copy(text, "ab", 2) == text);
    CHECK(set(text + 8, 'x', 2) == text + 8);
    CHECK(std::strcmp(text, "ab234347xx") == 0);
    CHECK(set(text, 'y', 0) == text);
    CHECK(text[0] == 'a');
}
