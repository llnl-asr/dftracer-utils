// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <unix_process.h>

#include <coroutine>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>

using namespace dftracer::utils;

namespace {

coro::CoroTask<void> idle() { co_return; }

// Called through a pointer the compiler cannot see through, so it cannot put
// the frame on the stack.
coro::CoroTask<void> (*volatile MAKE_IDLE)() = idle;

// Writes `label` and `value` in hex to stderr without allocating.
void write_hex(dstd::StringView label, std::uint64_t value) {
    static const char DIGITS[] = "0123456789abcdef";
    char text[64];
    std::size_t at = 0;
    for (const char c : label) text[at++] = c;
    text[at++] = '0';
    text[at++] = 'x';
    for (int shift = 60; shift >= 0; shift -= 4) {
        text[at++] = DIGITS[(value >> shift) & 0xf];
    }
    text[at++] = '\n';
    ssize_t written = ::write(STDERR_FILENO, text, static_cast<unsigned>(at));
    (void)written;
}

// The fault address does not tell a jump through the poison from a crash on
// stale bytes: x86-64 reports 0 for a non-canonical address such as the
// poison. The child prints the frame's resume word instead.
void report_fault(int) { ::_exit(70); }

}  // namespace

TEST_CASE("frames are charged to the task's pool") {
    memory::PoolHandle pool =
        memory::detail::Manager::get().root().child("frames");
    REQUIRE(pool);
    {
        memory::detail::Scope scope{*pool};
        coro::CoroTask<void> task = MAKE_IDLE();
        CHECK(pool->blocks() == 1);
        CHECK(pool->live() > 0);
    }
    CHECK(pool->blocks() == 0);
    CHECK(pool->live() == 0);
}

TEST_CASE("a resumed destroyed frame child" * doctest::skip()) {
    fresh_process::announce();
    std::signal(SIGSEGV, report_fault);
#ifndef _WIN32
    std::signal(SIGBUS, report_fault);
#endif
    std::coroutine_handle<> handle;
    {
        coro::CoroTask<void> task = MAKE_IDLE();
        handle = task.handle();
    }
    std::uint64_t resume_word = 0;
    std::memcpy(&resume_word, handle.address(), sizeof(resume_word));
    write_hex("resume word ", resume_word);
    handle.resume();
}

TEST_CASE("a resumed destroyed frame crashes in debug mode") {
    ::setenv("DFTRACER_UTILS_MEMORY_DEBUG", "1", 1);
    auto result = fresh_process::run("a resumed destroyed frame child");
    ::unsetenv("DFTRACER_UTILS_MEMORY_DEBUG");
    REQUIRE(result.announced);
    CHECK(WIFEXITED(result.status));
    CHECK(WEXITSTATUS(result.status) == 70);
    CHECK(result.output.find("resume word 0xdddddddddddddddd") !=
          dstd::String::npos);
}
