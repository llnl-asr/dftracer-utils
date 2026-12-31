// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/constants.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <unix_process.h>

#include <cstddef>
#include <cstdlib>
#include <new>

using namespace dftracer::utils;

namespace {

constexpr const char* CHILD_CASE =
    "exit hook order: a shutdown hook frees a pool block at exit";

constexpr const char* OFF_MEANWHILE_CASE =
    "exit hook order: the check goes off while the manager is made";

constexpr const char* OFF_CASE =
    "exit hook order: the check is off before the first allocation";

constexpr std::size_t HELD_BYTES = 4096;

struct Held {
    memory::PoolHandle pool;
    void* block = nullptr;
};

Held& held() {
    static Held value;
    return value;
}

void hold() {
    Held& h = held();
    h.pool = memory::detail::Manager::get().root().child(
        "held", memory::PoolKind::Results);
    REQUIRE(h.pool);
    h.block =
        memory::detail::allocate_at(HELD_BYTES, alignof(std::max_align_t),
                                    *h.pool, DFTRACER_UTILS_RETURN_ADDRESS());
}

void release() noexcept {
    Held& h = held();
    if (h.block == nullptr) return;
    memory::detail::deallocate(h.block);
    h.block = nullptr;
}

}  // namespace

TEST_CASE("exit hook order: a shutdown hook frees a pool block at exit" *
          doctest::skip()) {
    fresh_process::announce();
    // Arming shutdown first puts its registration before the exit check's, so
    // only a check that runs the hooks itself reaches a zero count here.
    dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches, &release);
    hold();
    memory::detail::set_exit_check(true);
}

TEST_CASE("exit hook order: the exit check runs the shutdown hooks first") {
    auto result = fresh_process::run(CHILD_CASE);
    REQUIRE(result.announced);
    CHECK(result.output.find("exit check failed") == dstd::StringView::npos);
    CHECK(WIFEXITED(result.status));
    CHECK(WEXITSTATUS(result.status) == 0);
}

TEST_CASE("exit hook order: the check is off before the first allocation" *
          doctest::skip()) {
    fresh_process::announce();
    memory::detail::set_exit_check(false);
    hold();
}

TEST_CASE("exit hook order: the check goes off while the manager is made" *
          doctest::skip()) {
    fresh_process::announce();
    memory::detail::set_cap_probe([](memory::detail::CapProbe point) noexcept {
        if (point == memory::detail::CapProbe::ManagerMade)
            memory::detail::set_exit_check(false);
    });
    hold();
}

TEST_CASE("exit hook order: a check turned off early stays off") {
    ::setenv(memory::detail::constants::EXIT_CHECK_ENV, "1", 1);
    for (const char* child : {OFF_CASE, OFF_MEANWHILE_CASE}) {
        CAPTURE(child);
        const auto result = fresh_process::run(child);
        CHECK(result.ok());
        CHECK(result.output.find("exit check failed") ==
              dstd::StringView::npos);
    }
}

namespace {

struct Freed {
    memory::PoolHandle pool = memory::detail::Manager::get().root().child(
        "freed", memory::PoolKind::Results);
    void* block =
        memory::detail::allocate_at(HELD_BYTES, alignof(std::max_align_t),
                                    *pool, DFTRACER_UTILS_RETURN_ADDRESS());
    ~Freed() { memory::detail::deallocate(block); }
};

}  // namespace

TEST_CASE("exit hook order: a thread_local and a process object hold blocks" *
          doctest::skip()) {
    fresh_process::announce();
    memory::detail::set_exit_check(true);
    static thread_local Freed freed;
    CHECK(freed.block != nullptr);
    // A leak checker finds the block through this variable.
    static void* kept = nullptr;
    memory::detail::run_for_process(
        [](void* to) {
            *static_cast<void**>(to) = memory::detail::allocate(HELD_BYTES, 16);
        },
        &kept);
    CHECK(kept != nullptr);
}

TEST_CASE("exit hook order: only blocks that nothing frees fail the check") {
    const auto result = fresh_process::run(
        "exit hook order: a thread_local and a process object hold blocks");
    CHECK(result.ok());
    CHECK(result.output.find("exit check failed") == dstd::StringView::npos);
}
