// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/pressure.h>
#include <doctest/doctest.h>
#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>

using namespace dftracer::utils;

namespace {

// A fake /proc/self/cgroup and /sys/fs/cgroup under the working directory.
class FakeCgroup {
   public:
    explicit FakeCgroup(std::string_view listing)
        : base_(std::filesystem::current_path() /
                ("budget_cgroup_" + std::to_string(::getpid()))) {
        std::filesystem::remove_all(base_);
        file("proc", listing);
    }
    FakeCgroup(const FakeCgroup&) = delete;
    FakeCgroup& operator=(const FakeCgroup&) = delete;
    ~FakeCgroup() { std::filesystem::remove_all(base_); }

    void file(std::string_view rel, std::string_view text) {
        const std::filesystem::path path = base_ / rel;
        std::filesystem::create_directories(path.parent_path());
        std::ofstream(path) << text;
    }
    auto room() const {
        return memory::detail::read_cgroup_room((base_ / "proc").string(),
                                                (base_ / "sys").string());
    }

   private:
    std::filesystem::path base_;
};

}  // namespace

TEST_CASE("the file cache of a v2 group counts as free") {
    FakeCgroup group("0::/job/task\n");
    group.file("sys/job/task/memory.max", "1000000\n");
    group.file("sys/job/task/memory.current", "900000\n");
    CHECK(group.room() == 100000);
    group.file("sys/job/task/memory.stat",
               "anon 200000\nfile 700000\nshmem 50000\n"
               "inactive_file 400000\nactive_file 250000\n"
               "workingset_refault_file 7\n");
    CHECK(group.room() == 750000);
}

TEST_CASE("the group with the least room wins") {
    FakeCgroup group("0::/job/task\n");
    group.file("sys/job/task/memory.max", "1000000\n");
    group.file("sys/job/task/memory.current", "100000\n");
    group.file("sys/job/memory.max", "600000\n");
    group.file("sys/job/memory.current", "500000\n");
    CHECK(group.room() == 100000);
    group.file("sys/job/memory.max", "max\n");
    CHECK(group.room() == 900000);
}

TEST_CASE("the file cache of a v1 group counts as free") {
    FakeCgroup group("4:memory:/docker/abc\n0::/\n");
    group.file("sys/memory/docker/abc/memory.limit_in_bytes", "1000000\n");
    group.file("sys/memory/docker/abc/memory.usage_in_bytes", "900000\n");
    group.file("sys/memory/docker/abc/memory.stat",
               "inactive_file 1\nactive_file 2\n"
               "total_inactive_file 300000\ntotal_active_file 100000\n");
    CHECK(group.room() == 500000);
}

TEST_CASE("a full group has no room and a group with no limit has no answer") {
    FakeCgroup group("0::/\n");
    CHECK_FALSE(group.room().has_value());
    group.file("sys/memory.max", "1000000\n");
    group.file("sys/memory.current", "1000001\n");
    CHECK(group.room() == 0);
}

TEST_CASE("detection returns a nonzero value") {
    CHECK(memory::detect_available_memory() > 0);
}

TEST_CASE("auto resolves to a third of available memory with a floor") {
    // Free memory moves between calls, so bound the result by two readings.
    const std::uint64_t before = memory::detect_available_memory() / 3;
    const std::uint64_t got = memory::resolve_spill_budget(0);
    const std::uint64_t after = memory::detect_available_memory() / 3;
    CHECK(got >= memory::MIN_MEMORY_BUDGET_BYTES);
    const std::uint64_t lo = before < after ? before : after;
    const std::uint64_t hi = before < after ? after : before;
    if (hi >= memory::MIN_MEMORY_BUDGET_BYTES) {
        CHECK(got >= lo / 2);
        CHECK(got <= hi * 2);
    } else {
        CHECK(got == memory::MIN_MEMORY_BUDGET_BYTES);
    }
}

TEST_CASE("never-spill passes through") {
    CHECK(memory::resolve_spill_budget(memory::NO_SPILL_BUDGET) ==
          memory::NO_SPILL_BUDGET);
}

TEST_CASE("explicit values stay") {
    CHECK(memory::resolve_spill_budget(1) == 1);
    CHECK(memory::resolve_spill_budget(12345) == 12345);
    CHECK(memory::resolve_spill_budget(memory::MIN_MEMORY_BUDGET_BYTES / 2) ==
          memory::MIN_MEMORY_BUDGET_BYTES / 2);
}

TEST_CASE("auto follows the budget set for the process") {
    constexpr std::uint64_t MIB = std::uint64_t{1} << 20;
    const memory::Config before = memory::config();
    CHECK(memory::process_budget() == 0);
    CHECK(before.budget == 0);

    memory::Config config = before;
    config.budget = 5 * MIB;
    memory::configure(config);
    CHECK(memory::process_budget() == 5 * MIB);
    CHECK(memory::resolve_spill_budget(0) == 5 * MIB);
    CHECK(memory::resolve_spill_budget(7) == 7);
    CHECK(memory::resolve_spill_budget(memory::NO_SPILL_BUDGET) ==
          memory::NO_SPILL_BUDGET);
    CHECK(memory::automatic_budget() >= memory::MIN_MEMORY_BUDGET_BYTES);

    memory::configure(before);
    CHECK(memory::process_budget() == 0);
    CHECK(memory::resolve_spill_budget(0) >= memory::MIN_MEMORY_BUDGET_BYTES);
}
