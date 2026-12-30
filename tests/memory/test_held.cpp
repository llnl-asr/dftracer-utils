// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <unistd.h>

#include <cstddef>
#include <thread>
#include <utility>
#include <vector>

using namespace dftracer::utils::memory;
using namespace dftracer::utils::memory::detail;

namespace {

constexpr std::size_t MIB = std::size_t{1} << 20;

struct Settings {
    explicit Settings(std::size_t budget, std::size_t hard_cap = 0) {
        Config c;
        c.budget = budget;
        if (hard_cap != 0) c.hard_cap = cap_for(hard_cap);
        configure(c);
    }
    ~Settings() { configure(Config{}); }
};

Pool& root() { return Manager::get().root(); }

HeldCharge* g_held = nullptr;
Reservation* g_promise = nullptr;

}  // namespace

TEST_CASE("held bytes are in the tree and not in the promises") {
    const std::size_t admitted = admitted_reservations();
    PoolHandle pool = root().child("held", PoolKind::Scratch, {4 * MIB});
    HeldCharge held;
    PoolAccess::charge_held(held, *pool, 3 * MIB);
    CHECK(held.bytes() == 3 * MIB);
    CHECK(pool->reserved() == 3 * MIB);
    CHECK(admitted_reservations() == admitted);

    SUBCASE("they take room from the promises of others") {
        CHECK(pool->try_reserve(2 * MIB).status() == Status::OverBudget);
        CHECK(pool->try_reserve(MIB));
    }
    SUBCASE("they go past the limit of the pool") {
        PoolAccess::charge_held(held, *pool, 100 * MIB);
        CHECK(held.bytes() == 103 * MIB);
        CHECK(pool->reserved() == 103 * MIB);
    }
    SUBCASE("a part goes back and the rest stays") {
        PoolAccess::give_back(held, MIB);
        CHECK(held.bytes() == 2 * MIB);
        CHECK(pool->reserved() == 2 * MIB);
        PoolAccess::give_back(held, 100 * MIB);
        CHECK(held.bytes() == 0);
    }
    SUBCASE("a move takes the bytes along") {
        HeldCharge other = std::move(held);
        CHECK(held.bytes() == 0);
        CHECK(other.bytes() == 3 * MIB);
        held = std::move(other);
        CHECK(held.bytes() == 3 * MIB);
        CHECK(pool->reserved() == 3 * MIB);
    }
    held = HeldCharge{};
    CHECK(pool->reserved() == 0);
    CHECK(admitted_reservations() == admitted);
}

TEST_CASE("a promise becomes held without leaving the tree") {
    const std::size_t admitted = admitted_reservations();
    PoolHandle pool = root().child("held", PoolKind::Scratch, {8 * MIB});
    Reservation promise = pool->try_reserve(6 * MIB);
    REQUIRE(promise);
    HeldCharge held;
    PoolAccess::to_held(held, promise, 2 * MIB);
    CHECK(held.bytes() == 2 * MIB);
    CHECK(promise.bytes() == 4 * MIB);
    CHECK(pool->reserved() == 6 * MIB);
    CHECK(admitted_reservations() == admitted + 4 * MIB);
    // At most what the promise has.
    PoolAccess::to_held(held, promise, 100 * MIB);
    CHECK(held.bytes() == 6 * MIB);
    CHECK(promise.bytes() == 0);
    CHECK(pool->reserved() == 6 * MIB);
    CHECK(admitted_reservations() == admitted);
    promise.release();
    CHECK(pool->reserved() == 6 * MIB);
    PoolAccess::give_back(held, held.bytes());
    CHECK(pool->reserved() == 0);
}

TEST_CASE("a held charge stops below the lock bit") {
    PoolHandle pool = root().child("held");
    const std::size_t root_before = root().reserved();
    HeldCharge held;
    PoolAccess::charge_held(held, *pool, ~std::size_t{0});
    CHECK(held.bytes() <= MAX_RESERVED);
    CHECK(held.bytes() == pool->reserved());
    PoolAccess::charge_held(held, *pool, MAX_RESERVED);
    CHECK(pool->reserved() <= MAX_RESERVED);
    CHECK(held.bytes() == pool->reserved());
    PoolAccess::give_back(held, held.bytes());
    CHECK(pool->reserved() == 0);
    CHECK(root().reserved() == root_before);
}

TEST_CASE("a held charge keeps the slot of its closed pool") {
    PoolHandle pool = root().child("held", PoolKind::Results);
    const std::uint16_t id = PoolAccess::id(*pool);
    HeldCharge held;
    PoolAccess::charge_held(held, *pool, MIB);
    pool.close();
    std::vector<PoolHandle> others;
    for (int i = 0; i < 8; ++i) {
        others.push_back(root().child("other"));
        CHECK(PoolAccess::id(*others.back()) != id);
    }
    PoolAccess::give_back(held, MIB);
}

TEST_CASE("held bytes leave the room of the hard limit") {
    trim(Mode::All);
    const Settings settings(1024 * MIB, backed_total() + 96 * MIB);
    PoolHandle pool = root().child("held");
    const std::size_t cap = reservation_cap();
    REQUIRE(cap > backed_total() + 32 * MIB);
    const std::size_t most = cap - backed_total() - 8 * MIB;
    Reservation promise = pool->try_reserve(most);
    REQUIRE(promise);
    CHECK(pool->try_reserve(16 * MIB).status() == Status::OverCap);
    HeldCharge held;
    PoolAccess::to_held(held, promise, most);
    CHECK(pool->try_reserve(16 * MIB));
}

TEST_CASE("a promise that turns held wakes a wait for the hard limit") {
    trim(Mode::All);
    const Settings settings(1024 * MIB, backed_total() + 96 * MIB);
    PoolHandle pool = root().child("held");
    const std::size_t most = reservation_cap() - backed_total() - 8 * MIB;
    REQUIRE(most > 32 * MIB);
    Reservation promise = pool->try_reserve(most);
    REQUIRE(promise);
    int resumed = 0;
    ReserveWait* wait = ReserveWait::create(
        *pool, 16 * MIB, [](void* n) noexcept { ++*static_cast<int*>(n); },
        &resumed);
    REQUIRE(wait != nullptr);
    REQUIRE(wait->push() == Status::Pending);
    CHECK(resumed == 0);
    HeldCharge held;
    PoolAccess::to_held(held, promise, most);
    CHECK(resumed == 1);
    CHECK(wait->state() == WaitState::Granted);
    wait->drop();
}

TEST_CASE("a release of held bytes wakes a wait for the pool") {
    const Settings settings(64 * MIB);
    PoolHandle pool = root().child("held", PoolKind::Scratch, {8 * MIB});
    HeldCharge held;
    PoolAccess::charge_held(held, *pool, 8 * MIB);
    int resumed = 0;
    ReserveWait* wait = ReserveWait::create(
        *pool, 4 * MIB, [](void* n) noexcept { ++*static_cast<int*>(n); },
        &resumed);
    REQUIRE(wait != nullptr);
    REQUIRE(wait->push() == Status::Pending);
    PoolAccess::give_back(held, 4 * MIB);
    CHECK(resumed == 1);
    CHECK(wait->state() == WaitState::Granted);
    wait->drop();
}

TEST_CASE("a try past the budget meets the hard limit alone") {
    trim(Mode::All);
    const Settings settings(16 * MIB, backed_total() + 96 * MIB);
    PoolHandle pool = root().child("held", PoolKind::Scratch, {8 * MIB});
    Reservation r = PoolAccess::reserve(*pool, 0);
    Admit no = PoolAccess::try_once(r, 12 * MIB, AdmitMode::Budget);
    CHECK(no.status == Status::OverBudget);
    CHECK(r.bytes() == 0);
    CHECK(PoolAccess::try_once(r, 32 * MIB, AdmitMode::PastBudget).status ==
          Status::Ok);
    CHECK(r.bytes() == 32 * MIB);
    CHECK(pool->reserved() == 32 * MIB);
    no = PoolAccess::try_once(r, 80 * MIB, AdmitMode::PastBudget);
    CHECK(no.status == Status::OverCap);
    CHECK(no.transient);
    // Past the whole limit no release helps.
    no = PoolAccess::try_once(r, reservation_cap() + 1, AdmitMode::PastBudget);
    CHECK(no.status == Status::OverCap);
    CHECK(!no.transient);
    CHECK(r.bytes() == 32 * MIB);
    CHECK(PoolAccess::try_once(r, ~std::size_t{0} / 4, AdmitMode::PastBudget)
              .status != Status::Ok);
}

TEST_CASE("files in RAM take room of the default hard limit alone") {
    trim(Mode::All);
    const Settings settings(16 * MIB);
    const std::size_t cap = reservation_cap();
    if (cap == NO_CAP) return;
    PoolHandle pool = root().child("held");
    Reservation r = PoolAccess::reserve(*pool, 0);
    ExternalSlot files = attach_external("files");
    files.set(cap);
    CHECK(PoolAccess::try_once(r, MIB, AdmitMode::PastBudget).status ==
          Status::OverCap);
    {
        const Settings explicit_cap(16 * MIB, cap);
        CHECK(PoolAccess::try_once(r, MIB, AdmitMode::PastBudget).status ==
              Status::Ok);
    }
    configure(Config{});
    files.set(0);
    CHECK(PoolAccess::try_once(r, MIB, AdmitMode::PastBudget).status ==
          Status::Ok);
}

TEST_CASE("a forked child gives inherited held bytes back in the tree") {
    PoolHandle pool = root().child("held");
    HeldCharge held;
    PoolAccess::charge_held(held, *pool, 3 * MIB);
    Reservation promise = pool->try_reserve(5 * MIB);
    REQUIRE(promise);
    g_held = &held;
    g_promise = &promise;
    const std::size_t admitted = admitted_reservations();
    static std::size_t before;
    before = admitted;
    int status = memory_test::run_in_child(
        [] {
            HeldCharge mine;
            Pool& p = root();
            const std::size_t all = p.reserved();
            PoolAccess::to_held(*g_held, *g_promise, 5 * MIB);
            if (p.reserved() != all) ::_exit(1);
            if (admitted_reservations() != before - 5 * MIB) ::_exit(2);
            PoolAccess::give_back(*g_held, 8 * MIB);
            if (p.reserved() != all - 8 * MIB) ::_exit(3);
            if (admitted_reservations() != before - 5 * MIB) ::_exit(4);
            // Nothing of the child is open, so a wait in it can end.
            if (!p.try_reserve(MIB)) ::_exit(5);
            ::_exit(0);
        },
        20);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    CHECK(admitted_reservations() == admitted);
}

TEST_CASE("many threads hold, promise and give back in one tree") {
    const std::size_t admitted = admitted_reservations();
    const std::size_t reserved = root().reserved();
    PoolHandle pool = root().child("held");
    std::vector<std::thread> threads;
    for (std::size_t t = 0; t < 4; ++t) {
        threads.emplace_back([&, t] {
            HeldCharge held;
            Reservation promise = PoolAccess::reserve(*pool, 0);
            for (std::size_t i = 0; i < 2000; ++i) {
                PoolAccess::charge_held(held, *pool, (i * 7919 + t) % MIB);
                static_cast<void>(PoolAccess::try_once(
                    promise, (i * 104729 + t) % MIB, AdmitMode::PastBudget));
                PoolAccess::to_held(held, promise, promise.bytes() / 2);
                PoolAccess::give_back(held, held.bytes() / 3);
            }
        });
    }
    for (std::thread& t : threads) t.join();
    CHECK(pool->reserved() == 0);
    CHECK(root().reserved() == reserved);
    CHECK(admitted_reservations() == admitted);
}

TEST_CASE("files in RAM and the budget take free room of the budget alone") {
    PoolHandle pool = root().child("held");
    trim(Mode::All);
    const Settings settings(64 * MIB, backed_total() + 256 * MIB);
    ExternalSlot files = attach_external("files");
    files.set(40 * MIB);
    CHECK(PoolAccess::free_room(AdmitMode::Budget) <= 24 * MIB);
    CHECK(PoolAccess::free_room(AdmitMode::PastBudget) > 64 * MIB);
    files.set(100 * MIB);
    CHECK(PoolAccess::free_room(AdmitMode::Budget) == 0);
    CHECK(PoolAccess::free_room(AdmitMode::PastBudget) > 64 * MIB);
}

TEST_CASE("the free room is what the nearer of budget and hard cap leaves") {
    PoolHandle pool = root().child("held");
    HeldCharge held;
    {
        const Settings budget(64 * MIB);
        const std::size_t before = PoolAccess::free_room(AdmitMode::Budget);
        CHECK(before <= 64 * MIB);
        PoolAccess::charge_held(held, *pool, 8 * MIB);
        CHECK(PoolAccess::free_room(AdmitMode::Budget) == before - 8 * MIB);
        PoolAccess::charge_held(held, *pool, 64 * MIB);
        CHECK(PoolAccess::free_room(AdmitMode::Budget) == 0);
    }
    PoolAccess::give_back(held, held.bytes());
    trim(Mode::All);
    const Settings cap(1024 * MIB, backed_total() + 64 * MIB);
    const std::size_t before = PoolAccess::free_room(AdmitMode::Budget);
    CHECK(before <= 64 * MIB);
    const Reservation promise = PoolAccess::reserve(*pool, 8 * MIB);
    CHECK(PoolAccess::free_room(AdmitMode::Budget) <= before - 8 * MIB);
}
