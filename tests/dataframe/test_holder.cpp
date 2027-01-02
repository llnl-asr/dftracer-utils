// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/cap_guard.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/dataframe/internal/governor.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <scoped_env.h>
#include <testing_runtime.h>
#include <unistd.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using memory::detail::PoolAccess;

namespace {

constexpr std::uint64_t KIB = std::uint64_t{1} << 10;
constexpr std::uint64_t MIB = std::uint64_t{1} << 20;

bool on_disk() { return true; }
bool in_ram() { return false; }

// The settings of the process and the pool of one query, which is current.
struct Query {
    explicit Query(std::uint64_t budget, std::uint64_t limit = 0,
                   std::uint64_t hard_room = 0) {
        REQUIRE(common::configure_memory_from_env());
        memory::detail::trim(memory::detail::Mode::All);
        memory::Config c;
        c.budget = budget;
        if (hard_room != 0)
            c.hard_cap = cap_for(memory::detail::backed_total() + hard_room);
        memory::configure(c);
        pool = memory::root_pool().child("query", memory::PoolKind::Results,
                                         memory::Limits{limit});
        scope.emplace(*pool);
    }
    ~Query() {
        scope.reset();
        pool.close();
        memory::configure(memory::Config{});
    }
    // What a reservation can still take under the hard limit.
    static std::uint64_t hard_left() {
        const std::uint64_t cap = memory::detail::reservation_cap();
        const std::uint64_t used = memory::detail::backed_total() +
                                   memory::detail::admitted_reservations();
        return cap > used ? cap - used : 0;
    }

    memory::PoolHandle pool;
    dstd::Optional<memory::detail::Scope> scope;
};

// A holder that all its data can leave, as an operation that builds a run.
void hold_run(Holder& h, std::uint64_t bytes, std::uint64_t work = 0) {
    h.hold({bytes, bytes, work});
}

}  // namespace

TEST_CASE("what is held stays in the pool of the query until it is gone") {
    Query query(1024 * MIB);
    {
        Holder h("op", 1024 * MIB, on_disk);
        h.hold({10 * MIB, 0, 0});
        CHECK(query.pool->reserved() == 10 * MIB);
        CHECK(memory::detail::admitted_reservations() == 0);
        const Reply yes = h.ask(MIB, 8 * MIB);
        CHECK(yes.answer == Answer::Yes);
        CHECK(yes.bytes == 8 * MIB);
        CHECK(h.promise().bytes() >= 8 * MIB);
        // The promise turns into the data that it was for.
        const std::uint64_t before = query.pool->reserved();
        hold_run(h, 18 * MIB);
        CHECK(query.pool->reserved() <= before);
        CHECK(h.bytes() - h.promise().bytes() == 18 * MIB);
        h.settle();
        hold_run(h, 0);
        CHECK(h.bytes() == 0);
        CHECK(query.pool->reserved() == 0);
        hold_run(h, 5 * MIB);
    }
    CHECK(query.pool->reserved() == 0);
}

TEST_CASE("small steps are covered by the credit of an earlier one") {
    Query query(1024 * MIB);
    Holder h("op", 1024 * MIB, on_disk);
    CHECK(h.ask(KIB, KIB).answer == Answer::Yes);
    const std::uint64_t promised = h.promise().bytes();
    CHECK(promised == MIB + KIB);
    for (int i = 0; i < 100; ++i) CHECK(h.ask(KIB, KIB).answer == Answer::Yes);
    CHECK(h.promise().bytes() == promised);
    // Each grant counts as work, so the credit ends.
    CHECK(h.ask(MIB, MIB).bytes == MIB);
    CHECK(h.promise().bytes() > promised);
}

TEST_CASE("a promise falls to the work and one step") {
    Query query(1024 * MIB);
    Holder h("op", 1024 * MIB, on_disk);
    REQUIRE(h.ask(64 * MIB, 64 * MIB).answer == Answer::Yes);
    hold_run(h, 40 * MIB, 8 * MIB);
    CHECK(h.promise().bytes() == 12 * MIB);
    h.settle();
    hold_run(h, 40 * MIB, 8 * MIB);
    CHECK(h.promise().bytes() == 8 * MIB);
}

TEST_CASE("a bound that has room for a part gives that part") {
    SUBCASE("the budget of the process") {
        Query query(16 * MIB);
        Holder h("op", 1024 * MIB, on_disk);
        hold_run(h, 12 * MIB);
        const Reply part = h.ask(64 * KIB, 16 * MIB);
        CHECK(part.answer == Answer::Yes);
        CHECK(part.bytes >= 2 * MIB);
        CHECK(part.bytes <= 4 * MIB);
        CHECK(query.pool->reserved() <= 16 * MIB);
    }
    SUBCASE("the limit of the query") {
        Query query(1024 * MIB, 16 * MIB);
        Holder h("op", 1024 * MIB, on_disk);
        hold_run(h, 12 * MIB);
        const Reply part = h.ask(64 * KIB, 16 * MIB);
        CHECK(part.answer == Answer::Yes);
        CHECK(part.bytes <= 4 * MIB);
    }
    SUBCASE("the budget of the operation") {
        Query query(1024 * MIB);
        Holder h("op", 16 * MIB, on_disk);
        hold_run(h, 12 * MIB);
        const Reply part = h.ask(64 * KIB, 16 * MIB);
        CHECK(part.answer == Answer::Yes);
        CHECK(part.bytes <= 4 * MIB);
    }
    SUBCASE("the hard limit") {
        Query query(1024 * MIB, 0, 64 * MIB);
        Holder h("op", memory::NO_SPILL_BUDGET, on_disk);
        const std::uint64_t room = Query::hard_left();
        REQUIRE(room > 8 * MIB);
        const Reply part = h.ask(64 * KIB, room + MIB);
        CHECK(part.answer == Answer::Yes);
        CHECK(part.bytes <= room);
        CHECK(part.bytes >= room / 4);
    }
}

TEST_CASE("a full bound asks for a spill") {
    const auto check_spills = [](Holder& h) {
        const Reply full = h.ask(4 * MIB, 8 * MIB);
        CHECK(full.answer == Answer::Spill);
        CHECK(full.bytes == 15 * MIB);
        hold_run(h, 0);
        CHECK(h.ask(4 * MIB, 8 * MIB).answer == Answer::Yes);
    };
    SUBCASE("the budget of the process") {
        Query query(16 * MIB);
        Holder h("op", 1024 * MIB, on_disk);
        hold_run(h, 15 * MIB);
        check_spills(h);
    }
    SUBCASE("the limit of the query") {
        Query query(1024 * MIB, 16 * MIB);
        Holder h("op", 1024 * MIB, on_disk);
        hold_run(h, 15 * MIB);
        check_spills(h);
    }
    SUBCASE("the budget of the operation") {
        Query query(1024 * MIB);
        Holder h("op", 16 * MIB, on_disk);
        hold_run(h, 15 * MIB);
        check_spills(h);
    }
}

TEST_CASE("a raised budget stays below the limits of others") {
    const auto left = [](Holder& h) {
        h.raise_budget(16 * MIB);
        // A smaller one changes nothing.
        h.raise_budget(MIB);
        hold_run(h, 12 * MIB);
        return h.ask(64 * KIB, 1024 * MIB);
    };
    SUBCASE("alone") {
        Query query(1024 * MIB);
        Holder h("op", KIB, on_disk);
        const Reply part = left(h);
        CHECK(part.answer == Answer::Yes);
        CHECK(part.bytes >= 2 * MIB);
        CHECK(part.bytes <= 4 * MIB);
    }
    SUBCASE("a larger budget") {
        Query query(1024 * MIB);
        Holder h("op", 64 * MIB, on_disk);
        CHECK(left(h).bytes > 16 * MIB);
    }
    SUBCASE("the budget of the process") {
        Query query(8 * MIB);
        Holder h("op", KIB, on_disk);
        CHECK(left(h).answer == Answer::Spill);
    }
    SUBCASE("the limit of the query") {
        Query query(1024 * MIB, 8 * MIB);
        Holder h("op", KIB, on_disk);
        CHECK(left(h).answer == Answer::Spill);
    }
    SUBCASE("the hard limit") {
        Query query(1024 * MIB, 0, 8 * MIB);
        Holder h("op", KIB, on_disk);
        const std::uint64_t room = Query::hard_left();
        h.raise_budget(64 * MIB);
        CHECK(h.ask(room + MIB, room + MIB).answer != Answer::Yes);
    }
}

TEST_CASE("without a budget only the hard limit counts") {
    for (const std::uint64_t budget :
         {memory::NO_SPILL_BUDGET, std::uint64_t{0}}) {
        Query query(4 * MIB, 4 * MIB);
        Holder h("op", budget, on_disk);
        hold_run(h, 64 * MIB);
        CHECK(h.ask(64 * MIB, 64 * MIB).answer == Answer::Yes);
    }
}

TEST_CASE("without a budget only the hard limit that the user set counts") {
    for (const std::uint64_t budget :
         {memory::NO_SPILL_BUDGET, std::uint64_t{0}}) {
        Query query(4 * MIB, 4 * MIB, 256 * MIB);
        Holder h("op", budget, on_disk);
        hold_run(h, 8 * MIB);
        const Reply yes = h.ask(MIB, MIB);
        CHECK(yes.answer == Answer::Yes);
        CHECK(yes.bytes == MIB);
        // The rest of the hard limit is for the other steps.
        std::uint64_t held = 8 * MIB;
        while (h.ask(MIB, MIB).answer == Answer::Yes) {
            held += MIB;
            REQUIRE(held < 256 * MIB);
            hold_run(h, held);
        }
        CHECK(held > 64 * MIB);
    }
}

TEST_CASE("files in RAM take the room of a holder with a budget") {
    Query query(64 * MIB, 0, 1024 * MIB);
    memory::detail::ExternalSlot files =
        memory::detail::attach_external("files");
    files.set(56 * MIB);
    Holder h("op", 1024 * MIB, on_disk);
    hold_run(h, 2 * MIB);
    // It leaves half of the 6 MiB that the files and its data leave.
    const Reply part = h.ask(64 * KIB, 16 * MIB);
    CHECK(part.answer == Answer::Yes);
    CHECK(part.bytes <= 3 * MIB);
}

TEST_CASE("one ask asks the other holders once for its shortfall") {
    Query query(16 * MIB);
    Holder neighbour("other", 16 * MIB, on_disk);
    memory::detail::ReclaimSlot slot =
        PoolAccess::attach(*query.pool, neighbour);
    slot.set_reclaimable(1024 * MIB);
    Holder h("op", 16 * MIB, on_disk);
    // With no hard limit of the user yet, the holder leaves no share of it to
    // others, so both of its tries come to the budget.
    memory::Config c = memory::config();
    c.hard_cap = cap_for(memory::detail::backed_total() + 64 * MIB);
    memory::configure(c);
    memory::Reservation full = PoolAccess::reserve(*query.pool, 0);
    REQUIRE(PoolAccess::try_once(
                full, static_cast<std::size_t>(Query::hard_left() - 256 * KIB),
                memory::detail::AdmitMode::PastBudget)
                .status == memory::Status::Ok);
    const std::uint64_t over =
        PoolAccess::try_once(full, 4 * MIB, memory::detail::AdmitMode::Budget)
            .shortfall;
    REQUIRE(over > 32 * MIB);
    CHECK(h.ask(4 * MIB, 4 * MIB).answer == Answer::Refused);
    // The shortfall of the budget once, and the one of the hard limit.
    const std::uint64_t asked = slot.take_request();
    CHECK(asked >= over);
    CHECK(asked <= over + 4 * MIB);
    CHECK(dstd::StringView(h.refused("read").c_str()) ==
          "op: no memory for 4194304 bytes to read");
}

TEST_CASE("a holder with no budget does not spill for that of others") {
    Query query(64 * MIB);
    Holder free("free", memory::NO_SPILL_BUDGET, on_disk);
    hold_run(free, 48 * MIB);
    Holder h("op", 64 * MIB, on_disk);
    hold_run(h, 12 * MIB);
    CHECK(h.ask(8 * MIB, 8 * MIB).answer == Answer::Spill);
    CHECK(free.ask(KIB, KIB).answer == Answer::Yes);
}

TEST_CASE("a small state goes past the budget up to the floor") {
    Query query(16 * MIB);
    memory::PoolHandle other = memory::root_pool().child("other");
    const memory::Reservation full = other->try_reserve(16 * MIB);
    REQUIRE(full);
    Holder h("op", 16 * MIB, on_disk);
    // The waiting data that no spill frees is not a part of the state.
    h.hold({8 * MIB, 0, 0});
    const Reply yes = h.ask(KIB, 100 * MIB);
    CHECK(yes.answer == Answer::Yes);
    CHECK(yes.bytes == MIB);
    h.hold({8 * MIB + MIB / 2, MIB / 2, MIB / 2});
    CHECK(h.ask(KIB, KIB).answer == Answer::Spill);
}

TEST_CASE("one step too large for the budget passes it when nothing is left") {
    Query query(1);
    Holder h("op", 1, on_disk);
    h.hold({8 * MIB, 0, 0});
    const Reply yes = h.ask(16 * MIB, 32 * MIB);
    CHECK(yes.answer == Answer::Yes);
    CHECK(yes.bytes == 16 * MIB);
}

TEST_CASE("a state that no disk can take grows past the budget") {
    Query query(16 * MIB);
    Holder h("op", 16 * MIB, in_ram);
    hold_run(h, 16 * MIB);
    const Reply yes = h.ask(KIB, 8 * MIB);
    CHECK(yes.answer == Answer::Yes);
    CHECK(yes.bytes == 8 * MIB);
}

TEST_CASE("the hard limit is never passed") {
    Query query(1024 * MIB, 0, 64 * MIB);
    memory::PoolHandle other = memory::root_pool().child("other");
    memory::Reservation full =
        other->try_reserve(Query::hard_left() - 256 * KIB);
    REQUIRE(full);
    SUBCASE("a spill comes first") {
        Holder h("op", 1024 * MIB, on_disk);
        hold_run(h, 4 * MIB);
        CHECK(h.ask(MIB, 2 * MIB).answer == Answer::Spill);
    }
    SUBCASE("with nothing to spill it is refused") {
        Holder h("op", 1024 * MIB, on_disk);
        CHECK(h.ask(MIB, 2 * MIB).answer == Answer::Refused);
        const dstd::Error error = h.refused("sort a run");
        CHECK(error.is(dstd::Condition::OutOfMemory));
        CHECK(dstd::StringView(error.c_str()) ==
              "op: no memory for 1048576 bytes to sort a run");
        full.release();
        CHECK(h.ask(MIB, 2 * MIB).answer == Answer::Yes);
    }
    SUBCASE("with no disk it is refused") {
        Holder h("op", 1024 * MIB, in_ram);
        hold_run(h, 4 * MIB);
        CHECK(h.ask(MIB, 2 * MIB).answer == Answer::Refused);
    }
    SUBCASE("also by a step past the budget") {
        memory::Config c = memory::config();
        c.budget = 1;
        memory::configure(c);
        Holder h("op", 1, on_disk);
        h.hold({4 * MIB, 0, 0});
        CHECK(h.ask(MIB, 2 * MIB).answer == Answer::Refused);
    }
    CHECK(memory::detail::admitted_reservations() +
              memory::detail::backed_total() <=
          memory::detail::reservation_cap());
}

TEST_CASE("data that needs little work leaves the other steps their room") {
    const auto check_leaves_room = [](std::uint64_t budget) {
        Holder h("op", budget, on_disk);
        // The hard limit counts what is there and not what is said to be.
        dstd::Vector<dstd::Vector<char>> data;
        std::uint64_t held = 0;
        while (h.ask(1, 1).answer == Answer::Yes) {
            data.emplace_back(MIB, 'x');
            held += MIB;
            REQUIRE(held < 64 * MIB);
            hold_run(h, held);
        }
        CHECK(held <= 33 * MIB);
    };
    SUBCASE("of the budget of the process") {
        Query query(64 * MIB, 0, 1024 * MIB);
        check_leaves_room(1024 * MIB);
    }
    SUBCASE("of the hard limit") {
        Query query(16 * MIB, 0, 64 * MIB);
        check_leaves_room(0);
    }
}

TEST_CASE("data that no spill frees is not in the share that is taken") {
    Query query(0, 0, 64 * MIB);
    Holder h("op", 0, on_disk);
    h.hold({16 * MIB, 0, 0});
    // Half of what is free.
    const std::uint64_t free = Query::hard_left();
    const Reply got = h.ask(KIB, free);
    CHECK(got.answer == Answer::Yes);
    CHECK(got.bytes > free * 3 / 8);
    CHECK(got.bytes <= free / 2);
}

TEST_CASE("a try that is refused gives back the freed pages of the heap") {
    Query query(1024 * MIB, 0, 128 * MIB);
    Holder h("op", 1024 * MIB, on_disk);
    {
        dstd::Vector<char> freed(96 * MIB, 'x');
        CHECK(freed.back() == 'x');
    }
    CHECK(h.ask(80 * MIB, 80 * MIB).answer == Answer::Yes);
}

TEST_CASE("a cache gives its room before a holder spills or is refused") {
    dstd::Vector<dstd::Vector<char>> blocks;
    for (int i = 0; i < 48; ++i) blocks.emplace_back(2 * MIB, 'x');
    const memory::detail::CacheSlot slot = memory::detail::attach_cache(
        [](void* context, std::size_t want) noexcept {
            auto& kept =
                *static_cast<dstd::Vector<dstd::Vector<char>>*>(context);
            std::size_t given = 0;
            for (; given < want && !kept.empty(); given += 2 * MIB)
                kept.pop_back();
            return given;
        },
        &blocks);
    REQUIRE(slot);
    Query query(1024 * MIB, 0, 32 * MIB);
    Holder h("op", 1024 * MIB, on_disk);
    SUBCASE("with no state") {
        CHECK(h.ask(40 * MIB, 40 * MIB).answer == Answer::Yes);
        CHECK(blocks.size() < 48);
        CHECK(blocks.size() >= 10);
    }
    SUBCASE("when it wants more than the hard limit") {
        const Reply yes = h.ask(40 * MIB, 1024 * MIB);
        CHECK(yes.answer == Answer::Yes);
        CHECK(yes.bytes >= 40 * MIB);
        CHECK(blocks.size() < 48);
    }
    SUBCASE("when the limit has room for the step and no share beside it") {
        h.hold({8 * MIB, 0, 0});
        const Reply yes = h.ask(80 * MIB, 80 * MIB);
        CHECK(yes.answer == Answer::Yes);
        CHECK(yes.bytes == 80 * MIB);
    }
    SUBCASE("with a state that it could spill") {
        hold_run(h, 16 * MIB);
        const Reply yes = h.ask(12 * MIB, 12 * MIB);
        CHECK(yes.answer == Answer::Yes);
        CHECK(yes.bytes == 12 * MIB);
        CHECK(blocks.size() < 48);
        CHECK(blocks.size() >= 10);
    }
}

TEST_CASE("spills that free nothing end in a refusal") {
    Query query(16 * MIB);
    Holder h("op", 16 * MIB, on_disk);
    hold_run(h, 15 * MIB);
    for (int i = 0; i < 3; ++i)
        CHECK(h.ask(4 * MIB, 4 * MIB).answer == Answer::Spill);
    SUBCASE("until one frees something") {
        h.hold({15 * MIB, 14 * MIB, 0});
        CHECK(h.ask(4 * MIB, 4 * MIB).answer == Answer::Spill);
        CHECK(h.ask(4 * MIB, 4 * MIB).answer == Answer::Spill);
    }
    SUBCASE("at the fourth") {
        CHECK(h.ask(4 * MIB, 4 * MIB).answer == Answer::Refused);
    }
}

TEST_CASE("two holders share the budget of one query") {
    Query query(64 * MIB, 64 * MIB);
    Holder a("a", 64 * MIB, on_disk);
    Holder b("b", 64 * MIB, on_disk);
    hold_run(a, 48 * MIB);
    hold_run(b, 8 * MIB);
    // It passes the budget by what it asked of the larger one.
    const Reply yes = b.ask(4 * MIB, 8 * MIB);
    CHECK(yes.answer == Answer::Yes);
    hold_run(b, 8 * MIB + yes.bytes);
    // The larger one spills for it at its next step.
    const Reply order = a.ask(KIB, KIB);
    CHECK(order.answer == Answer::Spill);
    CHECK(order.bytes > 0);
    hold_run(a, 0);
    CHECK(a.ask(MIB, MIB).answer == Answer::Yes);
    CHECK(b.ask(4 * MIB, 8 * MIB).answer == Answer::Yes);
}

TEST_CASE("spare room is within each budget and asks no other holder") {
    std::uint64_t budget = 1024 * MIB, own = 1024 * MIB, limit = 0;
    SUBCASE("of the operation") { own = 16 * MIB; }
    SUBCASE("of the query") { limit = 16 * MIB; }
    SUBCASE("of the process") { budget = 16 * MIB; }
    Query query(budget, limit);
    Holder neighbour("other", 1024 * MIB, on_disk);
    memory::detail::ReclaimSlot slot =
        PoolAccess::attach(*query.pool, neighbour);
    slot.set_reclaimable(1024 * MIB);
    Holder h("op", own, on_disk);
    h.settle();
    h.hold({10 * MIB, 0, 0});
    CHECK(h.add_spare(2 * MIB));
    CHECK(h.bytes() == 12 * MIB);
    CHECK_FALSE(h.add_spare(6 * MIB));
    // The process keeps as much free as it gives.
    if (budget == 16 * MIB) CHECK_FALSE(h.add_spare(3 * MIB));
    CHECK(h.bytes() == 12 * MIB);
    CHECK(slot.take_request() == 0);
}

TEST_CASE("spare room goes back before the step ends") {
    Query query(1024 * MIB, 0);
    Holder h("op", 16 * MIB, on_disk);
    h.settle();
    h.hold({10 * MIB, 0, 0});
    REQUIRE(h.ask(MIB, MIB).answer == Answer::Yes);
    for (int i = 0; i < 4; ++i) {
        REQUIRE(h.add_spare(4 * MIB));
        CHECK(h.bytes() == 15 * MIB);
        h.drop_spare(4 * MIB);
        CHECK(h.bytes() == 11 * MIB);
    }
    // The work of the step stays promised.
    CHECK(h.ask(4 * MIB, 4 * MIB).answer == Answer::Yes);
    CHECK(h.bytes() == 15 * MIB);
}

TEST_CASE("a neighbour that never answers does not let a holder grow on") {
    Query query(64 * MIB, 64 * MIB);
    Holder asleep("asleep", 64 * MIB, on_disk);
    Holder h("op", 64 * MIB, on_disk);
    hold_run(asleep, 48 * MIB);
    std::uint64_t held = 8 * MIB;
    hold_run(h, held);
    int steps = 0;
    while (steps < 100) {
        const Reply r = h.ask(MIB, 2 * MIB);
        if (r.answer != Answer::Yes) {
            CHECK(r.answer == Answer::Spill);
            break;
        }
        held += r.bytes;
        hold_run(h, held);
        ++steps;
    }
    CHECK(steps < 20);
    // An eighth of the budget past it, and the rounding of the pools.
    CHECK(query.pool->reserved() <= 64 * MIB + 8 * MIB + 8 * MIB);
}

TEST_CASE("a request that has room meanwhile does not spill") {
    Query query(64 * MIB, 64 * MIB);
    Holder a("a", 64 * MIB, on_disk);
    hold_run(a, 40 * MIB);
    {
        Holder b("b", 64 * MIB, on_disk);
        hold_run(b, 20 * MIB);
        static_cast<void>(b.ask(8 * MIB, 8 * MIB));
    }
    CHECK(a.ask(KIB, KIB).answer == Answer::Yes);
}

TEST_CASE("a request that no spill follows is dropped") {
    Query query(64 * MIB, 64 * MIB);
    Holder a("a", 64 * MIB, on_disk);
    Holder b("b", 64 * MIB, on_disk);
    hold_run(a, 40 * MIB);
    REQUIRE(a.ask(MIB, MIB).answer == Answer::Yes);
    hold_run(a, 40 * MIB);
    hold_run(b, 20 * MIB);
    static_cast<void>(b.ask(8 * MIB, 8 * MIB));
    CHECK(a.ask(KIB, KIB).answer == Answer::Spill);
    CHECK(a.ask(KIB, KIB).answer == Answer::Yes);
}

TEST_CASE("a request leaves the floor") {
    Query query(64 * MIB, 64 * MIB);
    Holder a("a", 64 * MIB, on_disk);
    hold_run(a, MIB);
    Governor g("g");
    // The holder offers nothing, so nobody is asked.
    const std::uint64_t refused = g.check(80 * MIB);
    CHECK(refused == 80 * MIB);
    CHECK(a.ask(KIB, KIB).answer == Answer::Yes);
}

TEST_CASE("a holder and a governor ask each other") {
    Query query(64 * MIB, 64 * MIB);
    SUBCASE("the governor asks") {
        Holder h("op", 64 * MIB, on_disk);
        Governor g("g");
        hold_run(h, 48 * MIB);
        // It holds nothing yet that would count before the others are asked.
        CHECK(g.check(24 * MIB) == 24 * MIB);
        CHECK(h.ask(KIB, KIB).answer == Answer::Spill);
        hold_run(h, 0);
        g.spilled(0);
        CHECK(g.check(24 * MIB) == 0);
    }
    SUBCASE("the holder asks") {
        Governor g("g");
        Holder h("op", 64 * MIB, on_disk);
        CHECK(g.check(40 * MIB) == 0);
        hold_run(h, 8 * MIB);
        const Reply yes = h.ask(MIB, 16 * MIB);
        CHECK(yes.answer == Answer::Yes);
        // The full size fits no more, so the governor is asked for the rest.
        static_cast<void>(h.ask(8 * MIB, 16 * MIB));
        CHECK(g.check(40 * MIB) > 0);
    }
}

TEST_CASE("a fork leaves an open holder usable in both processes") {
    Query query(64 * MIB, 64 * MIB);
    static dstd::UniquePtr<Holder> h;
    h = dstd::make_unique<Holder>("op", 64 * MIB, on_disk);
    hold_run(*h, 8 * MIB);
    REQUIRE(h->ask(4 * MIB, 4 * MIB).answer == Answer::Yes);
    static memory::Pool* pool;
    pool = query.pool.get();
    int status = memory_test::run_in_child(
        [] {
            hold_run(*h, 12 * MIB);
            if (h->ask(MIB, MIB).answer != Answer::Yes) ::_exit(1);
            hold_run(*h, 0);
            h.reset();
            if (pool->reserved() != 0) ::_exit(2);
            ::_exit(0);
        },
        20);
    CHECK(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    hold_run(*h, 12 * MIB);
    CHECK(h->ask(MIB, MIB).answer == Answer::Yes);
    h.reset();
    CHECK(query.pool->reserved() == 0);
}

namespace {

struct Text {
    explicit Text(std::size_t bytes) {
        dstd::Vector<dstd::String> value(1, dstd::String(bytes, 'v'));
        columns.push_back(Series::strings(value));
    }
    dstd::Vector<Series> columns;
};

}  // namespace

TEST_CASE("a spill write counts its copies against the promise") {
    const Text row(4 * MIB);
    auto writer = spill::Writer::create();
    REQUIRE(writer);
    // Room for the copies once, so the promise and a second ask do not fit.
    Query query(0, 0, 16 * MIB);
    Holder h("op", 0, on_disk);
    REQUIRE(h.ask(14 * MIB, 14 * MIB).answer == Answer::Yes);
    h.settle();
    h.hold({0, 0, 14 * MIB});
    auto alone = writer->write(row.columns, 1);
    REQUIRE_FALSE(alone);
    CHECK(alone.error().condition() == dstd::Condition::OutOfMemory);
    writer->set_promise(&h.promise());
    CHECK(writer->write(row.columns, 1));
    // The holder keeps it for the next write.
    CHECK(h.promise().bytes() == 14 * MIB);

    auto reader = spill::Reader::open(writer->file());
    REQUIRE(reader);
    const memory::Reservation other = PoolAccess::reserve(
        memory::detail::current_pool(),
        static_cast<std::size_t>(Query::hard_left() - 2 * MIB));
    CHECK_FALSE(dftu_utils_test::run_here((*reader)->next(0)));
    (*reader)->set_promise(&h.promise());
    auto read = dftu_utils_test::run_here((*reader)->next(0));
    REQUIRE(read);
    REQUIRE(*read);
    CHECK((**read).rows == 1);
}

TEST_CASE("a spill write asks for what its promise lacks past the budget") {
    // A spill on a network disk is compressed.
    const dftu_utils_test::ScopedEnv raw(common::constants::SPILL_COMPRESS_ENV,
                                         "off");
    const Text row(4 * MIB);
    auto writer = spill::Writer::create();
    REQUIRE(writer);
    Query query(8 * MIB, 0, 32 * MIB);
    Holder h("op", 8 * MIB, on_disk);
    writer->set_promise(&h.promise());
    CHECK(writer->write(row.columns, 1));
    // The hard limit still refuses it.
    memory::Reservation other =
        PoolAccess::reserve(memory::detail::current_pool(), 0);
    REQUIRE(PoolAccess::try_once(
                other, static_cast<std::size_t>(Query::hard_left() - MIB),
                memory::detail::AdmitMode::PastBudget)
                .status == memory::Status::Ok);
    auto refused = writer->write(row.columns, 1);
    REQUIRE_FALSE(refused);
    CHECK(refused.error().condition() == dstd::Condition::OutOfMemory);
}

TEST_CASE("a spool writes and reads beside its promise") {
    const Text row(4 * MIB);
    const auto files_of = [] {
        return dstd::make_shared<spill::RunFiles>(1, 0);
    };
    for (const bool shares_a_file : {false, true}) {
        CAPTURE(shares_a_file);
        // Room for the copies once, so the promise and a second ask do not fit.
        Query query(0, 0, 16 * MIB);
        Holder h("op", 0, on_disk);
        REQUIRE(h.ask(14 * MIB, 14 * MIB).answer == Answer::Yes);
        h.settle();
        h.hold({0, 0, 14 * MIB});
        // A spool of its own keeps the first morsel in memory.
        const auto add = [&](spill::Spool& spool) {
            dstd::Result<void> added;
            for (int i = 0; added && i < 2; ++i) {
                dstd::Vector<Series> columns;
                columns.push_back(row.columns[0].share());
                added = spool.add(std::move(columns), 1);
            }
            return added;
        };
        const auto read_all = [](spill::Spool& spool) -> dstd::Result<int> {
            DFTRACER_UTILS_TRY(const auto reader, spool.reader());
            for (int rows = 0;; ++rows) {
                DFTRACER_UTILS_TRY(const auto read,
                                   dftu_utils_test::run_here(reader->next(1)));
                if (!read) return rows;
            }
        };
        const auto files = files_of();
        spill::Spool alone(0);
        spill::Spool alone_in_file(0, files_of());
        const auto refused = add(shares_a_file ? alone_in_file : alone);
        REQUIRE_FALSE(refused);
        CHECK(refused.error().condition() == dstd::Condition::OutOfMemory);

        spill::Spool own(0);
        own.set_promise(&h.promise());
        files->set_promise(&h.promise());
        spill::Spool in_file(0, files);
        spill::Spool& spool = shares_a_file ? in_file : own;
        REQUIRE(add(spool));
        CHECK(h.promise().bytes() == 14 * MIB);
        const memory::Reservation other = PoolAccess::reserve(
            memory::detail::current_pool(),
            static_cast<std::size_t>(Query::hard_left() - 2 * MIB));
        const auto read = read_all(spool);
        REQUIRE(read);
        CHECK(*read == 2);
        own.set_promise(nullptr);
        files->set_promise(nullptr);
        CHECK_FALSE(read_all(spool));
    }
}

TEST_CASE("a spool counts what it keeps for each small write") {
    constexpr std::int64_t WRITES = 4096;
    spill::Spool spool(0);
    for (std::int64_t i = 0; i < WRITES; ++i) {
        dstd::Vector<Series> columns;
        columns.push_back(Series::flat_i64(&i, 1));
        REQUIRE(spool.add(std::move(columns), 1));
    }
    // It keeps the first one.
    CHECK(spool.memory_bytes() == sizeof(std::int64_t));
    CHECK(spool.spillable_bytes() == sizeof(std::int64_t));
    // The place of each write in the file.
    CHECK(spool.resident_bytes() >= WRITES * sizeof(std::uint64_t));
}

TEST_CASE("a run with a promise is cut where its rows find no room") {
    constexpr std::int64_t ROWS = 64;
    const dstd::Vector<dstd::String> values(ROWS, dstd::String(128 * KIB, 'v'));
    dstd::Vector<Series> columns;
    columns.push_back(Series::strings(values));
    auto writer = spill::Writer::create();
    REQUIRE(writer);
    Query query(0, 0, 32 * MIB);
    Holder h("op", 0, on_disk);
    memory::Reservation other = PoolAccess::reserve(
        memory::detail::current_pool(),
        static_cast<std::size_t>(Query::hard_left() - 6 * MIB));
    // The rows take 8 MiB, and a write of them three copies.
    CHECK_FALSE(spill::write_run(*writer, columns, ROWS, ROWS));
    writer->set_promise(&h.promise());
    const std::uint64_t from = writer->bytes();
    REQUIRE(spill::write_run(*writer, columns, ROWS, ROWS));
    other.release();
    auto reader = spill::Reader::open(writer->file());
    REQUIRE(reader);
    REQUIRE((*reader)->seek(from));
    (*reader)->set_promise(&h.promise());
    std::int64_t rows = 0;
    int morsels = 0;
    while (true) {
        auto read = dftu_utils_test::run_here((*reader)->next(0));
        REQUIRE(read);
        if (!*read) break;
        rows += (**read).rows;
        ++morsels;
    }
    CHECK(rows == ROWS);
    CHECK(morsels > 1);
}

namespace {

// Data that one spill frees.
struct Kept final : Offer {
    Holder::Room held() const noexcept override { return {data, data, 0}; }
    bool is_settled() const noexcept override { return false; }
    std::uint64_t next_spill() const noexcept override { return data; }
    dstd::Result<void> spill() override {
        ++spills;
        if (is_broken)
            return common::make_error(common::ErrorCode::InvalidArgument,
                                      "broken");
        if (!is_stuck) data = 0;
        return {};
    }

    std::uint64_t data = 0;
    int spills = 0;
    bool is_broken = false;
    // A spill frees nothing.
    bool is_stuck = false;
};

using Price = dstd::Result<dstd::Optional<StepLoop::Ask>>;

}  // namespace

TEST_CASE("a step that spills asks for its new price") {
    Query query(16 * MIB);
    Kept kept;
    StepLoop loop("op", 16 * MIB, kept, false, on_disk);
    kept.data = 15 * MIB;
    loop.hold();
    int asks = 0;
    const auto price = [&]() -> Price {
        ++asks;
        const std::uint64_t bytes = kept.data != 0 ? 4 * MIB : MIB;
        return dstd::Optional<StepLoop::Ask>({bytes, bytes, "work"});
    };
    SUBCASE("with what the spill left") {
        const auto got = loop.step(price, false);
        REQUIRE(got);
        REQUIRE(*got);
        CHECK(**got == MIB);
        CHECK(asks == 2);
        CHECK(kept.spills == 1);
    }
    SUBCASE("and ends with the error of the spill") {
        kept.is_broken = true;
        const auto got = loop.step(price, false);
        REQUIRE_FALSE(got);
        CHECK(got.error().is(dstd::Condition::InvalidArgument));
        CHECK(asks == 1);
    }
    SUBCASE("and ends when no step is left") {
        const auto got = loop.step(
            [&]() -> Price {
                return kept.data == 0 ? Price(dstd::nullopt) : price();
            },
            false);
        REQUIRE(got);
        CHECK_FALSE(*got);
        CHECK(asks == 1);
        CHECK(kept.spills == 1);
    }
}

TEST_CASE("room that a loop gave is counted until its rows are held") {
    Query query(64 * MIB);
    Kept kept;
    StepLoop loop("op", 64 * MIB, kept, false, on_disk);
    const auto got = loop.room(MIB, 8 * MIB, "rows", false);
    REQUIRE(got);
    REQUIRE(*got);
    CHECK(**got == 8 * MIB);
    CHECK(loop.given() == 8 * MIB);
    kept.data = 8 * MIB;
    loop.hold();
    CHECK(loop.given() == 0);
    CHECK(loop.bytes() >= 8 * MIB);
    CHECK(kept.spills == 0);
}

TEST_CASE("a loop answers the request of another holder one time") {
    Query query(64 * MIB, 64 * MIB);
    Kept kept;
    StepLoop loop("op", 64 * MIB, kept, false, on_disk);
    kept.data = 48 * MIB;
    loop.hold();
    REQUIRE(loop.answer_request());
    CHECK(kept.spills == 0);
    Holder other("other", 64 * MIB, on_disk);
    static_cast<void>(other.ask(56 * MIB, 56 * MIB));
    CHECK(loop.has_request());
    REQUIRE(loop.answer_request());
    CHECK(kept.spills == 1);
    CHECK_FALSE(loop.has_request());
    REQUIRE(loop.answer_request());
    CHECK(kept.spills == 1);
}

TEST_CASE("a request that no spill can answer ends in an error with a name") {
    Query query(64 * MIB, 0, 64 * MIB);
    Kept kept;
    kept.is_stuck = true;
    StepLoop loop("op", 64 * MIB, kept, false, on_disk);
    kept.data = 40 * MIB;
    loop.hold();
    dstd::Optional<dstd::Error> error;
    for (int i = 0; i < 10 && !error; ++i) {
        Holder other("other", 64 * MIB, on_disk);
        static_cast<void>(other.ask(32 * MIB, 32 * MIB));
        const auto got = loop.answer_request();
        if (!got) error = got.error();
    }
    REQUIRE(error);
    CHECK(dstd::StringView(error->c_str()) ==
          "op: no memory for 0 bytes to answer another query");
}
