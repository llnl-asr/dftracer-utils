// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <comm/mpi/mpi_support.h>
#include <comm/support.h>
#include <dftracer/utils/comm/backend/messaging.h>
#include <dftracer/utils/comm/channel.h>
#include <dftracer/utils/comm/group.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>

// Runs as one process of an mpirun job, so each test case has one rank here
// and the other ranks in the other processes. The backend library is loaded at
// run time, as a tool loads it.

using namespace dftracer::utils;

namespace {

using dftu_comm_test::run_here;
using dftu_comm_test::run_in_world;
using dftu_comm_test::start_mpi;

constexpr auto HANG_LIMIT = std::chrono::seconds(60);

/// Returns once every rank of @p communicator called it.
void meet(comm::Communicator& communicator) {
    run_in_world(communicator, [](comm::Group group) {
        return dftu_comm_test::barrier_once(group, group.rank());
    });
}

/// Rank 0 sends @p bytes bytes, byte `at` holding at * factor + offset, over
/// the channel @p name, and rank 1 receives them into its own buffer.
coro::CoroTask<dstd::Result<void>> carry_payload(comm::Group group,
                                                 dstd::StringView name,
                                                 std::size_t bytes,
                                                 std::size_t factor,
                                                 std::size_t offset) {
    auto channel = group.channel<dstd::Vector<std::byte>>(name);
    if (group.rank() == 0) {
        dstd::Vector<std::byte> source(bytes);
        for (std::size_t at = 0; at < bytes; ++at)
            source[at] = static_cast<std::byte>(at * factor + offset);
        co_return co_await channel.send(
            1, dstd::Span<const std::byte>(source.data(), bytes));
    }
    if (group.rank() == 1) {
        dstd::Vector<std::byte> into(bytes);
        auto taken = co_await channel.recv_into(
            dstd::Span<std::byte>(into.data(), bytes));
        if (!taken) co_return std::move(taken).error();
        CHECK(*taken == bytes);
        bool same = true;
        for (std::size_t at = 0; at < bytes; ++at)
            same = same &&
                   into[at] == static_cast<std::byte>(at * factor + offset);
        CHECK(same);
    }
    co_return {};
}

}  // namespace

TEST_SUITE("CommMpiMessaging") {
    TEST_CASE("the communicator has one rank per process") {
        comm::Communicator communicator = start_mpi();
        const auto expected = common::Env::get<int>("DFTU_TEST_NP");
        if (expected.has_value())
            CHECK(communicator.size() == static_cast<std::uint32_t>(*expected));
        CHECK(communicator.rank() < communicator.size());
        comm::Group world = communicator.world(communicator.rank());
        CHECK(world.size() == communicator.size());
        CHECK(world.rank() == communicator.rank());
    }

    TEST_CASE("a channel carries a value around the ring") {
        comm::Communicator communicator = start_mpi();
        if (communicator.size() < 2) return;
        run_in_world(communicator, dftu_comm_test::pass_around_ring);
    }

    TEST_CASE("a payload of several megabytes arrives whole") {
        comm::Communicator communicator = start_mpi();
        if (communicator.size() < 2) return;
        run_in_world(communicator, [](comm::Group group) {
            return carry_payload(group, "big", std::size_t{6} << 20, 31, 7);
        });
    }

    TEST_CASE("a full stream refuses a send with the error of the receiver") {
        comm::Communicator communicator = start_mpi();
        if (communicator.size() < 2) return;
        run_in_world(
            communicator,
            [](comm::Group group) -> coro::CoroTask<dstd::Result<void>> {
                comm::ChannelOpts opts;
                opts.depth = 1;
                opts.overflow = comm::Overflow::Fail;
                auto channel = group.channel<std::uint32_t>("full", opts);
                if (group.rank() == 0) {
                    auto first = co_await channel.send(1, 1u);
                    CHECK(first.has_value());
                    auto second = co_await channel.send(1, 2u);
                    CHECK_FALSE(second.has_value());
                    if (!second)
                        CHECK(second.error().is_code(comm::ChannelError::Full));
                }
                auto joined = co_await group.barrier();
                if (!joined) co_return joined;
                if (group.rank() == 1) {
                    auto message = co_await channel.recv_from(0);
                    if (!message) co_return std::move(message).error();
                    CHECK(message->value() == 1u);
                }
                co_return {};
            });
    }

    TEST_CASE("collectives run over the messages") {
        comm::Communicator communicator = start_mpi();
        run_in_world(
            communicator,
            [](comm::Group group) -> coro::CoroTask<dstd::Result<void>> {
                auto joined = co_await group.barrier();
                if (!joined) co_return joined;
                const std::uint32_t mine = group.rank() * 3 + 1;
                auto all = co_await group.all_gather(
                    dstd::Span<const std::uint32_t>(&mine, 1));
                if (!all) co_return std::move(all).error();
                for (std::uint32_t at = 0; at < group.size(); ++at)
                    CHECK(all->as<std::uint32_t>(at)[0] == at * 3 + 1);
                co_return {};
            });
    }

    TEST_CASE("an abort of one rank fails the calls of every rank") {
        comm::Communicator communicator = start_mpi();
        if (communicator.size() < 2) return;
        run_in_world(
            communicator,
            [](comm::Group group) -> coro::CoroTask<dstd::Result<void>> {
                if (group.rank() == 0) {
                    group.abort(dstd::Error(dstd::Condition::Internal,
                                            "rank zero gave up"));
                    co_return {};
                }
                // A receive that waits for rank 0: unlike a native collective
                // it can end with the abort and leave nothing pending.
                auto channel = group.channel<std::uint64_t>("never sent");
                auto message = co_await channel.recv_from(0);
                CHECK_FALSE(message.has_value());
                if (!message) {
                    CHECK(dftu_comm_test::has_text(message.error(),
                                                   "aborted by rank 0"));
                    CHECK(dftu_comm_test::has_text(message.error(),
                                                   "rank zero gave up"));
                    CHECK(dftu_comm_test::count_text(message.error(),
                                                     "aborted by") == 1);
                }
                co_return {};
            });
    }

    TEST_CASE("a payload longer than one chunk arrives whole") {
        ::setenv("DFTRACER_UTILS_COMM_MPI_CHUNK_BYTES", "4096", 1);
        comm::Communicator communicator = start_mpi();
        ::unsetenv("DFTRACER_UTILS_COMM_MPI_CHUNK_BYTES");
        if (communicator.size() < 2) return;
        run_in_world(communicator, [](comm::Group group) {
            return carry_payload(group, "cut", 100 * 1024 + 17, 13, 5);
        });
    }

    TEST_CASE(
        "the last owner of a communicator may be a thread of the "
        "backend") {
        // An abort in flight while the communicator goes: the thread that
        // handles it may hold the last reference, and must not wait for or
        // join itself.
        for (int round = 0; round < 25; ++round) {
            comm::Communicator communicator = start_mpi();
            if (communicator.size() < 2) return;
            comm::Group group = communicator.world(communicator.rank());
            if (group.rank() == 0)
                group.abort(dstd::Error(dstd::Condition::Internal, "going"));
            // The group handle and the communicator go here, with the abort
            // possibly still on its way to the other ranks.
        }
        CHECK(true);
    }

    TEST_CASE("a remote cancel ends the send only when the receiver held it") {
        comm::Communicator communicator = start_mpi();
        if (communicator.size() != 2) return;
        auto messaging = comm::detail::Hooks::messaging(communicator);
        const std::uint32_t me = communicator.rank();
        comm::backend::StreamOpts one;
        one.depth = 1;
        one.overflow = comm::Overflow::Block;
        auto key = [](std::uint32_t source, std::uint64_t tag) {
            return comm::backend::MessageKey{900, source, 1 - source, tag};
        };
        auto bytes = [](std::byte value) {
            dstd::Vector<std::byte> out(8);
            for (auto& byte : out) byte = value;
            return comm::backend::Payload(std::move(out));
        };
        std::atomic<int> third{0};
        if (me == 0) {
            std::atomic<int> first{0};
            std::atomic<int> second{0};
            std::atomic<bool> second_failed{false};
            messaging->send(key(0, 1), bytes(std::byte{1}), one,
                            [&](const dstd::Error* why) {
                                first.store(why == nullptr ? 1 : 2);
                            });
            REQUIRE(
                dftu_comm_test::spin_until([&] { return first.load() != 0; }));
            CHECK(first.load() == 1);
            // The stream holds its one message, so the second parks at the
            // receiver, which still holds it when the cancel arrives.
            const auto parked = messaging->send(
                key(0, 1), bytes(std::byte{2}), one,
                [&](const dstd::Error* why) {
                    second_failed.store(
                        why != nullptr &&
                        dftu_comm_test::has_text(*why, "test cancel"));
                    second.store(1);
                });
            messaging->send(key(0, 1), bytes(std::byte{3}), one,
                            [&](const dstd::Error* why) {
                                third.store(why == nullptr ? 1 : 2);
                            });
            messaging->cancel(
                key(0, 1), parked,
                dstd::Error(dstd::Condition::Cancelled, "test cancel"));
            REQUIRE(
                dftu_comm_test::spin_until([&] { return second.load() != 0; }));
            CHECK(second_failed.load());
        }
        // Rank 1 does not take the first message until the cancel is over.
        std::atomic<int> got{0};
        meet(communicator);
        if (me == 1) {
            for (const std::byte wanted : {std::byte{1}, std::byte{3}}) {
                got.store(0);
                messaging->recv(key(0, 1),
                                [&, wanted](dstd::Span<const std::byte> taken,
                                            const dstd::Error* why) {
                                    CHECK(why == nullptr);
                                    CHECK(taken.size() == 8);
                                    CHECK(taken[0] == wanted);
                                    got.store(1);
                                });
                REQUIRE(dftu_comm_test::spin_until(
                    [&] { return got.load() != 0; }, HANG_LIMIT));
            }
        } else {
            REQUIRE(dftu_comm_test::spin_until(
                [&] { return third.load() != 0; }, HANG_LIMIT));
            CHECK(third.load() == 1);
        }
    }

    TEST_CASE("a cancel of one rank leaves the parked send of its peer") {
        comm::Communicator communicator = start_mpi();
        if (communicator.size() != 2) return;
        auto messaging = comm::detail::Hooks::messaging(communicator);
        const std::uint32_t me = communicator.rank();
        const comm::backend::MessageKey key{902, me, 1 - me, 3};
        comm::backend::StreamOpts one;
        one.depth = 1;
        one.overflow = comm::Overflow::Block;
        std::atomic<int> stored{0};
        std::atomic<int> parked{0};
        auto send = [&](std::atomic<int>& end) {
            return messaging->send(
                key, comm::backend::Payload(dstd::Vector<std::byte>(8)), one,
                [&end](const dstd::Error* why) {
                    end.store(why == nullptr ? 1 : 2);
                });
        };
        auto cancel_parked = [&](comm::backend::OpId id) {
            messaging->cancel(
                key, id, dstd::Error(dstd::Condition::Cancelled, "cancel"));
            REQUIRE(dftu_comm_test::spin_until(
                [&] { return parked.load() != 0; }, HANG_LIMIT));
            CHECK(parked.load() == 2);
        };
        send(stored);
        REQUIRE(dftu_comm_test::spin_until([&] { return stored.load() != 0; },
                                           HANG_LIMIT));
        const auto id = send(parked);
        meet(communicator);
        if (me == 1) cancel_parked(id);
        meet(communicator);
        if (me == 0) {
            CHECK(parked.load() == 0);
            cancel_parked(id);
        }
        meet(communicator);
    }

    TEST_CASE("a released group fails the receive it left waiting") {
        comm::Communicator communicator = start_mpi();
        auto messaging = comm::detail::Hooks::messaging(communicator);
        const std::uint32_t me = communicator.rank();
        std::atomic<bool> cancelled{false};
        messaging->recv(
            comm::backend::MessageKey{903, me, me, 1},
            [&](dstd::Span<const std::byte>, const dstd::Error* why) {
                cancelled.store(why != nullptr &&
                                why->is(dstd::Condition::Cancelled));
            });
        messaging->release(903);
        CHECK(cancelled.load());
    }

    TEST_CASE("a receive into a buffer takes the older of two messages") {
        comm::Communicator communicator = start_mpi();
        if (communicator.size() != 2) return;
        auto messaging = comm::detail::Hooks::messaging(communicator);
        enum Tag : std::uint64_t { Values, Marks, Gate, FirstGo, SecondGo };
        auto send = [&](Tag tag, std::byte value) {
            const std::uint32_t me = communicator.rank();
            messaging->send(comm::backend::MessageKey{904, me, 1 - me, tag},
                            comm::backend::Payload(
                                dstd::Vector<std::byte>(std::size_t{1}, value)),
                            comm::backend::HOLD_EVERYTHING, {});
        };
        if (communicator.rank() == 0) {
            for (const Tag go : {FirstGo, SecondGo}) {
                std::atomic<bool> told{false};
                messaging->recv(comm::backend::MessageKey{904, 1, 0, go},
                                [&](dstd::Span<const std::byte>,
                                    const dstd::Error*) { told.store(true); });
                REQUIRE(dftu_comm_test::spin_until([&] { return told.load(); },
                                                   HANG_LIMIT));
                if (go == FirstGo) send(Gate, std::byte{0});
                send(Values, go == FirstGo ? std::byte{1} : std::byte{2});
                send(Marks, std::byte{0});
            }
            meet(communicator);
            return;
        }
        std::atomic<bool> open{false};
        std::atomic<int> taken{0};
        std::byte marks[2] = {};
        std::byte values[2] = {};
        auto receive_into = [&](Tag tag, std::byte& into) {
            messaging->recv_into(
                comm::backend::MessageKey{904, 0, 1, tag}, 1,
                dstd::Span<std::byte>(&into, 1),
                [&](std::uint32_t, std::size_t, const dstd::Error*) {
                    taken.fetch_add(1);
                });
        };
        // Holds back every completion, so the first value waits unpaired. A
        // mark that landed says that the value before it arrived.
        messaging->recv(comm::backend::MessageKey{904, 0, 1, Gate},
                        [&](dstd::Span<const std::byte>, const dstd::Error*) {
                            dftu_comm_test::spin_until(
                                [&] { return open.load(); }, HANG_LIMIT);
                        });
        receive_into(Marks, marks[0]);
        receive_into(Marks, marks[1]);
        const std::uint64_t before = messaging->landed_bytes();
        send(FirstGo, std::byte{0});
        REQUIRE(dftu_comm_test::spin_until(
            [&] { return messaging->landed_bytes() > before; }, HANG_LIMIT));
        receive_into(Values, values[0]);
        send(SecondGo, std::byte{0});
        REQUIRE(dftu_comm_test::spin_until(
            [&] { return messaging->landed_bytes() > before + 1; },
            HANG_LIMIT));
        open.store(true);
        REQUIRE(dftu_comm_test::spin_until([&] { return taken.load() == 3; },
                                           HANG_LIMIT));
        receive_into(Values, values[1]);
        REQUIRE(dftu_comm_test::spin_until([&] { return taken.load() == 4; },
                                           HANG_LIMIT));
        CHECK(values[0] == std::byte{1});
        CHECK(values[1] == std::byte{2});
        meet(communicator);
    }

    TEST_CASE("a cancel that loses to the delivery leaves the send done") {
        comm::Communicator communicator = start_mpi();
        if (communicator.size() != 2) return;
        auto messaging = comm::detail::Hooks::messaging(communicator);
        const std::uint32_t me = communicator.rank();
        const comm::backend::MessageKey key{901, me, 1 - me, 7};
        std::atomic<int> received{0};
        if (me == 1) {
            // A receive waits, so the message is delivered when it arrives.
            messaging->recv(
                comm::backend::MessageKey{901, 0, 1, 7},
                [&](dstd::Span<const std::byte>, const dstd::Error* why) {
                    received.store(why == nullptr ? 1 : 2);
                });
        }
        comm::Group world = communicator.world(me);
        Runtime rt(2);
        auto ready = run_here(rt, [&]() -> coro::CoroTask<dstd::Result<void>> {
            co_return co_await world.barrier();
        });
        CHECK_FALSE(ready.has_value());
        if (me == 0) {
            std::atomic<int> done{0};
            std::atomic<bool> failed{true};
            comm::backend::StreamOpts opts;
            opts.depth = 4;
            const auto id = messaging->send(
                key, comm::backend::Payload(dstd::Vector<std::byte>(8)), opts,
                [&](const dstd::Error* why) {
                    failed.store(why != nullptr);
                    done.store(1);
                });
            messaging->cancel(
                key, id, dstd::Error(dstd::Condition::Cancelled, "too late"));
            REQUIRE(
                dftu_comm_test::spin_until([&] { return done.load() != 0; }));
            CHECK_FALSE(failed.load());
        } else {
            REQUIRE(dftu_comm_test::spin_until(
                [&] { return received.load() != 0; }));
            CHECK(received.load() == 1);
        }
    }
}
