// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <child_process.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/store/store_id.h>
#include <doctest/doctest.h>
#include <file_faults.h>
#include <scoped_env.h>
#include <testing_utilities.h>
#include <unix_process.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::store::detail;

namespace {

/// The calls of the store id API, by path. A path that does not open
/// reads as no store.
dstd::File dir_of(dstd::PathView path) {
    auto opened = dstd::File::open(path, dstd::OpenOptions{});
    return opened ? std::move(*opened) : dstd::File{};
}

StoreIdRead read_id(dstd::PathView path) {
    const dstd::File dir = dir_of(path);
    if (!dir.is_open()) return StoreIdRead{};
    return read_store_id(dir);
}

std::uint64_t ensure_id(dstd::PathView path) {
    const dstd::File dir = dir_of(path);
    if (!dir.is_open()) return 0;
    return ensure_store_id(dir);
}

std::uint64_t existing_id(dstd::PathView path) {
    const StoreIdRead read = read_id(path);
    return read.state == IdFile::Found ? read.id : 0;
}

dstd::Vector<dstd::String> names_in(const dstd::Path& dir) {
    dstd::Vector<dstd::String> names;
    auto opened = dstd::Dir::open(dir.view());
    REQUIRE(opened.has_value());
    auto listing = opened->entries();
    REQUIRE(listing.has_value());
    for (const dstd::DirEntry& entry : *listing) names.emplace_back(entry.name);
    return names;
}

/// One id, one marker for it, and nothing left over from a repair.
void check_one_store(const dstd::Path& dir, std::uint64_t id) {
    std::size_t marks = 0;
    for (const dstd::String& name : names_in(dir)) {
        if (dstd::PathView(name).extension() == ".mark") {
            ++marks;
            CHECK(name == marker_file_name(id));
        } else {
            CHECK(name == "store.id");
        }
    }
    CHECK(marks == 1);
    const StoreIdRead read = read_id(dir);
    CHECK(read.state == IdFile::Found);
    CHECK(read.id == id);
}

constexpr int THREADS = 8;

dstd::Vector<std::uint64_t> race_in_threads(const dstd::Path& dir) {
    dstd::Vector<std::uint64_t> ids(THREADS, 0);
    std::atomic<bool> go{false};
    dstd::Vector<dstd::Thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&, t] {
            while (!go.load(std::memory_order_acquire)) {
            }
            ids[static_cast<std::size_t>(t)] = ensure_id(dir);
        });
    }
    go.store(true, std::memory_order_release);
    for (dstd::Thread& thread : threads) thread.join();
    return ids;
}

}  // namespace

TEST_CASE("threads that make one store at once agree on one id") {
    for (int round = 0; round < 20; ++round) {
        dftu_utils_test::ScopedTestDir dir("store_id_threads");
        const auto ids = race_in_threads(dir.path());
        REQUIRE(ids[0] != 0);
        for (const std::uint64_t id : ids) CHECK(id == ids[0]);
        check_one_store(dir.path(), ids[0]);
    }
}

TEST_CASE("no reader sees a part of a new store.id") {
    int whole_count = 0;
    for (int round = 0; round < 50; ++round) {
        dftu_utils_test::ScopedTestDir dir("store_id_whole");
        const dstd::Path file = dir.file("store.id");
        std::atomic<bool> has_looked{false};
        std::atomic<bool> ended{false};
        int parts = 0;
        dstd::Thread reader([&] {
            while (!ended) {
                const auto text = dstd::fs::read_file(dstd::PathView(file));
                if (text)
                    ++(text->size() == STORE_ID_DIGITS ? whole_count : parts);
                has_looked = true;
            }
        });
        while (!has_looked) std::this_thread::yield();
        dstd::Vector<std::uint64_t> ids;
        {
#if DFTRACER_UTILS_TEST_PROBES
            const dftu_utils_test::CutWrites cut;
#endif
            ids = race_in_threads(dir.path());
        }
        ended = true;
        reader.join();
        CHECK(parts == 0);
        REQUIRE(ids[0] != 0);
        for (const std::uint64_t id : ids) CHECK(id == ids[0]);
        check_one_store(dir.path(), ids[0]);
    }
    CHECK(whole_count > 0);
}

#if DFTRACER_UTILS_TEST_PROBES
namespace {

/// The store.id that another process puts in place while this one makes its
/// own.
dstd::Path g_other_file;

void put_other_id() {
    REQUIRE(
        dstd::fs::write_file(dstd::PathView(g_other_file), "00000000000000cd")
            .has_value());
}

}  // namespace

TEST_CASE("a creator that loses the race takes the id of the winner") {
    using dftu_utils_test::FileCall;
    using dftu_utils_test::FileFault;
    // The other id comes before the write, or before the close.
    for (const FileCall at : {FileCall::Write, FileCall::Close}) {
        // The creation of the loser goes well, or fails too.
        for (const FileFault fault : {FileFault::None, FileFault::Failed}) {
            dftu_utils_test::ScopedTestDir dir("store_id_lost");
            g_other_file = dir.file("store.id");
            std::uint64_t id = 0;
            {
                dftu_utils_test::PlannedFault other(at, fault, 0, put_other_id);
                id = ensure_id(dir.path());
                CHECK(other.was_taken());
            }
            CHECK(id == 0xcd);
            check_one_store(dir.path(), 0xcd);
        }
    }
}

TEST_CASE("a file system that cannot rename to a new name takes a link") {
    using dftu_utils_test::FileCall;
    using dftu_utils_test::FileFault;
    for (const bool is_lost : {false, true}) {
        CAPTURE(is_lost);
        dftu_utils_test::ScopedTestDir dir("store_id_link");
        g_other_file = dir.file("store.id");
        dftu_utils_test::PlannedFault refused(FileCall::Rename,
                                              FileFault::Unsupported, 0,
                                              is_lost ? put_other_id : nullptr);
        const std::uint64_t id = ensure_id(dir.path());
        CHECK(refused.was_taken());
        REQUIRE(id != 0);
        CHECK((id == 0xcd) == is_lost);
        check_one_store(dir.path(), id);
    }
}

TEST_CASE("a store.id that cannot be written leaves nothing") {
    using dftu_utils_test::FileCall;
    using dftu_utils_test::FileFault;
    for (const FileCall at :
         {FileCall::Write, FileCall::Close, FileCall::Rename}) {
        dftu_utils_test::ScopedTestDir dir("store_id_failed");
        {
            dftu_utils_test::PlannedFault failed(at, FileFault::Failed);
            CHECK(ensure_id(dir.path()) == 0);
            CHECK(failed.was_taken());
        }
        CHECK(names_in(dir.path()).empty());
        const std::uint64_t id = ensure_id(dir.path());
        REQUIRE(id != 0);
        check_one_store(dir.path(), id);
    }
}

TEST_CASE("a repair that cannot be written keeps the old store.id") {
    using dftu_utils_test::FileCall;
    using dftu_utils_test::FileFault;
    for (const FileCall at :
         {FileCall::Write, FileCall::Close, FileCall::Rename}) {
        dftu_utils_test::ScopedTestDir dir("store_id_repair_failed");
        const dstd::Path file = dir.file("store.id");
        REQUIRE(dstd::fs::write_file(dstd::PathView(file), "no id"));
        {
            dftu_utils_test::PlannedFault failed(at, FileFault::Failed);
            CHECK(ensure_id(dir.path()) == 0);
            CHECK(failed.was_taken());
        }
        CHECK(names_in(dir.path()).size() == 1);
        const auto text = dstd::fs::read_file(dstd::PathView(file));
        REQUIRE(text.has_value());
        CHECK(*text == "no id");
    }
}
#endif

constexpr const char* ROOT_ENV = "DFTU_TEST_ROOT";
constexpr const char* NUMBERS_ENV = "DFTU_TEST_NUMBERS";
constexpr int CHILDREN = 2;

TEST_CASE("child: one id of a new store" * doctest::skip()) {
    fresh_process::announce();
    const dstd::Path root{common::Env::get<dstd::StringView>(ROOT_ENV).value()};
    const dstd::PathView numbers(
        common::Env::get<dstd::StringView>(NUMBERS_ENV).value());
    const int child = dftu_utils_test::take_number(numbers);
    REQUIRE(dftu_utils_test::wait_for_number(numbers, CHILDREN - 1));
    const std::uint64_t id = ensure_id(root);
    REQUIRE(id != 0);
    CHECK(dstd::fs::write_file(numbers / dstd::fmt<"said{}">(child),
                               marker_file_name(id))
              .has_value());
}

TEST_CASE("processes and threads that make one store at once agree") {
    for (int round = 0; round < 5; ++round) {
        dftu_utils_test::ScopedTestDir dir("store_id_processes");
        dftu_utils_test::ScopedTestDir numbers("store_id_numbers");
        const dftu_utils_test::ScopedEnv in_root(ROOT_ENV, dir.path());
        const dftu_utils_test::ScopedEnv in_numbers(NUMBERS_ENV,
                                                    numbers.path());
        dftu_utils_test::ChildProcesses children("child: one id of a new store",
                                                 CHILDREN, 60000);
        REQUIRE(dftu_utils_test::wait_for_number(numbers.path(), CHILDREN - 1));
        const auto ids = race_in_threads(dir.path());
        children.join();
        REQUIRE(ids[0] != 0);
        for (const std::uint64_t id : ids) CHECK(id == ids[0]);
        for (int c = 0; c < CHILDREN; ++c) {
            auto said =
                dstd::fs::read_file(numbers.file(dstd::fmt<"said{}">(c)));
            REQUIRE(said.has_value());
            CHECK(*said == marker_file_name(ids[0]));
        }
        check_one_store(dir.path(), ids[0]);
    }
}

TEST_CASE("a store.id that is not an id is replaced by a whole file") {
    dftu_utils_test::ScopedTestDir dir("store_id_invalid");
    REQUIRE(dstd::fs::write_file(dstd::PathView(dir.file("store.id")),
                                 "not an id at all")
                .has_value());
    const std::uint64_t id = ensure_id(dir.path());
    REQUIRE(id != 0);
    check_one_store(dir.path(), id);
    CHECK(ensure_id(dir.path()) == id);
}

TEST_CASE("a short store.id of a dead creator is waited for, then replaced") {
    dftu_utils_test::ScopedTestDir dir("store_id_short");
    REQUIRE(dstd::fs::write_file(dstd::PathView(dir.file("store.id")), "ab")
                .has_value());
    // The file is young, so the first call waits for its creator and gives up
    // when no creator finishes it.
    const std::uint64_t id = ensure_id(dir.path());
    REQUIRE(id != 0);
    check_one_store(dir.path(), id);
}

TEST_CASE("a store.id that is not the start of an id is invalid at once") {
    for (const char* junk : {"zz", "not an id", "0123456789abcdef0", "ab cd"}) {
        dftu_utils_test::ScopedTestDir dir("store_id_junk");
        REQUIRE(dstd::fs::write_file(dstd::PathView(dir.file("store.id")), junk)
                    .has_value());
        const std::uint64_t started = dstd::steady_now_ns();
        const StoreIdRead read = read_id(dir.path());
        const std::uint64_t waited = dstd::steady_now_ns() - started;
        CHECK(read.state == IdFile::Invalid);
        CHECK(waited < 500'000'000ULL);
    }
}

TEST_CASE("a reader waits for a creator that is writing store.id") {
    dftu_utils_test::ScopedTestDir dir("store_id_wait");
    REQUIRE(dstd::fs::write_file(dstd::PathView(dir.file("store.id")), "")
                .has_value());
    dstd::Thread creator([&] {
        ::usleep(30'000);
        dstd::fs::write_file(dstd::PathView(dir.file("store.id")),
                             "00000000000000ab")
            .discard();
    });
    const StoreIdRead read = read_id(dir.path());
    creator.join();
    CHECK(read.state == IdFile::Found);
    CHECK(read.id == 0xab);
}

TEST_CASE("a missing directory and a reader of an older store make no id") {
    dftu_utils_test::ScopedTestDir dir("store_id_none");
    const dstd::Path nowhere = dir.path() / "absent";
    CHECK(ensure_id(nowhere) == 0);
    CHECK(existing_id(dir.path()) == 0);
    CHECK(names_in(dir.path()).empty());
    const std::uint64_t made = ensure_id(dir.path());
    CHECK(made != 0);
    CHECK(existing_id(dir.path()) == made);
}
