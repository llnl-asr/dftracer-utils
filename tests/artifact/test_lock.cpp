// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/files.h>
#include <budget_guard.h>
#include <dataframe/cap_guard.h>
#include <dataframe/heap_room.h>
#include <dftracer/utils/artifact/staging.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/thread.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>

// The lock that a commit takes, and commits that fail or meet.
using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::ArtifactError;
using artifact::File;
using artifact::Writer;
using artifact::detail::IoStep;
using Lock = artifact::detail::LockFile;
using std::chrono::milliseconds;

namespace {

dstd::Error no_space() {
    return dstd::Error{dstd::Condition::NoSpace, "the disk is full"};
}

/// A file system with no hard links.
dstd::Result<void> old_file_system(IoStep step) {
    if (step == IoStep::Link)
        return dstd::Error{dstd::Condition::Unsupported, "not here"};
    return {};
}

dstd::String record_of(int process, dstd::StringView id) {
    return dstd::fmt<
        R"({"host":"far-away","boot":"b","space":"x","process":{},"id":"{}"})">(
        process, id);
}

constexpr const char* LAST_STEP_ENV = "DFTU_TEST_LAST_STEP";
constexpr const char* OLD_FILES_ENV = "DFTU_TEST_OLD_FILES";

/// Whether the parent of this child test case wants no hard links.
bool wants_old_file_system() {
    return common::Env::get<int>(OLD_FILES_ENV).value_or(0) != 0;
}

/// Runs a process that dies in the first step @p last of taking the lock of
/// @p path, or with the lock when there is no such step.
void die_with_lock(const dstd::Path& path,
                   dstd::Optional<IoStep> last = dstd::nullopt,
                   bool has_links = true) {
    const ScopedEnv step(LAST_STEP_ENV,
                         dstd::to_string(last ? static_cast<int>(*last) : -1));
    const ScopedEnv links(OLD_FILES_ENV, has_links ? "0" : "1");
    run_children("child: dies with a lock", path);
}

dstd::String text_at(const dstd::Path& path) {
    auto text = dstd::fs::read_file(path);
    require_ok(text, "read_file");
    return std::move(*text);
}

/// The record that waits beside the lock `lock` of this process, or nothing.
dstd::Optional<dstd::Path> record_beside(const dstd::Path& lock) {
    const dstd::Path folder(lock.view().parent());
    const dstd::String start = dstd::fmt<"{}.">(lock.view().filename());
    for (const dstd::String& name : others_in(folder, {}))
        if (name.starts_with(start) && !name.ends_with(".next"))
            return folder / name;
    return dstd::nullopt;
}

/// The name of the record that may take over the lock `lock`.
dstd::Path next_of(const dstd::Path& lock) {
    constexpr dstd::StringView KEY = R"("id":")";
    const dstd::String text = text_at(lock);
    const std::size_t at = text.find(KEY);
    REQUIRE(at != dstd::String::npos);
    return dstd::Path(
        dstd::fmt<"{}.{}.next">(lock.str(), text.substr(at + KEY.size(), 16)));
}

Bytes random_bytes(std::size_t size) {
    Random random(7);
    Bytes out(size);
    for (std::size_t i = 0; i + 8 <= size; i += 8) {
        const std::uint64_t v = random();
        std::memcpy(out.data() + i, &v, 8);
    }
    return out;
}

}  // namespace

TEST_CASE("child: dies with a lock" * doctest::skip()) {
    const dstd::Path path = child_path();
    const int last = common::Env::get<int>(LAST_STEP_ENV).value();
    dstd::Function<dstd::Result<void>(IoStep)> hook =
        [&](IoStep step) -> dstd::Result<void> {
        if (static_cast<int>(step) == last) ::_exit(0);
        return wants_old_file_system() ? old_file_system(step)
                                       : dstd::Result<void>{};
    };
    artifact::detail::call_before_change(&hook);
    const auto lock = Lock::take(path);
    ::_exit(lock && last < 0 ? 0 : 1);
}

TEST_CASE("child: saves five notes" * doctest::skip()) {
    const dstd::Path path = child_path();
    const int child = child_number();
    // The folder for temporary files can differ.
    const dstd::Path own = child_folder() / dstd::fmt<"tmp{}">(child);
    REQUIRE(dstd::fs::create_directory(own).has_value());
    const ScopedEnv temporary("TMPDIR", own);
    dstd::Function<dstd::Result<void>(IoStep)> hook = old_file_system;
    if (wants_old_file_system()) artifact::detail::call_before_change(&hook);
    for (int n = 0; n < 5; ++n) {
        auto writer = Writer::open(path);
        require_ok(writer, "open");
        require_ok(writer->add_note(dstd::fmt<"{}-{}">(child, n), "x"),
                   "add_note");
        require_ok(writer->commit(), "commit");
    }
    artifact::detail::call_before_change(nullptr);
}

// First, because a child that fork makes of a process with the threads of a
// runtime can hang.
TEST_CASE("one of many waiters takes over the lock of a dead process") {
    ScopedTestDir dir("artifact_take_over");
    const dstd::Path path = dir.file("a.dfa");
    bool is_old = false;
    SUBCASE("") {}
    SUBCASE("with no hard links") { is_old = true; }
    die_with_lock(path);
    REQUIRE(*dstd::fs::exists(dir.file("a.dfa.lock")));
    {
        const ScopedEnv links(OLD_FILES_ENV, is_old ? "1" : "0");
        run_children("child: saves five notes", path, 4);
    }
    CHECK(names_in(path).size() == 20);
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
}

TEST_CASE("writers that die while they take a lock over") {
    ScopedTestDir dir("artifact_take_over_dies");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    bool has_links = true;
    SUBCASE("") {}
    SUBCASE("with no hard links") { has_links = false; }
    die_with_lock(path);
    const dstd::String dead = text_at(lock);
    // Each dies before it puts its record in place of the one before it.
    for (int i = 0; i < 3; ++i) die_with_lock(path, IoStep::Rename, has_links);
    CHECK(text_at(lock) == dead);
    int next = 0;
    for (const dstd::String& name : others_in(dir.path(), {}))
        if (name.ends_with(".next")) ++next;
    CHECK(next == 3);
    {
        const auto taken = Lock::take(path, milliseconds(0));
        require_ok(taken, "take");
        CHECK(text_at(lock) != dead);
    }
    for (const dstd::String& name : others_in(dir.path(), {})) {
        CAPTURE(name);
        CHECK(artifact::detail::is_lock_record_name(name, "a.dfa"));
        CHECK(!name.ends_with(".next"));
    }
    // Somebody removes the lock while the record of a take-over is there.
    die_with_lock(path);
    die_with_lock(path, IoStep::Rename, has_links);
    require_ok(dstd::fs::remove(lock), "remove");
    add_note(path, "n", "1");
    next = 0;
    for (const dstd::String& name : others_in(dir.path(), {}))
        if (name.ends_with(".next")) ++next;
    CHECK(next == 1);
    const ShiftedClock clock(25);
    require_ok(artifact::compact(path), "compact");
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
}

TEST_CASE("a waiter that saw a dead holder does not replace a live one") {
    ScopedTestDir dir("artifact_take_over_late");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    die_with_lock(path);
    const dstd::String live = record_of(5, "00000000000000bb");
    // Another writer takes the dead lock over, ends, and a third one has the
    // lock, all of it before this one asks for the right to take it over.
    int links = 0;
    const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
        if (step == IoStep::Link && ++links == 2)
            require_ok(dstd::fs::write_file(lock, live), "write");
        return {};
    });
    const auto got = Lock::take(path, milliseconds(50));
    CHECK(links >= 2);
    REQUIRE(!got.has_value());
    CHECK(got.error().is_code(ArtifactError::Busy));
    CHECK(text_at(lock) == live);
    CHECK(others_in(dir.path(), {"a.dfa.lock"}).empty());
}

TEST_CASE("a take-over that another process holds up") {
    ScopedTestDir dir("artifact_take_over_held");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    die_with_lock(path);
    const dstd::Path next = next_of(lock);
    dstd::String text = record_of(77, "00000000000000cc");
    dstd::StringView want = "process 77 on host far-away";
    bool is_readable = true;
    SUBCASE("") {}
    SUBCASE("and whose record is not whole") {
        text.resize(20);
        want = "names no writer that can be read";
    }
    SUBCASE("and whose record nobody may read") {
        if (::geteuid() == 0) return;
        want = "names no writer that can be read";
        is_readable = false;
    }
    require_ok(dstd::fs::write_file(next, text), "write");
    if (!is_readable) set_mode(next, 0);
    const dstd::String dead = text_at(lock);
    const auto got = Lock::take(path, milliseconds(50));
    REQUIRE(!got.has_value());
    CHECK(got.error().is_code(ArtifactError::Busy));
    const dstd::StringView message = got.error().message();
    CAPTURE(message);
    CHECK(message.find(next.str()) != dstd::StringView::npos);
    CHECK(message.find(want) != dstd::StringView::npos);
    CHECK(text_at(lock) == dead);
}

TEST_CASE("a record of a take-over whose answer is lost goes") {
    if (::geteuid() == 0) return;
    ScopedTestDir dir("artifact_take_over_lost");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    die_with_lock(path);
    const dstd::Path next = next_of(lock);
    int links = 0;
    const auto got = [&] {
        const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
            if (step != IoStep::Link) return {};
            ++links;
            if (links == 2) {
                const auto record = record_beside(lock);
                REQUIRE(record.has_value());
                REQUIRE(::link(record->c_str(), next.c_str()) == 0);
                set_mode(next, 0);
                return dstd::Error{dstd::Condition::Io, "the answer is lost"};
            }
            // The wait ends at the next look, which fails too.
            if (links == 3) {
                set_mode(next, 0644);
                set_mode(lock, 0);
            }
            return {};
        });
        return Lock::take(path, milliseconds(1));
    }();
    set_mode(lock, 0644);
    REQUIRE(!got.has_value());
    CHECK(got.error().is_code(ArtifactError::Busy));
    CHECK(links == 3);
    CHECK(!*dstd::fs::exists(next));
    require_ok(Lock::take(path, milliseconds(0)), "take");
    CHECK(others_in(dir.path(), {}).empty());
}

// The dead process can have given a new file its name without a sync.
TEST_CASE("a take-over makes the names in the folder durable") {
    ScopedTestDir dir("artifact_take_over_sync");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    bool is_lost = false;
    SUBCASE("") {}
    SUBCASE("and the answer to the rename is lost") { is_lost = true; }
    die_with_lock(path);
    const dstd::Path next = next_of(lock);
    dstd::Vector<IoStep> steps;
    const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
        steps.push_back(step);
        if (step != IoStep::Rename || !is_lost) return {};
        require_ok(dstd::fs::rename(next, lock), "rename");
        return dstd::Error{dstd::Condition::Io, "the answer is lost"};
    });
    require_ok(Lock::take(path, milliseconds(0)), "take");
    REQUIRE(steps.size() > 2);
    CHECK(steps[steps.size() - 2] == IoStep::SyncFolder);
    CHECK(steps.back() == IoStep::Rename);
    steps.clear();
    require_ok(Lock::take(path, milliseconds(0)), "take");
    CHECK(std::count(steps.begin(), steps.end(), IoStep::SyncFolder) == 0);
}

TEST_CASE("a take-over whose sync fails leaves it to the next writer") {
    ScopedTestDir dir("artifact_take_over_no_sync");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    die_with_lock(path);
    const dstd::String dead = text_at(lock);
    int syncs = 0;
    for (const bool is_failing : {true, true, false}) {
        CAPTURE(is_failing);
        const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
            if (step != IoStep::SyncFolder) return {};
            ++syncs;
            if (is_failing) return dstd::Error{dstd::Condition::Io, "no sync"};
            return {};
        });
        const auto got = Lock::take(path, milliseconds(0));
        CHECK(got.has_value() == !is_failing);
        if (is_failing) {
            CHECK(got.error().is(dstd::Condition::Io));
            CHECK(others_in(dir.path(), {}) ==
                  dstd::Vector<dstd::String>{"a.dfa.lock"});
        }
        CHECK((text_at(lock) == dead) == is_failing);
    }
    CHECK(syncs == 3);
}

#ifndef _WIN32  // which has no fork
TEST_CASE("a child process leaves the lock of its parent alone") {
    ScopedTestDir dir("artifact_forked_lock");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    auto held =
        Lock::take(path, milliseconds(0), milliseconds(0), milliseconds(10));
    require_ok(held, "take");
    const dstd::String text = text_at(lock);
    const pid_t child = start_child([&] {
        Lock other = std::move(*held);
        other = Lock();
        return 0;
    });
    CHECK(code_of(child) == 0);
    CHECK(text_at(lock) == text);
    age(lock, 3600);
    const std::uint64_t old = dstd::fs::stat(lock)->mtime_ns;
    const auto has_sign = [&] {
        return dstd::fs::stat(lock)->mtime_ns > old + 1'000'000'000;
    };
    for (int i = 0; i < 6000 && !has_sign(); ++i)
        std::this_thread::sleep_for(milliseconds(10));
    CHECK(has_sign());
    held->release();
    CHECK(!*dstd::fs::exists(lock));
}
#endif

TEST_CASE("the answer to a request for the lock is lost") {
    ScopedTestDir dir("artifact_lost_answer");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    IoStep lost = IoStep::Link;
    bool has_error = false;
    SUBCASE("of a link, and the second one says that it is there") {}
    SUBCASE("of a link") { has_error = true; }
    SUBCASE("of a rename") {
        die_with_lock(path);
        lost = IoStep::Rename;
        has_error = true;
    }
    int count = 0;
    const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
        if (step != lost || ++count != 1) return {};
        const auto record = record_beside(lock);
        REQUIRE(record.has_value());
        if (lost == IoStep::Link) {
            REQUIRE(::link(record->c_str(), lock.c_str()) == 0);
        } else {
            for (const dstd::String& name : others_in(dir.path(), {}))
                if (name.ends_with(".next"))
                    require_ok(dstd::fs::rename(dir.file(name), lock),
                               "rename");
        }
        if (!has_error) return {};
        return dstd::Error{dstd::Condition::Io, "the answer is lost"};
    });
    {
        const auto got = Lock::take(path, milliseconds(0));
        require_ok(got, "take");
        CHECK(count == 1);
        CHECK(*dstd::fs::exists(lock));
    }
    CHECK(others_in(dir.path(), {}).empty());
}

#ifndef _WIN32  // which has no fork
TEST_CASE("a child process leaves the private files of its parent alone") {
    ScopedTestDir dir("artifact_forked_files");
    const dstd::Path path = dir.file("a.dfa");
    dstd::Optional<Writer> writer(open_writer(path));
    // More than waits in memory.
    require_ok(writer->add_blob("b", random_bytes(65 << 20), "a/b"),
               "add_blob");
    REQUIRE(others_in(dir.path(), {}).size() == 1);
    const pid_t child = start_child([&] {
        writer.reset();
        return 0;
    });
    CHECK(code_of(child) == 0);
    CHECK(others_in(dir.path(), {}).size() == 1);
    require_ok(writer->commit(), "commit");
    CHECK(others_in(dir.path(), {}) == dstd::Vector<dstd::String>{"a.dfa"});
    CHECK(*File::open(path)->bytes("b") == random_bytes(65 << 20));
}
#endif

TEST_CASE("the lock is free while a writer packs") {
    ScopedTestDir dir("artifact_free_lock");
    const dstd::Path path = dir.file("a.dfa");
    Writer first = open_writer(path);
    require_ok(first.add_table("t", numbers(0)), "add_table");
    CHECK(Lock::take(path, milliseconds(0)).has_value());
    CHECK(others_in(dir.path(), {}).empty());
    add_note(path, "other", "o");
    require_ok(first.commit(), "commit");
    CHECK(names_in(path) == dstd::Vector<dstd::String>{"other", "t"});
}

TEST_CASE("each commit plays its calls on the newest list") {
    ScopedTestDir dir("artifact_newest");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "both", "0");
    add_note(path, "old", "0");
    Writer one = open_writer(path);
    Writer two = open_writer(path);
    require_ok(one.add_note("both", "1"), "add_note");
    require_ok(one.remove("old"), "remove");
    require_ok(one.add_note("old", "1"), "add_note");
    require_ok(two.add_note("both", "2"), "add_note");
    require_ok(two.add_note("new", "2"), "add_note");
    // The order of the commits counts, not that of the calls or the opens.
    require_ok(two.commit(), "commit");
    SUBCASE("") {}
    SUBCASE("with a compact between them") {
        require_ok(artifact::compact(path), "compact");
    }
    require_ok(one.commit(), "commit");
    const auto file = File::open(path);
    REQUIRE(file.has_value());
    CHECK(names_in(path) == dstd::Vector<dstd::String>{"new", "both", "old"});
    CHECK(text_of(*file, "both") == "1");
    CHECK(text_of(*file, "old") == "1");
    CHECK(text_of(*file, "new") == "2");
}

TEST_CASE("a remove of a name that is gone undoes the whole commit") {
    ScopedTestDir dir("artifact_gone");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "one", "1");
    Writer writer = open_writer(path);
    require_ok(writer.add_note("two", "2"), "add_note");
    require_ok(writer.remove("one"), "remove");
    {
        Writer faster = open_writer(path);
        require_ok(faster.remove("one"), "remove");
        require_ok(faster.commit(), "commit");
    }
    const Bytes before = read_bytes(path);
    const auto done = writer.commit();
    REQUIRE(!done.has_value());
    CHECK(done.error().is(dstd::Condition::NotFound));
    CHECK(read_bytes(path) == before);
    CHECK(writer.commit().error().is(dstd::Condition::InvalidArgument));
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
}

TEST_CASE("a commit that gets Busy can be tried again") {
    ScopedTestDir dir("artifact_try_again");
    const dstd::Path path = dir.file("a.dfa");
    Writer writer = open_writer(path);
    require_ok(writer.add_note("n", "1"), "add_note");
    const dstd::Path lock = dir.file("a.dfa.lock");
    require_ok(dstd::fs::write_file(lock, record_of(5, "0000000000000001")),
               "write");
    artifact::detail::limit_wait_for_test(milliseconds(50));
    const auto busy = writer.commit();
    artifact::detail::limit_wait_for_test(milliseconds::max());
    REQUIRE(!busy.has_value());
    CHECK(busy.error().is_code(ArtifactError::Busy));
    CHECK(dstd::StringView(busy.error().message()).find("far-away") !=
          dstd::StringView::npos);
    require_ok(dstd::fs::remove(lock), "remove");
    require_ok(writer.commit(), "commit");
    CHECK(names_in(path).size() == 1);
}

TEST_CASE("a waiter goes on while the holder of the lock changes") {
    ScopedTestDir dir("artifact_holders");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    const dstd::Path next = dir.file("next");
    std::atomic<bool> is_done{false};
    require_ok(dstd::fs::write_file(lock, record_of(5, "0000000000000001")),
               "write");
    dstd::Thread holders([&] {
        // The same process again and again, so that only the id tells.
        for (int i = 1; !is_done.load(); ++i) {
            std::this_thread::sleep_for(milliseconds(20));
            dstd::fs::write_file(next,
                                 record_of(5, dstd::fmt<"{:016x}">(i + 1)))
                .discard();
            dstd::fs::rename(next, lock).discard();
        }
    });
    const auto waited = [&](milliseconds wait, milliseconds longest) {
        const std::uint64_t start = dstd::steady_now_ns();
        const auto got = Lock::take(path, wait, longest);
        REQUIRE(!got.has_value());
        CHECK(got.error().is_code(ArtifactError::Busy));
        return milliseconds((dstd::steady_now_ns() - start) / 1'000'000);
    };
    // Three times as long as one holder may take.
    CHECK(waited(milliseconds(1500), milliseconds(4500)) >= milliseconds(4500));
    is_done.store(true);
    holders.join();
    const milliseconds alone = waited(milliseconds(200), milliseconds(60'000));
    CHECK(alone >= milliseconds(200));
    // Less than the default wait of 30 s.
    CHECK(alone < milliseconds(25'000));
}

TEST_CASE("a holder shows that it lives") {
    ScopedTestDir dir("artifact_sign");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    const auto take = [&](milliseconds wait) {
        return Lock::take(path, wait, milliseconds(60'000), milliseconds(20));
    };
    auto first = take(milliseconds(0));
    require_ok(first, "take");
    // The thread goes on when the lock moves.
    Lock held = std::move(*first);
    dstd::Optional<Lock> moved(std::move(held));
    const auto now = moved->now_us();
    require_ok(now, "now_us");
    CHECK(static_cast<std::uint64_t>(*now) ==
          doctest::Approx(static_cast<double>(dstd::system_now_ns() / 1000))
              .epsilon(1e-6));
    dstd::Thread waiter([&] {
        const auto got = take(milliseconds(1500));
        CHECK(got.has_value());
    });
    // Longer than a waiter waits for a lock that shows no life.
    std::this_thread::sleep_for(milliseconds(2500));
    CHECK(*dstd::fs::exists(lock));
    moved.reset();
    waiter.join();
    CHECK(others_in(dir.path(), {}).empty());
}

TEST_CASE("a lock that nobody may read") {
    if (::geteuid() == 0) return;
    ScopedTestDir dir("artifact_unreadable");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    require_ok(dstd::fs::write_file(lock, record_of(5, "00000000000000bb")),
               "write");
    set_mode(lock, 0);
    // A look that fails is no sign of life.
    bool is_every = false;
    SUBCASE("at any time") { is_every = true; }
    SUBCASE("at each second look") {}
    int count = 0;
    const std::uint64_t start = dstd::steady_now_ns();
    const auto got = [&] {
        const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
            if (step == IoStep::Link)
                set_mode(lock, is_every || ++count % 2 == 0 ? 0 : 0600);
            return {};
        });
        return Lock::take(path, milliseconds(300), milliseconds(60'000));
    }();
    set_mode(lock, 0);
    const std::uint64_t waited = dstd::steady_now_ns() - start;
    REQUIRE(!got.has_value());
    CHECK(got.error().is_code(ArtifactError::Busy));
    // Less than the default wait of 30 s.
    CHECK(waited < 25'000'000'000);
    for (const bool is_lost : {false, true}) {
        CAPTURE(is_lost);
        // With no answer, only a look tells who has the lock.
        const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
            if (step == IoStep::Link && is_lost)
                return dstd::Error{dstd::Condition::Io, "the answer is lost"};
            return {};
        });
        const auto again =
            Lock::take(path, milliseconds(20), milliseconds(1000));
        REQUIRE(!again.has_value());
        CHECK(again.error().is_code(ArtifactError::Busy));
        CHECK(dstd::StringView(again.error().message()).find(lock.str()) !=
              dstd::StringView::npos);
    }
}

TEST_CASE("a lock that comes and goes is no error") {
    ScopedTestDir dir("artifact_flicker");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    const dstd::Path next = dir.file("next");
    std::atomic<bool> is_done{false};
    dstd::Thread other([&] {
        const dstd::String text = record_of(5, "00000000000000bb");
        while (!is_done.load()) {
            dstd::fs::write_file(next, text).discard();
            dstd::fs::rename_no_replace(next, lock).discard();
            const auto now = dstd::fs::read_file(lock);
            if (now && *now == text) dstd::fs::remove(lock).discard();
        }
    });
    dstd::Function<dstd::Result<void>(IoStep)> hook = old_file_system;
    for (const bool has_links : {true, false}) {
        if (!has_links) artifact::detail::call_before_change(&hook);
        for (int i = 0; i < 100; ++i) {
            const auto got = Lock::take(path);
            require_ok(got, "take");
        }
        artifact::detail::call_before_change(nullptr);
    }
    is_done.store(true);
    other.join();
}

TEST_CASE("a commit that cannot make its lock can be tried again") {
    ScopedTestDir dir("artifact_no_lock");
    const dstd::Path path = dir.file("a.dfa");
    Writer writer = open_writer(path);
    require_ok(writer.add_note("n", "1"), "add_note");
    for (const IoStep failing : {IoStep::Create, IoStep::Link}) {
        const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
            if (step == failing) return no_space();
            return {};
        });
        CHECK(writer.commit().error().is(dstd::Condition::NoSpace));
        CHECK(others_in(dir.path(), {}).empty());
    }
    require_ok(writer.commit(), "commit");
    CHECK(names_in(path).size() == 1);
}

TEST_CASE("a lock that names no writer stays") {
    ScopedTestDir dir("artifact_unwritten");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path lock = dir.file("a.dfa.lock");
    dstd::Function<dstd::Result<void>(IoStep)> hook = old_file_system;
    for (const dstd::StringView text :
         {dstd::StringView(), dstd::StringView(R"({"host":"far-a)"),
          dstd::StringView(R"({"process":1,"id":"x"})")}) {
        for (const bool has_links : {true, false}) {
            CAPTURE(text);
            CAPTURE(has_links);
            if (!has_links) artifact::detail::call_before_change(&hook);
            require_ok(dstd::fs::write_file(lock, text), "write");
            age(lock, 3600);
            const auto got = Lock::take(path, milliseconds(30));
            artifact::detail::call_before_change(nullptr);
            REQUIRE(!got.has_value());
            CHECK(got.error().is_code(ArtifactError::Busy));
            const dstd::StringView message = got.error().message();
            CHECK(message.find(lock.str()) != dstd::StringView::npos);
            CHECK(message.find("remove the file when no writer runs") !=
                  dstd::StringView::npos);
            CHECK(others_in(dir.path(), {}) ==
                  dstd::Vector<dstd::String>{"a.dfa.lock"});
        }
    }
}

TEST_CASE("a file system with no hard links") {
    ScopedTestDir dir("artifact_no_links");
    const dstd::Path path = dir.file("a.dfa");
    const ChangeHook hook(old_file_system);
    dstd::Vector<dstd::Thread> threads;
    for (int t = 0; t < 4; ++t)
        threads.emplace_back([&, t] {
            for (int n = 0; n < 5; ++n)
                add_note(path, dstd::fmt<"{}-{}">(t, n), "x");
        });
    for (dstd::Thread& t : threads) t.join();
    CHECK(names_in(path).size() == 20);
    require_ok(artifact::compact(path), "compact");
    CHECK(names_in(path).size() == 20);
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
}

TEST_CASE("a file that appears without the lock is not replaced") {
    ScopedTestDir dir("artifact_appears");
    const dstd::Path path = dir.file("a.dfa");
    Writer writer = open_writer(path);
    require_ok(writer.add_note("n", "1"), "add_note");
    bool has_links = true;
    SUBCASE("") {}
    SUBCASE("with no hard links") { has_links = false; }
    const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
        if (step == IoStep::Sync)
            require_ok(dstd::fs::write_file(path, "mine"), "write");
        return has_links ? dstd::Result<void>{} : old_file_system(step);
    });
    CHECK(!writer.commit().has_value());
    CHECK(read_bytes(path) == Bytes{'m', 'i', 'n', 'e'});
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
}

TEST_CASE("a second name that a crash left does no harm") {
    ScopedTestDir dir("artifact_second_name");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path left = dir.file("a.dfa.00112233445566ff.new");
    add_note(path, "one", "1");
    REQUIRE(::link(path.c_str(), left.c_str()) == 0);
    Writer writer = open_writer(path);
    CHECK(*dstd::fs::exists(left));
    require_ok(writer.add_note("two", "2"), "add_note");
    require_ok(writer.commit(), "commit");
    CHECK(!*dstd::fs::exists(left));
    REQUIRE(::link(path.c_str(), left.c_str()) == 0);
    require_ok(artifact::compact(path), "compact");
    CHECK(!*dstd::fs::exists(left));
    CHECK(names_in(path).size() == 2);
    CHECK(Writer::open(dir.file("none/a.dfa"))
              .error()
              .is(dstd::Condition::NotFound));
}

TEST_CASE("packed bytes wait in memory and then in a private file") {
    ScopedTestDir dir("artifact_staging");
    const dstd::Path name = dir.file("private");
    int made = 0;
    artifact::detail::Staging staging(
        artifact::detail::MAX_INLINE_PARTITION, [&] {
            ++made;
            return artifact::detail::PrivateFile::make(name, 0600);
        });
    const Bytes all = random_bytes(12 << 20);
    const auto add = [&](std::size_t from, std::size_t to) {
        return staging.append(dstd::ByteView(all.data() + from, to - from));
    };
    const auto written = [&] {
        const dstd::Path copy = dir.file("copy");
        auto file = artifact::detail::create_file(copy, 0600);
        require_ok(file, "create_file");
        artifact::detail::Output out(*file, 0);
        require_ok(staging.copy_to(out), "copy_to");
        require_ok(out.flush(), "flush");
        Bytes got = read_bytes(copy);
        require_ok(dstd::fs::remove(copy), "remove");
        return got;
    };
    const auto is_prefix = [&](std::size_t size) {
        CHECK(staging.position() == size);
        const Bytes got = written();
        return got.size() == size &&
               std::memcmp(got.data(), all.data(), size) == 0;
    };
    require_ok(add(0, 700'000), "append");
    require_ok(add(700'000, 1 << 20), "append");
    CHECK(!staging.is_in_file());
    CHECK(is_prefix(1 << 20));
    staging.rewind(900'000);
    CHECK(is_prefix(900'000));
    staging.rewind(0);
    CHECK(is_prefix(0));
    require_ok(add(0, 900'000), "append");
    // One more than fits.
    require_ok(add(900'000, (1 << 20) + 1), "append");
    CHECK(staging.is_in_file());
    CHECK(made == 1);
    CHECK(is_prefix((1 << 20) + 1));
    require_ok(add((1 << 20) + 1, 9 << 20), "append");
    {
        const ChangeHook hook([](IoStep step) -> dstd::Result<void> {
            if (step == IoStep::Write) return no_space();
            return {};
        });
        const auto added = add(9 << 20, all.size());
        CHECK(!added.has_value());
    }
    staging.rewind(5 << 20);
    CHECK(dstd::fs::stat(name)->size <=
          artifact::detail::FIRST_SESSION + (5 << 20));
    CHECK(is_prefix(5 << 20));
    require_ok(add(5 << 20, all.size()), "append");
    CHECK(is_prefix(all.size()));
}

TEST_CASE("packed bytes go to the private file when the budget is short") {
    ScopedTestDir dir("artifact_small_budget");
    const dstd::Path path = dir.file("a.dfa");
    Writer writer = open_writer(path);
    const Bytes all = random_bytes(12 << 20);
    {
        const dftu_utils_test::BudgetGuard small(std::size_t{16} << 20);
        for (int n = 0; n < 3; ++n)
            require_ok(writer.add_blob(dstd::fmt<"b{}">(n), all, "a/b"),
                       "add_blob");
        // Before the 64 MiB that a writer may hold.
        CHECK(others_in(dir.path(), {}).size() == 1);
        require_ok(writer.commit(), "commit");
    }
    const auto file = File::open(path);
    for (int n = 0; n < 3; ++n) CHECK(*file->bytes(dstd::fmt<"b{}">(n)) == all);
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
}

TEST_CASE("a writer goes on after a full disk") {
    ScopedTestDir dir("artifact_full_disk");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "one", "1");
    Writer writer = open_writer(path);
    require_ok(writer.add_note("two", "2"), "add_note");
    for (const IoStep failing : {IoStep::Create, IoStep::Write}) {
        const ChangeHook hook([&](IoStep step) -> dstd::Result<void> {
            if (step == failing) return no_space();
            return {};
        });
        const auto added =
            writer.add_blob("big", random_bytes(65 << 20), "a/b");
        REQUIRE(!added.has_value());
        CHECK(added.error().is(dstd::Condition::NoSpace));
    }
    for (const dstd::String& left : others_in(dir.path(), {"a.dfa"}))
        CHECK(dstd::fs::stat(dir.file(left))->size <= 64 * 1024);
    require_ok(writer.add_note("three", "3"), "add_note");
    require_ok(writer.commit(), "commit");
    CHECK(names_in(path) == dstd::Vector<dstd::String>{"one", "two", "three"});
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
}

// Last, because it starts the threads of the runtime.
TEST_CASE("the hard limit stops a write and not the writer") {
    ScopedTestDir dir("artifact_hard_limit");
    const dstd::Path path = dir.file("a.dfa");
    Writer writer = open_writer(path);
    require_ok(writer.add_note("one", "1"), "add_note");
    const Bytes all = random_bytes(12 << 20);
    {
        const CapGuard small(cap_with(std::size_t{4} << 20));
        const auto added = writer.add_blob("big", all, "a/b");
        REQUIRE(!added.has_value());
        CHECK(added.error().is(dstd::Condition::OutOfMemory));
    }
    require_ok(writer.add_blob("big", all, "a/b"), "add_blob");
    require_ok(writer.commit(), "commit");
    CHECK(names_in(path) == dstd::Vector<dstd::String>{"one", "big"});
}
