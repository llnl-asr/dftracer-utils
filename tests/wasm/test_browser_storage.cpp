// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/browser_storage.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <doctest/doctest.h>
#include <emscripten/proxying.h>
#include <emscripten/threading.h>
#include <fcntl.h>
#include <stdio.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>

// browser_storage.mjs runs one of these cases per page load.

using namespace dftracer::utils;
using dftu_utils_test::ok;

namespace {

const dstd::Path ROOT("/data");
constexpr int FOLDER_COUNT = 3;
constexpr int FILE_COUNT = 80;

// Once: a case with subcases starts again for each of them.
void mount() {
    static const auto mounted = dstd::mount_browser_storage(ROOT);
    if (!mounted) FAIL(mounted.error().message());
}

// The runner waits for these lines.
void say(dstd::StringView line) {
    printf("%.*s\n", static_cast<int>(line.size()), line.data());
    fflush(stdout);
}

[[noreturn]] void wait_for_stop() {
    for (;;) ::sleep(1);
}

void write(dstd::PathView path, dstd::StringView text) {
    ok(dstd::fs::write_file(path, text));
}

dstd::String read(dstd::PathView path) { return ok(dstd::fs::read_file(path)); }

dstd::String read(const dstd::File& file) {
    std::uint8_t bytes[64];
    const auto count = ok(file.read_at(0, bytes));
    return dstd::String(reinterpret_cast<const char*>(bytes), count);
}

dstd::File open(dstd::PathView path, dstd::Access access) {
    return ok(dstd::File::open(path, {.access = access}));
}

dstd::Path folder_file(dstd::PathView root, int folder, int file) {
    return root / dstd::fmt<"d{}">(folder) / dstd::fmt<"f{}">(file);
}

bool has(dstd::StringView text, dstd::StringView part) {
    return text.find(part) != dstd::StringView::npos;
}

}  // namespace

TEST_CASE("a mount refuses a wrong place and the main thread") {
    const auto error_of = [](dstd::PathView at) {
        const auto mounted = dstd::mount_browser_storage(at);
        return mounted ? dstd::String("mounted")
                       : dstd::String(mounted.error().message());
    };
    CHECK(has(error_of("/tmp"), "File exists"));
    CHECK(has(error_of("/tmp/data"), "Invalid argument"));
    CHECK(has(error_of("/missing/data"), "No such file"));
    bool is_mounted = true;
    REQUIRE(emscripten_proxy_sync(
        emscripten_proxy_get_system_queue(),
        emscripten_main_runtime_thread_id(),
        [](void* result) {
            *static_cast<bool*>(result) =
                dstd::mount_browser_storage("/data").has_value();
        },
        &is_mounted));
    CHECK_FALSE(is_mounted);
    mount();
    CHECK(has(error_of("/data"), "File exists"));
    CHECK(has(error_of("/other"), "another program holds the storage"));
}

TEST_CASE("names and open files follow a rename and a removal") {
    mount();
    const dstd::Path work = ROOT / "work";
    ok(dstd::fs::create_directories(work / "in"));
    REQUIRE(::chdir((work / "in").c_str()) == 0);
    CHECK(ok(dstd::fs::current_path()) == work / "in");
    write("near", "relative");
    CHECK(read(work / "in" / "near") == "relative");
    REQUIRE(::chdir("/") == 0);

    write(work / "a", "first");
    auto a = open(work / "a", dstd::Access::ReadWrite);
    SUBCASE("a file that is open moves") {
        ok(dstd::fs::rename(work / "a", work / "b"));
        CHECK(read(a) == "first");
        ok(a.write_all_at(0, dstd::StringView("FIRST")));
        ok(a.close());
        CHECK(read(work / "b") == "FIRST");
        CHECK_FALSE(ok(dstd::fs::exists(work / "a")));
    }
    SUBCASE("a file that is open loses its name") {
        CHECK(ok(dstd::fs::remove(work / "a")));
        CHECK(read(a) == "first");
        write(work / "a", "second");
        CHECK(read(a) == "first");
        CHECK(read(work / "a") == "second");
    }
    SUBCASE("a file that is open is replaced") {
        write(work / "new", "second");
        ok(dstd::fs::rename(work / "new", work / "a"));
        CHECK(read(a) == "first");
        CHECK(read(work / "a") == "second");
    }
    SUBCASE("a folder moves with an open file and an empty target") {
        ok(dstd::fs::create_directories(work / "from" / "deep"));
        ok(dstd::fs::create_directories(work / "to"));
        write(work / "from" / "deep" / "x", "deep");
        auto x = open(work / "from" / "deep" / "x", dstd::Access::ReadWrite);
        ok(dstd::fs::rename(work / "from", work / "to"));
        ok(x.write_all_at(0, dstd::StringView("DEEP")));
        ok(x.close());
        CHECK(read(work / "to" / "deep" / "x") == "DEEP");
        CHECK_FALSE(ok(dstd::fs::exists(work / "from")));
        write(work / "to" / "deep" / "y", "later");
        CHECK(read(work / "to" / "deep" / "y") == "later");
        CHECK_FALSE(dstd::fs::rename(work / "a", work / "to").has_value());
    }
    SUBCASE("a folder takes no name that is a dot") {
        ok(dstd::fs::create_directories(work / "from"));
        ok(dstd::fs::create_directories(work / "to"));
        CHECK_FALSE(dstd::fs::rename(work / "from", work / "to/.").has_value());
        ok(dstd::fs::rename(work / "from", work / "to"));
    }
    SUBCASE("nothing moves into a folder that is gone") {
        ok(dstd::fs::create_directories(work / "gone"));
        const auto gone = ok(dstd::Dir::open(work / "gone"));
        const auto dir = ok(dstd::Dir::open(work));
        ok(dstd::fs::rename(work / "in", work / "gone"));
        CHECK_FALSE(dir.rename("a", gone, "a").has_value());
        CHECK_FALSE(dir.rename_no_replace("a", gone, "a").has_value());
        CHECK(read(work / "a") == "first");
    }
    ok(a.close());
    ok(dstd::fs::remove_all(work));
}

TEST_CASE("a rename blocks no lookup and no removal") {
    mount();
    dstd::Path base("/tmp");
    SUBCASE("in memory") {}
    SUBCASE("in the storage") { base = ROOT; }
    const dstd::Path up = base / "race";
    ok(dstd::fs::create_directories(up / "in"));
    write(up / "in" / "x", "x");
    write(up / "in" / "stays", "x");
    const auto dir = ok(dstd::Dir::open(up));
    std::atomic<bool> is_done = false;
    std::atomic<bool> is_removed = false;
    std::atomic<bool> is_lost = false;
    std::atomic<int> ready_count = 0;
    dstd::Thread removes([&] {
        ++ready_count;
        while (!is_done) {
            if (dstd::fs::remove(up / "in").has_value()) is_removed = true;
        }
    });
    dstd::Thread unlinks([&] {
        ++ready_count;
        while (!is_done) {
            if (dir.unlink("in").has_value()) is_removed = true;
        }
    });
    dstd::Thread looks([&] {
        ++ready_count;
        while (!is_done) {
            if (!dstd::fs::exists(up / "in" / "stays").value_or(false))
                is_lost = true;
        }
    });
    const dstd::Path top("/x");
    write(top, "x");
    while (ready_count < 3) ::usleep(100);
    for (int i = 0; i < 300; ++i) {
        ok(dstd::fs::rename(up / "in" / "x", up / "x"));
        ok(dstd::fs::rename(up / "x", up / "in" / "x"));
        ok(dstd::fs::rename(up / "in" / "x", up / "in" / "y"));
        ok(dstd::fs::rename(up / "in" / "y", up / "in" / "x"));
        // The storage is another file system than the root.
        const bool is_moved = dstd::fs::rename(base / "none", top).has_value();
        CHECK_FALSE(is_moved);
    }
    is_done = true;
    looks.join();
    removes.join();
    unlinks.join();
    CHECK_FALSE(is_removed);
    CHECK_FALSE(is_lost);
    ok(dstd::fs::remove_all(up));
}

TEST_CASE("a folder that a rename replaces takes no new file") {
    mount();
    const dstd::Path from = ROOT / "from";
    const dstd::Path to = ROOT / "to";
    int created_count = 0;
    for (int i = 0; i < 60; ++i) {
        ok(dstd::fs::create_directories(from));
        ok(dstd::fs::create_directories(to));
        write(from / "x", "moved");
        const int dir = ::open(to.c_str(), O_RDONLY | O_DIRECTORY);
        REQUIRE(dir >= 0);
        bool is_created = false;
        std::atomic<bool> is_ready = false;
        // First the rename waits for the other thread, later the other way.
        const int lead_us = (30 - i) * 100;
        dstd::Thread other([&] {
            is_ready = true;
            if (lead_us < 0) ::usleep(static_cast<useconds_t>(-lead_us));
            const int file =
                ::openat(dir, "x", O_WRONLY | O_CREAT | O_EXCL, 0644);
            is_created = file >= 0;
            if (is_created) ::close(file);
        });
        while (!is_ready) {
        }
        if (lead_us > 0) ::usleep(static_cast<useconds_t>(lead_us));
        const bool is_moved = dstd::fs::rename(from, to).has_value();
        other.join();
        created_count += is_created;
        ::close(dir);
        CHECK(is_moved != is_created);
        CHECK(read(to / "x") == (is_created ? "" : "moved"));
        ok(dstd::fs::remove_all(from));
        ok(dstd::fs::remove_all(to));
    }
    // Both threads were first at least once.
    CHECK(created_count > 0);
    CHECK(created_count < 60);
}

// The runner lets no file move to the folder of removed files.
TEST_CASE("a replace that fails leaves both files") {
    mount();
    write(ROOT / "target", "old");
    write(ROOT / "source", "source");
    const auto file = open(ROOT / "target", dstd::Access::ReadWrite);
    CHECK_FALSE(dstd::fs::rename(ROOT / "source", ROOT / "target").has_value());
    CHECK(ok(file.write_at(0, dstd::StringView("new"))) == 3);
}

TEST_CASE("both files are still there") {
    mount();
    CHECK(read(ROOT / "target") == "new");
    CHECK(read(ROOT / "source") == "source");
    ok(dstd::fs::remove(ROOT / "target"));
    ok(dstd::fs::remove(ROOT / "source"));
}

TEST_CASE("write") {
    mount();
    ok(dstd::fs::create_directories(ROOT / "kept"));
    write(ROOT / "kept" / "a", "kept text");
    write(ROOT / "kept" / "cut", "a long text");
    ok(dstd::fs::resize_file(ROOT / "kept" / "cut", 6));
    const dstd::Path trace = ROOT / "kept" / "t.pfw.gz";
    {
        dftu_utils_test::TestEnvironment env(500);
        ok(dstd::fs::copy_file(env.create_dft_test_gzip_file(500), trace,
                               dstd::fs::CopyMode::FailIfExists));
    }
    auto indexer = ok(trace::index::Indexer::open({dstd::String(trace.str())}));
    CHECK(ok(indexer.build()).indexed == 1);
    dstd::String times;
    for (const char* name : {"a", "cut", "t.pfw.gz"})
        dstd::fmt_append<"{}\n">(times,
                                 ok(dstd::fs::mtime_ns(ROOT / "kept" / name)));
    write(ROOT / "kept" / "times", times);
}

TEST_CASE("read") {
    mount();
    CHECK(read(ROOT / "kept" / "a") == "kept text");
    CHECK(read(ROOT / "kept" / "cut") == "a long");
    dstd::String times;
    for (const char* name : {"a", "cut", "t.pfw.gz"})
        dstd::fmt_append<"{}\n">(times,
                                 ok(dstd::fs::mtime_ns(ROOT / "kept" / name)));
    CHECK(read(ROOT / "kept" / "times") == times);
    const dstd::Path trace = ROOT / "kept" / "t.pfw.gz";
    auto indexer = ok(trace::index::Indexer::open({dstd::String(trace.str())}));
    CHECK(ok(indexer.status()).needs_work.empty());
    CHECK(ok(indexer.build()).indexed == 0);
}

TEST_CASE("remove a file that stays open") {
    mount();
    write(ROOT / "gone", "gone");
    const auto file = open(ROOT / "gone", dstd::Access::Read);
    CHECK(ok(dstd::fs::remove(ROOT / "gone")));
    say("@removed");
    wait_for_stop();
}

TEST_CASE("move a folder") {
    mount();
    for (int d = 0; d < FOLDER_COUNT; ++d) {
        ok(dstd::fs::create_directories(ROOT / "from" / dstd::fmt<"d{}">(d)));
        for (int f = 0; f < FILE_COUNT; ++f)
            write(folder_file(ROOT / "from", d, f), dstd::fmt<"{}/{}">(d, f));
    }
    say("@moving");
    ok(dstd::fs::rename(ROOT / "from", ROOT / "to"));
    wait_for_stop();
}

TEST_CASE("the folder is whole at one place") {
    mount();
    const bool is_moved = ok(dstd::fs::exists(ROOT / "to"));
    CHECK(ok(dstd::fs::exists(ROOT / "from")) != is_moved);
    const dstd::Path at = ROOT / (is_moved ? "to" : "from");
    for (int d = 0; d < FOLDER_COUNT; ++d) {
        for (int f = 0; f < FILE_COUNT; ++f)
            CHECK(read(folder_file(at, d, f)) == dstd::fmt<"{}/{}">(d, f));
    }
    // The root, the folders and the files, and nothing else.
    CHECK(ok(dstd::fs::remove_all(at)) ==
          1 + FOLDER_COUNT + FOLDER_COUNT * FILE_COUNT);
}

TEST_CASE("replace a file that is open") {
    mount();
    write(ROOT / "head", "0 0 0 0");
    say("@replacing");
    for (int i = 1;; ++i) {
        const auto reader = open(ROOT / "head", dstd::Access::Read);
        write(ROOT / "head.new", dstd::fmt<"{} {} {} {}">(i, i, i, i));
        ok(dstd::fs::rename(ROOT / "head.new", ROOT / "head"));
    }
}

TEST_CASE("the replaced file is whole") {
    mount();
    const dstd::String text = read(ROOT / "head");
    const dstd::String one = text.substr(0, text.find(' '));
    CHECK_FALSE(one.empty());
    CHECK(text == dstd::fmt<"{} {} {} {}">(one, one, one, one));
}

TEST_CASE("hold the storage") {
    say("@mounting");
    mount();
    say("@held");
    wait_for_stop();
}

TEST_CASE("a storage that another tab holds is refused") {
    const auto mounted = dstd::mount_browser_storage(ROOT);
    REQUIRE_FALSE(mounted.has_value());
    CHECK(has(mounted.error().message(), "another program holds the storage"));
}
