// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/fileio/parallel/merge.h>
#include <dftracer/utils/fileio/parallel/output_file.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <fileio/parallel/writer_support.h>
#include <small_files.h>
#include <sys/stat.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <unix_process.h>
#ifndef _WIN32
#include <dftracer/utils/dstd/scoped_fd.h>
#endif

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::coro;
using namespace dftracer::utils::fileio::parallel;

using writer_test::chunk;
using writer_test::footer;
using writer_test::header;
using writer_test::long_text;
using writer_test::run_writes;
using writer_test::ShortWrites;
using writer_test::sv;
using writer_test::tmp_path;
using writer_test::Write;

namespace {

void cleanup(dstd::Span<const dstd::Path> paths) {
    for (const auto& p : paths) std::remove(p.c_str());
}

#ifndef _WIN32
dstd::String read_pipe(const dstd::ScopedFd& reader) {
    char text[64];
    const ssize_t got = ::read(reader.get(), text, sizeof(text));
    return got < 0 ? dstd::String()
                   : dstd::String(text, static_cast<std::size_t>(got));
}
#endif

}  // namespace

TEST_CASE("ShardedWriter - one shard per worker with header/footer placement") {
    dstd::Path base = tmp_path("test_sharded_basic");
    dstd::Vector<dstd::Path> expected = {
        dftu_utils_test::with_suffix(base, ".shard_0"),
        dftu_utils_test::with_suffix(base, ".shard_1"),
        dftu_utils_test::with_suffix(base, ".shard_2")};
    cleanup(expected);

    dstd::Vector<dstd::Path> paths;
    const Write writes[] = {header(sv("HDR\n")), chunk(0, sv("A\n")),
                            chunk(1, sv("B\n")), chunk(2, sv("C\n")),
                            footer(sv("END\n"))};
    CHECK(run_writes(make_sharded_writer, base, {.workers = 3, .paths = &paths},
                     writes, "sharded_basic") == 0);

    REQUIRE(paths.size() == 3);
    CHECK(paths == expected);

    CHECK(dftu_utils_test::read_text(paths[0]) ==
          "HDR\nA\n");  // header + worker 0
    CHECK(dftu_utils_test::read_text(paths[1]) == "B\n");
    CHECK(dftu_utils_test::read_text(paths[2]) ==
          "C\nEND\n");  // worker 2 + footer

    cleanup(expected);
}

TEST_CASE("ShardedWriter - gzip_extension appends .gz to shard names") {
    dstd::Path base = tmp_path("test_sharded_gz");
    dstd::Vector<dstd::Path> expected = {
        dftu_utils_test::with_suffix(base, ".shard_0.gz"),
        dftu_utils_test::with_suffix(base, ".shard_1.gz")};
    cleanup(expected);

    dstd::Vector<dstd::Path> paths;
    const Write writes[] = {chunk(0, sv("X")), chunk(1, sv("Y"))};
    CHECK(run_writes(make_sharded_writer, base,
                     {.workers = 2, .gzip = true, .paths = &paths}, writes,
                     "sharded_gz") == 0);
    CHECK(paths == expected);
    for (const auto& p : expected) CHECK(dstd::fs::exists(p).value());
    cleanup(expected);
}

TEST_CASE("ShardedWriter - out-of-range worker_idx fails") {
    dstd::Path base = tmp_path("test_sharded_oor");
    const dstd::Path shard_files[] = {
        dftu_utils_test::with_suffix(base, ".shard_0")};
    cleanup(shard_files);

    Runtime runtime(2);
    auto task = [&]() -> CoroTask<int> {
        auto w = make_sharded_writer();
        auto opening = w->open(dstd::Path(base), 1, false, nullptr);
        auto open_result = co_await opening;
        if (open_result != 0) co_return 1;
        auto rc = co_await w->write_chunk(5, sv("oops"));
        co_await w->close();
        co_return rc == 0 ? 99 : 0;
    };
    CHECK(dftu_utils_test::ok(runtime.submit(task(), "sharded_oor").get()) ==
          0);
    const dstd::Path leftover[] = {
        dftu_utils_test::with_suffix(base, ".shard_0")};
    cleanup(leftover);
}

TEST_CASE("ShardedWriter - a chunk that fits in part is an error") {
    dstd::Path base = tmp_path("test_sharded_short");
    const Write writes[] = {chunk(0, sv("0123456789"))};
    {
        const dftu_utils_test::SmallFiles guard(4);
        CHECK(run_writes(make_sharded_writer, base, {}, writes,
                         "sharded_short") == 2);
    }
    const dstd::Path shards[] = {
        dftu_utils_test::with_suffix(base, ".shard_0")};
    CHECK(dftu_utils_test::read_text(shards[0]) ==
          (dftu_utils_test::WRITES_UP_TO_LIMIT ? "0123" : ""));
    cleanup(shards);
}

TEST_CASE("ShardedWriter - every byte of short and interrupted writes lands") {
    const dstd::Path base = tmp_path("test_sharded_shorts");
    const dstd::String head = long_text(1500);
    const dstd::String text = long_text(10 * ShortWrites::MOST + 1);
    const Write writes[] = {header(sv(head)), chunk(0, sv(text)),
                            chunk(1, sv(text)), footer(sv(head))};
    dstd::Vector<dstd::Path> paths;
    REQUIRE(run_writes(make_sharded_writer, base,
                       {.workers = 2, .is_short = true, .paths = &paths},
                       writes, "sharded_shorts") == 0);
    CHECK(ShortWrites::cut > 20);
    CHECK(ShortWrites::interrupted > 20);
    REQUIRE(paths.size() == 2);
    CHECK((dftu_utils_test::read_text(paths[0]) == head + text));
    CHECK((dftu_utils_test::read_text(paths[1]) == text + head));

    Runtime runtime(ShortWrites::config());
    CHECK(dftu_utils_test::ok(
              runtime.submit(merge_shards(base.c_str(), paths)).get()) == 0);
    CHECK(ShortWrites::cut > 20);
    CHECK(ShortWrites::interrupted > 20);
    CHECK((dftu_utils_test::read_text(base) == head + text + text + head));
    std::remove(base.c_str());
}

TEST_CASE("merge_shards - joins the shards in order") {
    dstd::Path base = tmp_path("test_merge");
    const Write writes[] = {chunk(0, sv("one")), chunk(1, sv("two")),
                            chunk(2, sv("three"))};
    dstd::Vector<dstd::Path> paths;
    REQUIRE(run_writes(make_sharded_writer, base,
                       {.workers = 3, .paths = &paths}, writes, "merge") == 0);
    const auto merge = [&] {
        Runtime rt(2);
        return dftu_utils_test::ok(
            rt.submit(merge_shards(base.c_str(), paths)).get());
    };
    SUBCASE("all bytes fit") {
        CHECK(merge() == 0);
        CHECK(dftu_utils_test::read_text(base) == "onetwothree");
    }
    SUBCASE("a target that takes a part is an error") {
        const dftu_utils_test::SmallFiles guard(8);
        CHECK(merge() != 0);
    }
    cleanup(paths);
    std::remove(base.c_str());
}

#ifndef _WIN32
TEST_CASE("shards and a merge can go to a pipe") {
    const dstd::Path base = tmp_path("test_pipe");
    const auto shard = dftu_utils_test::with_suffix(base, ".shard_0");
    const auto pipe = dftu_utils_test::with_suffix(base, ".pipe");
    REQUIRE(::mkfifo(pipe.c_str(), 0600) == 0);
    // The open for writing does not wait while this end is there.
    const dstd::ScopedFd reader(::open(pipe.c_str(), O_RDWR | O_NONBLOCK));
    REQUIRE(reader.valid());
    SUBCASE("a shard") {
        if (!dftu_utils_test::has_symlink(pipe, shard)) return;
        const Write writes[] = {header(sv("HDR")), chunk(0, sv("one")),
                                footer(sv("END"))};
        CHECK(run_writes(make_sharded_writer, base, {.workers = 1}, writes,
                         "pipe") == 0);
        CHECK(read_pipe(reader) == "HDRoneEND");
    }
    SUBCASE("a merge") {
        REQUIRE(dstd::fs::write_file(shard, "one"));
        const auto second = dftu_utils_test::with_suffix(base, ".shard_1");
        REQUIRE(dstd::fs::write_file(second, "two"));
        Runtime rt(2);
        CHECK(
            dftu_utils_test::ok(
                rt.submit(merge_shards(pipe.c_str(), {shard, second})).get()) ==
            0);
        CHECK(read_pipe(reader) == "onetwo");
    }
    dstd::fs::remove(shard).discard();
    dstd::fs::remove(pipe).discard();
}

TEST_CASE("merge_shards - reads a shard that is a pipe") {
    const dftu_utils_test::ScopedTestDir dir("merge_pipe");
    const dstd::Path pipe = dir.path() / "pipe";
    const dstd::Path target = dir.path() / "whole";
    REQUIRE(::mkfifo(pipe.c_str(), 0600) == 0);
    ssize_t written = -1;
    dstd::Thread writer([&] {
        // Fails until the merge has the other end open.
        for (int tries = 0; tries < 10000; ++tries) {
            const dstd::ScopedFd end(
                ::open(pipe.c_str(), O_WRONLY | O_NONBLOCK));
            if (end.valid()) {
                written = ::write(end.get(), "piped", 5);
                return;
            }
            ::usleep(1000);
        }
    });
    Runtime rt(2);
    const int merged = dftu_utils_test::ok(
        rt.submit(merge_shards(target.c_str(), {pipe})).get());
    writer.join();
    CHECK(merged == 0);
    CHECK(written == 5);
    CHECK(dftu_utils_test::ok(dstd::fs::read_file(target)) == "piped");
}
#endif

TEST_CASE("cleanup keeps a file with the same inode on another device") {
    const dftu_utils_test::ScopedTestDir dir("output_file_device");
    const dstd::Path path = dir.path() / "out";
    REQUIRE(dstd::fs::write_file(path.view(), "keep").has_value());
    const auto file = dstd::File::open(path, {});
    REQUIRE(file.has_value());
    auto recorded = make_output_file(path, file->native_handle());
    ++recorded.stat.id.dev;
    remove_partial_output(recorded);
    CHECK(dstd::fs::exists(path.view()).value());
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("a failed close of a shard or of the merged file is an error") {
    using dftu_utils_test::FileCall;
    using dftu_utils_test::FileFault;
    const Write writes[] = {chunk(0, sv("one")), chunk(1, sv("two"))};
    writer_test::check_closes(make_sharded_writer, {.workers = 2}, writes);

    for (const FileFault fault : {FileFault::Interrupted, FileFault::Failed}) {
        CAPTURE(static_cast<int>(fault));
        const dftu_utils_test::ScopedTestDir dir("merge_close");
        const dstd::Vector<dstd::Path> shards{dstd::Path(dir.file("shard"))};
        REQUIRE(dstd::fs::write_file(shards[0], "one").has_value());
        Runtime runtime(ShortWrites::config());
        // The first close is the one of the shard.
        dftu_utils_test::PlannedFault close(FileCall::Close, fault, 1);
        const int merged = dftu_utils_test::ok(
            runtime.submit(merge_shards(dstd::Path(dir.file("out")), shards))
                .get());
        CHECK(close.was_taken());
        CHECK((merged == 0) == (fault == FileFault::Interrupted));
    }
}
#endif
