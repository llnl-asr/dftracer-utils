// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <doctest/doctest.h>
#include <fileio/parallel/writer_support.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::coro;
using namespace dftracer::utils::fileio::parallel;

using writer_test::chunk;
using writer_test::footer;
using writer_test::header;
using writer_test::run_writes;
using writer_test::sv;
using writer_test::tmp_path;
using writer_test::Write;

namespace {

void cleanup(dstd::Span<const dstd::String> paths) {
    for (const auto& p : paths) std::remove(p.c_str());
}

}  // namespace

TEST_CASE("ShardedWriter - one shard per worker with header/footer placement") {
    dstd::String base = tmp_path("test_sharded_basic");
    dstd::Vector<dstd::String> expected = {dstd::fmt<"{}.shard_0">(base),
                                           dstd::fmt<"{}.shard_1">(base),
                                           dstd::fmt<"{}.shard_2">(base)};
    cleanup(expected);

    dstd::Vector<dstd::String> paths;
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
    dstd::String base = tmp_path("test_sharded_gz");
    dstd::Vector<dstd::String> expected = {dstd::fmt<"{}.shard_0.gz">(base),
                                           dstd::fmt<"{}.shard_1.gz">(base)};
    cleanup(expected);

    dstd::Vector<dstd::String> paths;
    const Write writes[] = {chunk(0, sv("X")), chunk(1, sv("Y"))};
    CHECK(run_writes(make_sharded_writer, base,
                     {.workers = 2, .gzip = true, .paths = &paths}, writes,
                     "sharded_gz") == 0);
    CHECK(paths == expected);
    for (const auto& p : expected) CHECK(dstd::fs::exists(p).value());
    cleanup(expected);
}

TEST_CASE("ShardedWriter - out-of-range worker_idx fails") {
    dstd::String base = tmp_path("test_sharded_oor");
    const dstd::String shard_files[] = {dstd::fmt<"{}.shard_0">(base)};
    cleanup(shard_files);

    Runtime runtime(2);
    auto task = [&]() -> CoroTask<int> {
        auto w = make_sharded_writer();
        auto open_result =
            co_await w->open(dstd::String(base), 1, false, nullptr);
        if (open_result != 0) co_return 1;
        auto rc = co_await w->write_chunk(5, sv("oops"));
        co_await w->close();
        co_return rc == 0 ? 99 : 0;
    };
    CHECK(dftu_utils_test::ok(runtime.submit(task(), "sharded_oor").get()) ==
          0);
    const dstd::String leftover[] = {dstd::fmt<"{}.shard_0">(base)};
    cleanup(leftover);
}
