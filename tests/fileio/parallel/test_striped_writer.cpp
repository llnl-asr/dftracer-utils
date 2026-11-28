// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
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

TEST_CASE("StripedWriter - header, chunks, footer land in single file") {
    dstd::Path path = tmp_path("test_striped_basic.txt");
    std::remove(path.c_str());

    const Write writes[] = {header(sv("HDR\n")), chunk(0, sv("worker0\n")),
                            chunk(1, sv("worker1\n")),
                            chunk(2, sv("worker2\n")), footer(sv("END\n"))};
    CHECK(run_writes(make_striped_writer, path, {.workers = 4}, writes,
                     "striped_basic") == 0);

    auto content = dftu_utils_test::read_text(path);
    // All bytes must be present regardless of interleave order.
    CHECK(content.size() ==
          dstd::String("HDR\nworker0\nworker1\nworker2\nEND\n").size());

    dstd::Set<dstd::String> lines;
    dstd::StringView rest = content;
    while (!rest.empty()) {
        const std::size_t eol = rest.find('\n');
        lines.insert(dstd::String(rest.substr(0, eol)));
        rest = eol == dstd::StringView::npos ? dstd::StringView{}
                                             : rest.substr(eol + 1);
    }
    CHECK(lines.count("HDR") == 1);
    CHECK(lines.count("worker0") == 1);
    CHECK(lines.count("worker1") == 1);
    CHECK(lines.count("worker2") == 1);
    CHECK(lines.count("END") == 1);

    dstd::fs::remove(path).discard();
}

TEST_CASE("StripedWriter - empty chunks are no-ops") {
    dstd::Path path = tmp_path("test_striped_empty.txt");
    std::remove(path.c_str());

    const Write writes[] = {chunk(0, dstd::ByteView()),
                            chunk(1, dstd::ByteView())};
    CHECK(run_writes(make_striped_writer, path, {.workers = 2}, writes,
                     "striped_empty") == 0);
    CHECK(dstd::fs::exists(path).value());
    CHECK(dstd::fs::file_size(path).value() == 0);
    dstd::fs::remove(path).discard();
}

TEST_CASE("StripedWriter - output_paths returns single entry") {
    dstd::Path path = tmp_path("test_striped_paths.txt");
    std::remove(path.c_str());

    Runtime runtime(2);
    dstd::Vector<dstd::Path> paths;
    auto task = [&]() -> CoroTask<int> {
        auto w = make_striped_writer();
        auto opening = w->open(dstd::Path(path), 4, false, nullptr);
        auto open_result = co_await opening;
        if (open_result != 0) co_return 1;
        paths = w->output_paths();
        co_await w->close();
        co_return 0;
    };
    CHECK(dftu_utils_test::ok(runtime.submit(task(), "striped_paths").get()) ==
          0);
    REQUIRE(paths.size() == 1);
    CHECK(paths[0] == path);
    dstd::fs::remove(path).discard();
}
