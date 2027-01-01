// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/parallel/merge.h>
#include <dftracer/utils/fileio/parallel/write_fully.h>
#include <dftracer/utils/runtime/io/io.h>

#include <utility>

namespace dftracer::utils::fileio::parallel {

namespace {

constexpr std::size_t COPY_BUFFER_BYTES = 256 * 1024;

coro::CoroTask<int> stream_shard_to_fd(int out_fd, dstd::CStringView shard,
                                       dstd::Path* failed_shard) {
    const auto input_error = [&](std::int64_t rc) {
        if (failed_shard) *failed_shard = dstd::Path(shard);
        return static_cast<int>(rc);
    };
    auto opening = ::dftracer::utils::runtime::io::open(shard);
    auto opened = co_await opening;
    if (!opened) {
        DFTRACER_UTILS_LOG_ERROR("merge_shards: failed to open shard: {}",
                                 shard);
        co_return input_error(-opened.error());
    }
    dstd::File in = std::move(*opened);
    dstd::Vector<char> buf(COPY_BUFFER_BYTES);
    while (true) {
        auto n = co_await ::dftracer::utils::runtime::io::read(
            in.native_handle(), buf.data(), buf.size());
        if (n == 0) break;
        if (n < 0) {
            DFTRACER_UTILS_LOG_ERROR("merge_shards: read failed on {}", shard);
            co_return input_error(n);
        }
        const dstd::ByteView chunk(buf.data(), static_cast<std::size_t>(n));
        const int rc = co_await write_fully(out_fd, chunk);
        if (rc != 0) {
            DFTRACER_UTILS_LOG_ERROR(
                "merge_shards: write failed while draining {}", shard);
            co_return rc;
        }
    }
    const int closed = co_await ::dftracer::utils::runtime::io::close_file(in);
    co_return closed < 0 ? input_error(closed) : 0;
}

}  // namespace

coro::CoroTask<int> merge_shards(dstd::CStringView target,
                                 dstd::Vector<dstd::Path> shards,
                                 dstd::Path* failed_shard, OutputFile* merged) {
    if (shards.empty()) co_return 0;

    auto opening = ::dftracer::utils::runtime::io::open(
        target,
        {.access = dstd::Access::Write, .creation = dstd::Creation::AlwaysNew});
    auto opened = co_await opening;
    if (!opened) {
        DFTRACER_UTILS_LOG_ERROR("merge_shards: failed to open target: {}",
                                 target);
        co_return -opened.error();
    }

    dstd::File out = std::move(*opened);
    auto file = make_output_file(dstd::Path(target), out.native_handle());
    bool is_whole = false;
    const auto drop_partial = dstd::defer([&] {
        if (!is_whole) remove_partial_output(file);
    });
    int rc = 0;
    for (const auto& shard : shards) {
        auto copying =
            stream_shard_to_fd(out.native_handle(), shard, failed_shard);
        rc = co_await copying;
        if (rc != 0) break;
    }
    const int closed = co_await ::dftracer::utils::runtime::io::close_file(out);
    if (rc == 0 && closed < 0) rc = closed;
    if (rc != 0) co_return rc;
    is_whole = true;

    for (const auto& shard : shards) {
        dstd::fs::remove(shard).discard();
    }
    if (merged) *merged = std::move(file);
    co_return 0;
}

}  // namespace dftracer::utils::fileio::parallel
