// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/fileio/chunk_writer.h>
#include <dftracer/utils/runtime/fs/fs.h>

namespace dftracer::utils::fileio {

ChunkWriter::ChunkWriter(ChunkWriterConfig config)
    : config_(std::move(config)) {}

ChunkWriter::~ChunkWriter() {
    if (open_) {
        DFTRACER_UTILS_LOG_WARN("ChunkWriter destroyed while open: {}",
                                config_.base_name);
    }
}

coro::CoroTask<dstd::Result<void>> ChunkWriter::open() {
    auto checking = runtime::fs::exists(config_.output_dir);
    auto checked = co_await std::move(checking);
    const bool found = co_await coro::or_fail(std::move(checked));
    if (!found) {
        auto creating = runtime::fs::create_directories(config_.output_dir);
        auto created = co_await std::move(creating);
        co_await coro::or_fail(std::move(created));
    }
    GzipWriterOptions opts;
    opts.member_size = config_.member_size_bytes;
    opts.level = config_.compression_level;
    opts.compress = config_.compress;
    opts.memory_budget = config_.memory_budget;
    opts.part_size = config_.chunk_size_bytes;
    opts.part_name = [this](std::size_t idx) {
        return config_.output_dir /
               dstd::fmt<"{}_chunk{}.pfw{}">(config_.base_name, idx,
                                             (config_.compress ? ".gz" : ""));
    };
    opts.on_part = [this](std::size_t part, dstd::PathView path,
                          std::uint64_t uc_bytes, std::uint64_t lines) {
        chunks_.push_back(ChunkInfo{
            .path = dstd::Path(path),
            .bytes_written = static_cast<std::size_t>(uc_bytes),
            .events_written = static_cast<std::size_t>(lines),
            .chunk_index = static_cast<int>(part),
        });
        if (config_.on_chunk_complete) {
            config_.on_chunk_complete(part, path,
                                      static_cast<std::size_t>(lines),
                                      static_cast<std::size_t>(uc_bytes));
        }
    };
    dstd::Path first_part = opts.part_name(0);
    auto opening = GzipLineWriter::open(std::move(first_part), std::move(opts));
    writer_.emplace(co_await std::move(opening).or_fail());
    open_ = true;
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Result<void>> ChunkWriter::write_line(
    dstd::ByteView line) {
    if (auto grown =
            dstd::grow(pending_, line.size() + 1, "chunk writer, lines");
        !grown)
        co_return grown;
    pending_.append(line.as<char>(), line.size());
    pending_.push_back('\n');
    total_events_++;
    if (pending_.size() >= config_.io_flush_bytes) {
        co_await writer_->append(pending_).or_fail();
        pending_.clear();
    }

    // Yield every 256 events to prevent stack overflow from synchronous
    // coroutine completion chains.
    if ((total_events_ & 0xff) == 0) {
        co_await coro::yield();
    }
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Result<void>> ChunkWriter::close() {
    if (!open_) co_return dstd::Result<void>{};
    if (!pending_.empty()) {
        co_await writer_->append(pending_).or_fail();
        pending_.clear();
    }
    auto closing = writer_->close();
    const WriteSummary summary = co_await std::move(closing).or_fail();
    open_ = false;
    total_bytes_ = static_cast<std::size_t>(summary.c_bytes);
    peak_bytes_ = summary.peak_bytes;
    writer_.reset();
    co_return dstd::Result<void>{};
}

coro::CoroTask<dstd::Error> ChunkWriter::abort(dstd::Error error) {
    if (!open_) co_return error;
    open_ = false;
    pending_.clear();
    auto aborting = writer_->abort(std::move(error));
    dstd::Error first = co_await std::move(aborting);
    writer_.reset();
    co_return first;
}

}  // namespace dftracer::utils::fileio
