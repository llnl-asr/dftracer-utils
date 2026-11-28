// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_READER_BYTE_STREAM_CASES_H
#define DFTRACER_UTILS_TESTS_TRACE_READER_BYTE_STREAM_CASES_H

#include <checkpoint_indexer_helpers.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/reader/internal/reader.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <dftracer/utils/trace/reader/internal/stream.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <dftracer/utils/trace/reader/internal/stream_type.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/reader/built_indexer.h>
#include <trace/reader/stream_helpers.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <random>

namespace byte_stream_test {

using dftracer::utils::dstd::Span;
using dftracer::utils::dstd::String;
using dftracer::utils::dstd::StringView;
using dftracer::utils::dstd::Vector;
using dftracer::utils::trace::reader::internal::RangeType;
using dftracer::utils::trace::reader::internal::Reader;
using dftracer::utils::trace::reader::internal::ReaderFactory;
using dftracer::utils::trace::reader::internal::StreamConfig;
using dftracer::utils::trace::reader::internal::StreamType;
using dftu_utils_test::valgrind_scale;
using dftu_utils_test::valgrind_threads;

struct Flavor {
    StreamType type;
    const char* stem;
    unsigned seed;
};

struct ByteRange {
    std::size_t from;
    std::size_t to;
};

inline dftracer::utils::dstd::Path create_variable_line_test_file(
    const Flavor& fx, dftracer::utils::dstd::PathView test_dir,
    std::size_t line_count, std::size_t min_line_size = 50,
    std::size_t max_line_size = 500) {
    const dftracer::utils::dstd::Path txt_file =
        test_dir / (String(fx.stem) + ".txt");
    const dftracer::utils::dstd::Path gz_file =
        test_dir / (String(fx.stem) + ".gz");

    dftu_utils_test::FileOut f(txt_file);
    if (!f.is_open()) {
        return {};
    }

    std::mt19937 rng(fx.seed);
    std::uniform_int_distribution<std::size_t> dist(min_line_size,
                                                    max_line_size);

    for (std::size_t i = 1; i <= line_count; ++i) {
        std::size_t line_size = dist(rng);

        dftu_utils_test::TextOut line;
        line << "{\"id\":" << i << ",\"name\":\"event_" << i
             << "\",\"data\":\"";

        std::size_t current_size = line.str().length();
        std::size_t padding_needed = (line_size > current_size + 10)
                                         ? (line_size - current_size - 10)
                                         : 0;

        for (std::size_t j = 0; j < padding_needed; ++j) {
            line << static_cast<char>('a' + (j % 26));
        }

        line << "\",\"ts\":" << (1000000 + i * 100) << "}";

        f << line.str() << "\n";
    }
    f.close();

    if (!dftu_utils_test::compress_file_to_gzip(txt_file, gz_file)) {
        return {};
    }

    dftracer::utils::dstd::fs::remove(txt_file).discard();
    return gz_file;
}

class IndexedFile {
   public:
    explicit IndexedFile(std::size_t env_lines) : env_(env_lines) {
        REQUIRE(env_.is_valid());
    }

    IndexedFile(const Flavor& fx, std::size_t line_count,
                std::size_t min_line_size, std::size_t max_line_size,
                double checkpoint_mb)
        : IndexedFile(line_count) {
        gz_file_ = create_variable_line_test_file(fx, env_.dir(), line_count,
                                                  min_line_size, max_line_size);
        build_index(checkpoint_mb);
    }

    void build_index(double checkpoint_mb) {
        REQUIRE(!gz_file_.empty());
        idx_file_ = env_.get_index_path(gz_file_);
        auto indexer = built_indexer_helpers::built_indexer(
            gz_file_, idx_file_, mb_to_b(checkpoint_mb));
    }

    dftu_utils_test::TestEnvironment& env() { return env_; }
    const dftracer::utils::dstd::Path& gz_file() const { return gz_file_; }
    const dftracer::utils::dstd::Path& idx_file() const { return idx_file_; }
    void set_gz_file(dftracer::utils::dstd::Path gz_file) {
        gz_file_ = std::move(gz_file);
    }

    dftracer::utils::dstd::SharedPtr<Reader> open_reader() const {
        auto reader =
            dftu_utils_test::ok(ReaderFactory::create(gz_file_, idx_file_));
        REQUIRE(reader != nullptr);
        return reader;
    }

    std::size_t max_bytes() const { return open_reader()->max_bytes(); }

   private:
    dftu_utils_test::TestEnvironment env_;
    dftracer::utils::dstd::Path gz_file_;
    dftracer::utils::dstd::Path idx_file_;
};

inline StreamConfig byte_range(StreamType type, std::size_t from,
                               std::size_t to) {
    return StreamConfig()
        .stream_type(type)
        .range_type(RangeType::ByteRange)
        .from(from)
        .to(to);
}

inline String read_stream(Reader& reader, const StreamConfig& config,
                          std::size_t read_chunk) {
    auto stream = dftu_utils_test::ok(reader.stream(config));
    REQUIRE(stream != nullptr);
    return stream_helpers::read_to_end(*stream, read_chunk);
}

inline Vector<ByteRange> chunk_ranges(std::size_t max_bytes,
                                      std::size_t chunk_count) {
    const std::size_t chunk_size = max_bytes / chunk_count;
    Vector<ByteRange> ranges;
    for (std::size_t i = 0; i < chunk_count; ++i) {
        ranges.push_back({i * chunk_size, (i == chunk_count - 1)
                                              ? max_bytes
                                              : (i + 1) * chunk_size});
    }
    return ranges;
}

inline Vector<String> lines_of(StringView text, bool skip_empty = true) {
    Vector<String> lines;
    dftu_utils_test::LineStream stream(text);
    String line;
    while (stream.next(line)) {
        if (!skip_empty || !line.empty()) {
            lines.push_back(line);
        }
    }
    return lines;
}

inline Vector<String> sorted_lines_of(StringView text, bool skip_empty = true) {
    Vector<String> lines = lines_of(text, skip_empty);
    std::sort(lines.begin(), lines.end());
    return lines;
}

inline Vector<String> lines_of_all(Span<const String> texts) {
    Vector<String> all_lines;
    for (const auto& text : texts) {
        for (auto& line : lines_of(text)) {
            all_lines.push_back(std::move(line));
        }
    }
    return all_lines;
}

inline std::size_t unique_line_count(Vector<String> lines) {
    std::sort(lines.begin(), lines.end());
    auto last = std::unique(lines.begin(), lines.end());
    return static_cast<std::size_t>(std::distance(lines.begin(), last));
}

struct ParallelRead {
    Vector<String> outputs;
    int errors = 0;
    int completed = 0;
};

inline ParallelRead read_parallel(const IndexedFile& file, StreamType type,
                                  Span<const ByteRange> ranges,
                                  std::size_t read_chunk) {
    ParallelRead result;
    result.outputs.resize(ranges.size());
    std::atomic<int> errors{0};
    std::atomic<int> completed{0};
    Vector<dftracer::utils::dstd::Thread> threads;

    for (std::size_t i = 0; i < ranges.size(); ++i) {
        threads.emplace_back([&, i]() {
            {
                auto reader = dftu_utils_test::ok(
                    ReaderFactory::create(file.gz_file(), file.idx_file()));
                if (!reader) {
                    errors++;
                    return;
                }
                auto stream = dftu_utils_test::ok(reader->stream(
                    byte_range(type, ranges[i].from, ranges[i].to)));
                if (!stream) {
                    errors++;
                    return;
                }
                result.outputs[i] =
                    stream_helpers::read_to_end(*stream, read_chunk);
                completed++;
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    result.errors = errors;
    result.completed = completed;
    return result;
}

inline void complete_file_read(const Flavor& fx) {
    IndexedFile file(fx, valgrind_scale(1000, 10), 50, 500, 0.5);
    auto reader = file.open_reader();
    REQUIRE(reader->is_valid());

    String result = read_stream(
        *reader, byte_range(fx.type, 0, reader->max_bytes()), 1024 * 1024);

    CHECK(!result.empty());

    std::size_t line_count = stream_helpers::newline_count(result);
    CHECK(line_count > 0);
    CHECK(line_count <= 1000);
}

inline void halves_do_not_overlap(const Flavor& fx) {
    IndexedFile file(fx, valgrind_scale(10000, 100), 100, 300, 1.0);
    auto reader = file.open_reader();

    std::size_t max_bytes = reader->max_bytes();
    std::size_t chunk_size = max_bytes / 2;

    String chunk1 =
        read_stream(*reader, byte_range(fx.type, 0, chunk_size), 1024 * 1024);
    String chunk2 = read_stream(
        *reader, byte_range(fx.type, chunk_size, max_bytes), 1024 * 1024);

    CHECK(!chunk1.empty());
    CHECK(!chunk2.empty());

    auto chunk1_last_newline = chunk1.rfind('\n');
    auto chunk2_first_newline = chunk2.find('\n');

    if (chunk1_last_newline != String::npos &&
        chunk2_first_newline != String::npos) {
        String last_line1 = chunk1.substr(chunk1_last_newline + 1);
        String first_line2 = chunk2.substr(0, chunk2_first_newline);

        CHECK(last_line1 != first_line2);
    }
}

inline void halves_equal_full_read(const Flavor& fx) {
    IndexedFile file(fx, valgrind_scale(5000, 50), 80, 250, 1.0);
    auto reader = file.open_reader();

    std::size_t max_bytes = reader->max_bytes();
    std::size_t mid_point = max_bytes / 2;
    constexpr std::size_t READ_CHUNK = 512 * 1024;

    String chunk1 =
        read_stream(*reader, byte_range(fx.type, 0, mid_point), READ_CHUNK);
    String chunk2 = read_stream(
        *reader, byte_range(fx.type, mid_point, max_bytes), READ_CHUNK);
    String full =
        read_stream(*reader, byte_range(fx.type, 0, max_bytes), READ_CHUNK);

    Vector<String> concat_lines = sorted_lines_of(chunk1 + chunk2, false);
    Vector<String> full_lines = sorted_lines_of(full, false);

    CHECK(concat_lines.size() == full_lines.size());

    if (concat_lines.size() == full_lines.size()) {
        CHECK(concat_lines == full_lines);
    }
}

inline void small_chunks_have_no_gaps(const Flavor& fx) {
    IndexedFile file(fx, valgrind_scale(3000, 30), 50, 500, 0.5);
    auto reader = file.open_reader();

    Vector<String> chunks;
    for (const ByteRange& range : chunk_ranges(reader->max_bytes(), 8)) {
        chunks.push_back(read_stream(
            *reader, byte_range(fx.type, range.from, range.to), 256 * 1024));
    }

    Vector<String> all_lines = lines_of_all(chunks);

    CHECK(unique_line_count(all_lines) == all_lines.size());

    CHECK(all_lines.size() > 0);
    CHECK(all_lines.size() <= 3000);
}

inline void parallel_chunks(const Flavor& fx) {
    IndexedFile file(fx, valgrind_scale(10000, 100), 100, 400, 2.0);

    const int thread_count = valgrind_threads(4);
    ParallelRead run =
        read_parallel(file, fx.type,
                      chunk_ranges(file.max_bytes(), thread_count), 512 * 1024);

    CHECK(run.errors == 0);

    for (const auto& chunk : run.outputs) {
        CHECK(!chunk.empty());
    }

    Vector<String> all_lines = lines_of_all(run.outputs);
    std::size_t unique_count = unique_line_count(all_lines);

    INFO("Total lines: ", all_lines.size());
    INFO("Unique lines: ", unique_count);

    CHECK(unique_count == all_lines.size());
}

inline void parallel_stress(const Flavor& fx) {
    IndexedFile file(fx, valgrind_scale(20000, 200), 80, 350, 4.0);

    const int thread_count = valgrind_threads(16);
    ParallelRead run =
        read_parallel(file, fx.type,
                      chunk_ranges(file.max_bytes(), thread_count), 256 * 1024);

    INFO("Completed threads: ", run.completed);
    INFO("Errors: ", run.errors);

    CHECK(run.errors == 0);
    CHECK(run.completed == thread_count);

    Vector<String> all_lines = lines_of_all(run.outputs);

    CHECK(unique_line_count(all_lines) == all_lines.size());
    CHECK(all_lines.size() > 0);
}

inline void boundary_4mb(const Flavor& fx, bool check_all_unique) {
    IndexedFile file(fx, valgrind_scale(10000, 100), 450, 550, 2.0);
    auto reader = file.open_reader();

    std::size_t max_bytes = reader->max_bytes();
    std::size_t boundary = (max_bytes > 4194304) ? 4194304 : max_bytes / 2;

    if (max_bytes > boundary) {
        constexpr std::size_t READ_CHUNK = 512 * 1024;
        String chunk1 =
            read_stream(*reader, byte_range(fx.type, 0, boundary), READ_CHUNK);
        String chunk2 = read_stream(
            *reader, byte_range(fx.type, boundary, max_bytes), READ_CHUNK);

        CHECK(!chunk1.empty());
        CHECK(!chunk2.empty());

        Vector<String> lines1 = lines_of(chunk1);
        Vector<String> lines2 = lines_of(chunk2);

        if (!lines1.empty() && !lines2.empty()) {
            CHECK(lines1.back() != lines2.front());
        }

        if (check_all_unique) {
            Vector<String> all_lines = lines1;
            all_lines.insert(all_lines.end(), lines2.begin(), lines2.end());
            CHECK(unique_line_count(all_lines) == all_lines.size());
        }
    }
}

inline void prime_boundary(const Flavor& fx) {
    IndexedFile file(fx, valgrind_scale(5000, 50), 230, 350, 1.0);
    auto reader = file.open_reader();

    std::size_t max_bytes = reader->max_bytes();
    std::size_t boundary = (max_bytes > 1299709) ? 1299709 : 10007;

    if (max_bytes > boundary) {
        constexpr std::size_t READ_CHUNK = 256 * 1024;

        auto stream1 = stream_helpers::open_stream(
            *reader, fx.type, RangeType::ByteRange, 0, boundary);
        auto stream2 = stream_helpers::open_stream(
            *reader, fx.type, RangeType::ByteRange, boundary, max_bytes);
        String chunk1 = stream_helpers::read_to_end(*stream1, READ_CHUNK);
        String chunk2 = stream_helpers::read_to_end(*stream2, READ_CHUNK);

        String full =
            read_stream(*reader, byte_range(fx.type, 0, max_bytes), READ_CHUNK);

        Vector<String> concat_sorted = sorted_lines_of(chunk1 + chunk2);
        Vector<String> full_sorted = sorted_lines_of(full);

        CHECK(concat_sorted.size() == full_sorted.size());
        CHECK(concat_sorted == full_sorted);
    }
}

inline void variable_worker_counts(const Flavor& fx) {
    IndexedFile file(fx, valgrind_scale(15000, 150), 90, 280, 3.0);
    auto reader = file.open_reader();

    std::size_t max_bytes = reader->max_bytes();

    Vector<String> reference_lines = sorted_lines_of(
        read_stream(*reader, byte_range(fx.type, 0, max_bytes), 512 * 1024));

    for (int raw_workers : {2, 4, 8, 16}) {
        int worker_count = valgrind_threads(raw_workers);

        ParallelRead run = read_parallel(
            file, fx.type, chunk_ranges(max_bytes, worker_count), 256 * 1024);

        Vector<String> worker_lines = lines_of_all(run.outputs);
        std::size_t unique_count = unique_line_count(worker_lines);
        std::sort(worker_lines.begin(), worker_lines.end());

        INFO("Workers: ", worker_count);
        INFO("Total lines: ", worker_lines.size());
        INFO("Unique lines: ", unique_count);

        CHECK(unique_count == worker_lines.size());
        CHECK(worker_lines.size() == reference_lines.size());
        CHECK(worker_lines == reference_lines);
    }
}

inline void buffer_sizes_match_reference(const Flavor& fx) {
    const std::size_t n_buf_lines = valgrind_scale(3000, 30);
    IndexedFile file(fx, n_buf_lines, 100, 300, 2.0);
    auto reference_reader = file.open_reader();

    std::size_t max_bytes = reference_reader->max_bytes();
    constexpr std::size_t READ_CHUNK = 512 * 1024;

    Vector<String> reference_lines = sorted_lines_of(read_stream(
        *reference_reader, byte_range(fx.type, 0, max_bytes).buffer_size(0),
        READ_CHUNK));

    CHECK(reference_lines.size() == n_buf_lines);

    Vector<std::size_t> buffer_sizes = {
        32 * 1024,        // 32KB (smaller than default 64KB)
        64 * 1024,        // 64KB (default)
        256 * 1024,       // 256KB
        1 * 1024 * 1024,  // 1MB
        4 * 1024 * 1024,  // 4MB (StreamConfig default)
        8 * 1024 * 1024   // 8MB (large)
    };

    for (std::size_t buf_size : buffer_sizes) {
        INFO("Testing buffer size: ", buf_size, " bytes");

        auto reader = file.open_reader();

        Vector<String> lines = sorted_lines_of(read_stream(
            *reader, byte_range(fx.type, 0, max_bytes).buffer_size(buf_size),
            READ_CHUNK));

        CHECK(lines.size() == reference_lines.size());
        CHECK(lines == reference_lines);
    }
}

inline void chunked_reads_with_buffer_sizes(const Flavor& fx) {
    const std::size_t n_chunk_lines = valgrind_scale(2000, 20);
    IndexedFile file(fx, n_chunk_lines, 80, 200, 1.5);

    std::size_t max_bytes = file.max_bytes();
    std::size_t mid_point = max_bytes / 2;

    Vector<std::size_t> buffer_sizes = {
        64 * 1024,        // 64KB
        512 * 1024,       // 512KB
        2 * 1024 * 1024,  // 2MB
        8 * 1024 * 1024   // 8MB
    };

    for (std::size_t buf_size : buffer_sizes) {
        INFO("Testing chunked read with buffer size: ", buf_size, " bytes");

        auto read_with_fresh_reader = [&](std::size_t from, std::size_t to) {
            auto reader = file.open_reader();
            return read_stream(
                *reader, byte_range(fx.type, from, to).buffer_size(buf_size),
                512 * 1024);
        };

        CHECK(!read_with_fresh_reader(0, mid_point).empty());
        CHECK(!read_with_fresh_reader(mid_point, max_bytes).empty());
        CHECK(lines_of(read_with_fresh_reader(0, max_bytes)).size() ==
              n_chunk_lines);
    }
}

}  // namespace byte_stream_test

#endif
