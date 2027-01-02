// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <checkpoint_indexer_helpers.h>
#include <dataframe/cap_guard.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/gzip_member_reader.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/io/backend.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/cap_room.h>
#include <dftracer/utils/trace/index/gzip/gzip_indexer.h>
#include <dftracer/utils/trace/reader/internal/gzip_reader.h>
#include <dftracer/utils/trace/reader/internal/inflater.h>
#include <dftracer/utils/trace/reader/internal/member_decode_cache.h>
#include <dftracer/utils/trace/reader/internal/stream_config.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>

using namespace dftracer::utils;
using gzip_member_helpers::hex_lines;
using trace::reader::internal::RangeType;
using trace::reader::internal::StreamConfig;
using trace::reader::internal::StreamType;

namespace {

constexpr std::uint64_t CKPT = 128u << 10;
constexpr std::size_t LINES_BYTES = 512u << 10;
constexpr std::size_t LONG_LINE_BYTES = 6u << 20;

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint64_t> g_large_requests{0};

bool note_large(std::size_t bytes, bool) noexcept {
    if (bytes > trace::index::UNASKED_BYTES) ++g_large_requests;
    return true;
}
#endif

// Fails the pread number `fail_at` with EIO and runs every other operation.
struct Fault {
    int fail_at = 0;
    int preads = 0;
};

class FaultBackend final : public runtime::io::IoBackend {
   public:
    explicit FaultBackend(Fault& fault) : fault_(fault) {}
    dstd::Result<void> start() override { return {}; }
    void stop() override {}
    void submit(runtime::io::IoOp& op) override {
        const bool fails = op.kind == runtime::io::IoOpKind::Pread &&
                           fault_.preads++ == fault_.fail_at;
        op.result = fails ? -EIO : runtime::io::run_blocking(op);
        op.complete(op);
    }
    std::size_t poll(int) override { return 0; }
    dstd::String name() const override { return "fault"; }

   private:
    Fault& fault_;
};

dstd::UniquePtr<runtime::io::IoBackend> make_fault(void* context) {
    return dstd::make_unique<FaultBackend>(*static_cast<Fault*>(context));
}

struct IndexedFile {
    dstd::TempDir dir = dftu_utils_test::make_temp_dir("dftu_read_errors_");
    dstd::SharedPtr<trace::index::gzip::GzipIndexer> indexer;

    explicit IndexedFile(dstd::Span<const std::uint8_t> bytes) {
        const dstd::Path gz = dir.path() / "t.gz";
        REQUIRE(dstd::fs::write_file(
                    gz, dstd::StringView(
                            reinterpret_cast<const char*>(bytes.data()),
                            bytes.size()))
                    .has_value());
        indexer = dstd::make_shared<trace::index::gzip::GzipIndexer>(
            gz, dir.path() / "idx", CKPT, true);
        dftu_utils_test::run_coro([&](coro::Scope&) -> coro::CoroTask<void> {
            co_await dftu_utils_test::build_indexer_async(*indexer);
        });
    }

    dstd::Result<dstd::String> read(const StreamConfig& config, Fault& fault) {
        Runtime rt(ExecutorConfig{.thread_count = 1,
                                  .io_backend_factory = &make_fault,
                                  .io_backend_context = &fault});
        trace::reader::internal::GzipReader reader(indexer);
        auto stream = dftu_utils_test::ok(reader.stream(config));
        dstd::String text;
        dstd::Result<void> ended;
        auto body = [&]() -> coro::CoroTask<void> {
            dstd::Vector<char> buffer(1u << 20);
            while (true) {
                const auto n =
                    co_await stream->read_async(buffer.data(), buffer.size());
                if (!n.has_value()) {
                    ended = n.error();
                    co_return;
                }
                if (*n == 0) co_return;
                text.append(buffer.data(), *n);
            }
        };
        dftu_utils_test::ok(rt.block_on(body()));
        if (!ended.has_value()) return ended.error();
        return text;
    }

    // Runs `call` twice on one reader, for each read of the file that the first
    // call can fail at. The second one gives `want`.
    template <class Call>
    void check_each_repeated_read(dstd::StringView want, Call call) {
        int failed = 0;
        for (bool is_past_last = false; !is_past_last; ++failed) {
            CAPTURE(failed);
            Fault fault{.fail_at = failed};
            Runtime rt(ExecutorConfig{.thread_count = 1,
                                      .io_backend_factory = &make_fault,
                                      .io_backend_context = &fault});
            trace::reader::internal::GzipReader reader(indexer);
            dstd::Result<dstd::String> first;
            dstd::Result<dstd::String> second;
            auto body = [&]() -> coro::CoroTask<void> {
                auto one = call(reader);
                first = co_await one;
                is_past_last = fault.preads <= failed;
                fault.fail_at = -1;
                auto two = call(reader);
                second = co_await two;
            };
            dftu_utils_test::ok(rt.block_on(body()));
            CHECK(first.has_value() == is_past_last);
            CHECK((dftu_utils_test::ok(second) == want));
        }
        CHECK(failed > 1);
    }

    // Whichever read of the stream fails, the stream ends with that error.
    void check_each_failed_read(const StreamConfig& config,
                                dstd::StringView want) {
        int failed = 0;
        for (;; ++failed) {
            CAPTURE(failed);
            Fault fault{.fail_at = failed};
            const auto text = read(config, fault);
            if (fault.preads <= failed) {
                CHECK(dftu_utils_test::ok(text) == want);
                break;
            }
            CHECK_FALSE(text.has_value());
            if (text.has_value()) continue;
            const dstd::String message(text.error().message());
            CAPTURE(message);
            CHECK(message.find("Input/output error") != dstd::String::npos);
        }
        CHECK(failed > 0);
    }
};

// A line longer than several reads of the file, between short ones.
dstd::String long_line_text() {
    dstd::String line = hex_lines(LONG_LINE_BYTES, 5);
    for (char& c : line)
        if (c == '\n') c = ' ';
    line += '\n';
    return hex_lines(LINES_BYTES, 1) + line + hex_lines(LINES_BYTES, 2);
}

// One gzip member for each text.
dstd::Vector<std::uint8_t> members_of(dstd::Span<const dstd::String> texts) {
    dstd::Vector<std::uint8_t> bytes;
    for (const dstd::String& text : texts) {
        const auto member = gzip_member_helpers::gzip_member(text);
        bytes.insert(bytes.end(), member.begin(), member.end());
    }
    return bytes;
}

StreamConfig bytes_of(StreamType type, std::size_t from, std::size_t to) {
    return StreamConfig()
        .stream_type(type)
        .range_type(RangeType::ByteRange)
        .from(from)
        .to(to);
}

StreamConfig lines_of(StreamType type, std::size_t first, std::size_t last) {
    return StreamConfig()
        .stream_type(type)
        .range_type(RangeType::LineRange)
        .from(first)
        .to(last);
}

constexpr StreamType LINE_TYPES[] = {StreamType::LineBytes,
                                     StreamType::MultiLinesBytes,
                                     StreamType::Line, StreamType::MultiLines};

// Every range that reaches the last line of `text` gives it, though no newline
// ends it.
void check_last_line(IndexedFile& file, dstd::StringView text) {
    const std::size_t line_start = text.rfind('\n') + 1;
    // The index gives no number to a line that no newline ends.
    const std::size_t line_count =
        static_cast<std::size_t>(std::count(text.begin(), text.end(), '\n'));
    REQUIRE(line_start < text.size());
    REQUIRE(file.indexer->max_bytes() == text.size());
    REQUIRE(file.indexer->line_count() == line_count);
    Fault none{.fail_at = -1};
    const auto read = [&](const StreamConfig& config) {
        return dftu_utils_test::ok(file.read(config, none));
    };
    CHECK((read(bytes_of(StreamType::Bytes, 0, text.size())) == text));
    for (const StreamType type : LINE_TYPES) {
        CAPTURE(static_cast<int>(type));
        CHECK((read(bytes_of(type, 0, text.size())) == text));
        CHECK((read(lines_of(type, 1, 0)) == text));
        // Whole lines in bytes come from the first piece of the range on.
        if (type != StreamType::MultiLinesBytes) {
            CHECK((read(lines_of(type, 1, line_count)) ==
                   text.substr(0, line_start)));
            CHECK((read(lines_of(type, line_count + 1, 0)) ==
                   text.substr(line_start)));
        }
        // The range ends inside the last line.
        for (const std::size_t end :
             {line_start + 1, text.size() - 1, text.size()}) {
            CAPTURE(end);
            CHECK((read(bytes_of(type, 0, end).extend_to_line_boundary(true)) ==
                   text));
        }
        // Without the extension that line belongs to the next range.
        CHECK((read(bytes_of(type, 0, text.size() - 1)) ==
               text.substr(0, line_start)));
        CHECK((read(bytes_of(type, text.size() - 1, text.size())) ==
               text.substr(line_start)));
    }
}

}  // namespace

TEST_SUITE("read errors") {
    TEST_CASE("a failed read of a split member is not the end of the data") {
        const dstd::String text = long_line_text();
        IndexedFile file(gzip_member_helpers::gzip_member(text));
        const std::size_t line_start = text.find('\n', LINES_BYTES - 1) + 1;
        const std::size_t line_end = text.find('\n', line_start) + 1;
        std::size_t inside = 0;
        for (const auto& piece : file.indexer->members())
            if (piece.kind == trace::index::gzip::GzipRecordKind::Restart &&
                piece.uc_offset > line_start && inside == 0)
                inside = piece.uc_offset;
        REQUIRE(inside > line_start);
        REQUIRE(inside + (std::size_t{4} << 20) < line_end);

        SUBCASE("the search for the first line of a piece") {
            file.check_each_failed_read(
                bytes_of(StreamType::MultiLinesBytes, inside, text.size())
                    .extend_to_line_boundary(true),
                dstd::StringView(text).substr(line_end));
        }
        SUBCASE("a skip to a line that opens in an earlier piece") {
            file.check_each_failed_read(
                bytes_of(StreamType::MultiLinesBytes, inside, text.size()),
                dstd::StringView(text).substr(line_start));
        }
        SUBCASE("a skip to a byte inside a piece") {
            file.check_each_failed_read(
                bytes_of(StreamType::Bytes, inside + 1000, text.size()),
                dstd::StringView(text).substr(inside + 1000));
        }
    }

    TEST_CASE("a failed read of the rest of a line is not the end of it") {
        dstd::Vector<dstd::String> texts{hex_lines(LINES_BYTES, 1),
                                         hex_lines(LINES_BYTES, 2)};
        // The last line of the first member ends in the second one.
        texts[0].pop_back();
        const dstd::String text = texts[0] + texts[1];
        IndexedFile file(members_of(texts));
        const std::size_t line_end = text.find('\n', texts[0].size()) + 1;
        file.check_each_failed_read(
            bytes_of(StreamType::MultiLinesBytes, 0, texts[0].size() - 10)
                .extend_to_line_boundary(true),
            dstd::StringView(text).substr(0, line_end));
    }

    TEST_CASE("the last line is read though no newline ends it") {
        SUBCASE("in the last of several members") {
            dstd::Vector<dstd::String> texts{hex_lines(LINES_BYTES, 1),
                                             hex_lines(LINES_BYTES, 2)};
            texts[1] += "{\"id\":\"last\"}";
            IndexedFile file(members_of(texts));
            check_last_line(file, texts[0] + texts[1]);
        }
        SUBCASE("in a member of its own") {
            dstd::Vector<dstd::String> texts{hex_lines(LINES_BYTES, 1),
                                             "{\"id\":\"last\"}"};
            IndexedFile file(members_of(texts));
            check_last_line(file, texts[0] + texts[1]);
        }
        SUBCASE("in a split member, longer than the read buffer") {
            dstd::String text = long_line_text();
            text += text.substr(LINES_BYTES + 1000, 200000);
            IndexedFile file(gzip_member_helpers::gzip_member(text));
            check_last_line(file, text);
        }
    }

    TEST_CASE("lines are found before the members that hold none of them") {
        const dstd::Pair<dstd::Vector<dstd::String>, dstd::StringView> cases[] =
            {{{"a\nb", ""}, "b"},
             {{"a\nb", "", "", "c\nd"}, "bc\nd"},
             {{"a\nb", "\nc\n"}, "b\nc\n"},
             {{"a\nb", "", "\nc\n", ""}, "b\nc\n"},
             {{"a\n", "", "b"}, "b"}};
        for (const auto& [texts, want] : cases) {
            CAPTURE(want);
            IndexedFile file(members_of(texts));
            Fault none{.fail_at = -1};
            for (const StreamType type : LINE_TYPES) {
                if (type == StreamType::MultiLinesBytes) continue;
                CAPTURE(static_cast<int>(type));
                CHECK(dftu_utils_test::ok(
                          file.read(lines_of(type, 2, 0), none)) == want);
            }
        }
    }

    TEST_CASE("chunks read to the end of their last line give each line once") {
        const dstd::Vector<dstd::String> cases[] = {
            {"{\"id\":1,\"x\":", "2}\n{\"id\":3}\n"},
            {"{\"id\":1}", "\n{\"id\":3}\n"},
            {"{\"id\":1,", "\"x\":", "2}\n{\"id\":3}"},
            {"{\"id\":0}\n{\"id\":1,", "", "\"x\":2}\n", "{\"id\":3}\n"}};
        for (const auto& texts : cases) {
            CAPTURE(texts.size());
            IndexedFile file(members_of(texts));
            Fault none{.fail_at = -1};
            dstd::String whole;
            for (const auto& text : texts) whole += text;
            dstd::String read;
            for (const auto& member : file.indexer->members()) {
                const auto from = static_cast<std::size_t>(member.uc_offset);
                const auto size = static_cast<std::size_t>(member.uc_size);
                if (size == 0) continue;
                const dstd::String part = dftu_utils_test::ok(file.read(
                    bytes_of(StreamType::MultiLinesBytes, from, from + size)
                        .extend_to_line_boundary(true),
                    none));
                // A chunk starts at the start of a line.
                const std::size_t at = whole.find(part);
                REQUIRE(at != dstd::String::npos);
                CHECK((part.empty() || at == 0 || whole[at - 1] == '\n'));
                read += part;
            }
            CHECK(read == whole);
        }
    }

    TEST_CASE("a file with less data than its index says is an error") {
        dstd::Vector<dstd::String> texts{hex_lines(LINES_BYTES, 1),
                                         hex_lines(LINES_BYTES, 2)};
        IndexedFile file(members_of(texts));
        const auto shorter = gzip_member_helpers::gzip_member(texts[0]);
        dftu_utils_test::ok(dstd::fs::write_file(
            file.dir.path() / "t.gz",
            dstd::StringView(reinterpret_cast<const char*>(shorter.data()),
                             shorter.size())));
        Fault none{.fail_at = -1};
        const std::size_t size = texts[0].size() + texts[1].size();
        for (const StreamType type : LINE_TYPES)
            CHECK_FALSE(file.read(bytes_of(type, 0, size), none).has_value());
        CHECK_FALSE(
            file.read(bytes_of(StreamType::Bytes, 0, size), none).has_value());
        CHECK_FALSE(
            file.read(bytes_of(StreamType::Bytes, size - 10, size), none)
                .has_value());
        // The last range ends in the member that is there.
        CHECK(file.read(bytes_of(StreamType::MultiLinesBytes, 0, 1000), none)
                  .has_value());
    }

    TEST_CASE("a file that ends where a piece starts is an error") {
        const dstd::String text = long_line_text();
        const auto bytes = gzip_member_helpers::gzip_member(text);
        IndexedFile file(bytes);
        Fault none{.fail_at = -1};
        int cuts = 0;
        for (const auto& piece : file.indexer->members()) {
            if (piece.c_offset == 0) continue;
            CAPTURE(piece.uc_offset);
            ++cuts;
            dftu_utils_test::ok(dstd::fs::write_file(
                file.dir.path() / "t.gz",
                dstd::StringView(reinterpret_cast<const char*>(bytes.data()),
                                 static_cast<std::size_t>(piece.c_offset))));
            const auto from = static_cast<std::size_t>(piece.uc_offset);
            for (const bool extends : {false, true}) {
                CAPTURE(extends);
                CHECK_FALSE(file.read(bytes_of(StreamType::MultiLinesBytes,
                                               from, text.size())
                                          .extend_to_line_boundary(extends),
                                      none)
                                .has_value());
            }
        }
        CHECK(cuts > 1);
    }

    TEST_CASE("a reader gives the right bytes after a failed read") {
        const dstd::String text = long_line_text();
        IndexedFile file(gzip_member_helpers::gzip_member(text));
        const std::size_t from = text.size() - LINES_BYTES / 2;
        const std::size_t to = text.size();
        using Reader = trace::reader::internal::GzipReader;
        SUBCASE("bytes") {
            file.check_each_repeated_read(
                dstd::StringView(text).substr(from),
                [&](Reader& reader)
                    -> coro::CoroTask<dstd::Result<dstd::String>> {
                    dstd::Vector<char> buffer(1u << 20);
                    dstd::String out;
                    while (out.size() < to - from) {
                        const auto n = co_await reader.read_async(
                            from + out.size(), to, buffer.data(),
                            buffer.size());
                        if (!n.has_value()) co_return n.error();
                        if (*n == 0) break;
                        out.append(buffer.data(), *n);
                    }
                    co_return out;
                });
        }
        SUBCASE("bytes of whole lines") {
            const std::size_t line = text.rfind('\n', from - 1) + 1;
            file.check_each_repeated_read(
                dstd::StringView(text).substr(line),
                [&, line](Reader& reader)
                    -> coro::CoroTask<dstd::Result<dstd::String>> {
                    dstd::Vector<char> buffer(1u << 20);
                    dstd::String out;
                    while (out.size() < to - line) {
                        const auto n = co_await reader.read_line_bytes_async(
                            line + out.size(), to, buffer.data(),
                            buffer.size());
                        if (!n.has_value()) co_return n.error();
                        if (*n == 0) break;
                        out.append(buffer.data(), *n);
                    }
                    co_return out;
                });
        }
        SUBCASE("lines") {
            const std::size_t last = file.indexer->line_count();
            const std::size_t line = text.rfind('\n', to - 2) + 1;
            file.check_each_repeated_read(
                dstd::StringView(text).substr(line), [last](Reader& reader) {
                    return reader.read_lines_async(last, last);
                });
        }
    }

    TEST_CASE("an inflater goes on after a failed read") {
        const dstd::String text = long_line_text();
        const gzip_member_helpers::TempFile file(
            gzip_member_helpers::gzip_member(text));
        const auto opened = dftu_utils_test::ok(
            dstd::File::open(dstd::PathView(file.path), {}));
        // With the small bound the member is streamed.
        for (const std::size_t bound :
             {std::size_t{64} << 20, std::size_t{1} << 20}) {
            CAPTURE(bound);
            for (int failed = 0; failed < 3; ++failed) {
                CAPTURE(failed);
                Fault fault{.fail_at = failed};
                Runtime rt(ExecutorConfig{.thread_count = 1,
                                          .io_backend_factory = &make_fault,
                                          .io_backend_context = &fault});
                dstd::String out;
                int failures = 0;
                auto body = [&]() -> coro::CoroTask<void> {
                    trace::reader::internal::ReaderInflater inflater;
                    inflater.set_member_bound(bound);
                    off_t offset = 0;
                    const int fd = opened.native_handle();
                    dftu_utils_test::ok(
                        co_await inflater.initialize(fd, offset));
                    dstd::Vector<unsigned char> buffer(1u << 16);
                    while (failures < 3) {
                        std::size_t n = 0;
                        const auto read = co_await inflater.read(
                            fd, offset, buffer.data(), buffer.size(), n);
                        // A failed read gives the bytes before it too.
                        out.append(reinterpret_cast<const char*>(buffer.data()),
                                   n);
                        if (!read.has_value())
                            ++failures;
                        else if (n == 0)
                            break;
                    }
                };
                dftu_utils_test::ok(rt.block_on(body()));
                CHECK(failures == 1);
                CHECK((out == text));
            }
        }
    }

    TEST_CASE("a stream that failed gives its error and no later bytes") {
        const dstd::String text = long_line_text();
        IndexedFile file(gzip_member_helpers::gzip_member(text));
        for (const StreamType type :
             {StreamType::Bytes, StreamType::MultiLinesBytes}) {
            CAPTURE(static_cast<int>(type));
            int failures = 0;
            for (int failed = 0;; ++failed) {
                CAPTURE(failed);
                Fault fault{.fail_at = failed};
                Runtime rt(ExecutorConfig{.thread_count = 1,
                                          .io_backend_factory = &make_fault,
                                          .io_backend_context = &fault});
                trace::reader::internal::GzipReader reader(file.indexer);
                auto stream = dftu_utils_test::ok(
                    reader.stream(bytes_of(type, 0, text.size())
                                      .buffer_size(std::size_t{5} << 20)));
                dstd::String got;
                auto body = [&]() -> coro::CoroTask<void> {
                    for (int errors = 0; errors < 3;) {
                        auto reading = stream->read_async();
                        const auto read = co_await reading;
                        if (!read) {
                            ++errors;
                            ++failures;
                            continue;
                        }
                        if (read->empty()) break;
                        got.append(read->data(), read->size());
                    }
                };
                dftu_utils_test::ok(rt.block_on(body()));
                CHECK(text.starts_with(got));
                if (fault.preads <= failed) {
                    CHECK((got == text));
                    break;
                }
            }
            CHECK(failures > 3);
        }
    }

#if DFTRACER_UTILS_TEST_PROBES
    TEST_CASE("the text of a failed read" * doctest::skip()) {
        fresh_process::announce();
        const dstd::String text = long_line_text();
        const gzip_member_helpers::TempFile file(
            gzip_member_helpers::gzip_member(text));
        const auto opened = dftu_utils_test::ok(
            dstd::File::open(dstd::PathView(file.path), {}));
        ConfigGuard guard(
            CapGuard::with(std::size_t{4} << 30, std::size_t{4} << 30));
        // The first round makes what zlib keeps for the process.
        for (const bool is_counted : {false, true}) {
            Fault fault{.fail_at = 2};
            Runtime rt(ExecutorConfig{.thread_count = 1,
                                      .io_backend_factory = &make_fault,
                                      .io_backend_context = &fault});
            trace::index::g_cap_asks = 0;
            g_large_requests = 0;
            memory::detail::set_request_probe(is_counted ? note_large
                                                         : nullptr);
            auto body = [&]() -> coro::CoroTask<void> {
                trace::reader::internal::ReaderInflater inflater;
                inflater.set_member_bound(std::size_t{1} << 20);
                off_t offset = 0;
                const int fd = opened.native_handle();
                dftu_utils_test::ok(co_await inflater.initialize(fd, offset));
                dstd::Vector<unsigned char> buffer(1u << 16);
                bool has_failed = false;
                while (!has_failed) {
                    std::size_t n = 0;
                    const auto read = co_await inflater.read(
                        fd, offset, buffer.data(), buffer.size(), n);
                    has_failed = !read.has_value();
                }
            };
            dftu_utils_test::ok(rt.block_on(body()));
            memory::detail::set_request_probe(nullptr);
            CHECK(trace::index::g_cap_asks.load() > 2);
            CHECK(g_large_requests.load() <= trace::index::g_cap_asks.load());
        }
    }

    TEST_CASE("a failed read asks for the room of the text it keeps") {
        CHECK(fresh_process::run("the text of a failed read").ok());
    }
#endif

    TEST_CASE("a failed read of a member reader gives its cause") {
        const dstd::String text = hex_lines(LONG_LINE_BYTES, 1);
        const auto bytes = gzip_member_helpers::gzip_member(text);
        const gzip_member_helpers::TempFile file(bytes);
        const auto opened = dftu_utils_test::ok(
            dstd::File::open(dstd::PathView(file.path), {}));
        // With the small bound the member is streamed.
        for (const std::size_t bound :
             {std::size_t{64} << 20, std::size_t{1} << 20}) {
            CAPTURE(bound);
            // The first read is the size hint at the end, which may fail.
            for (int failed = 1; failed < 4; ++failed) {
                CAPTURE(failed);
                Fault fault{.fail_at = failed};
                Runtime rt(ExecutorConfig{.thread_count = 1,
                                          .io_backend_factory = &make_fault,
                                          .io_backend_context = &fault});
                dstd::String message;
                auto body = [&]() -> coro::CoroTask<void> {
                    auto members = fileio::compress::decode_gzip_members(
                        opened.native_handle(), bytes.size(), bound);
                    while (true) {
                        auto step = co_await members.next();
                        if (!step) co_return;
                        if (!step->has_value())
                            message = step->error().message();
                    }
                };
                dftu_utils_test::ok(rt.block_on(body()));
                CAPTURE(message);
                CHECK(message.find("Input/output error") != dstd::String::npos);
            }
        }
    }

    TEST_CASE("a failed read of a cached member gives its cause") {
        dstd::Vector<dstd::String> texts;
        for (std::uint32_t i = 0; i < 3; ++i)
            texts.push_back(hex_lines(LINES_BYTES / 4, i));
        const dstd::String text = texts[0] + texts[1] + texts[2];
        IndexedFile file(members_of(texts));
        // Holds no member, so each read decodes again.
        trace::reader::internal::configure_global_member_decode_cache(0);
        file.check_each_failed_read(bytes_of(StreamType::Bytes, 0, text.size()),
                                    text);
    }
}
