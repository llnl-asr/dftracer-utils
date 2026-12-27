// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <checkpoint_indexer_helpers.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/reader/file_process_types.h>
#include <dftracer/utils/trace/reader/indexed_file_reader_utility.h>
#include <dftracer/utils/trace/reader/internal/reader_factory.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/reader/built_indexer.h>

#include <chrono>
#include <thread>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index::gzip;
using namespace dftracer::utils::trace::reader::internal;
using namespace dftracer::utils::trace::reader;
using namespace dftracer::utils::trace::internal;
using namespace dftu_utils_test;

namespace {

struct BuiltIndex {
    TestEnvironment env;
    dstd::Path gz_path;
    dstd::Path db_root;

    explicit BuiltIndex(std::size_t lines)
        : env(lines),
          gz_path(dstd::String(env.create_test_gzip_file().str())),
          db_root(determine_index_path(gz_path)) {
        // Create index first
        auto indexer =
            built_indexer_helpers::built_indexer(gz_path, db_root, 1024, true);
        REQUIRE(dstd::fs::exists(db_root).value());
    }
};

auto open_indexed_reader(dstd::PathView gz_path) {
    dftracer::utils::trace::reader::IndexedFileReaderUtility reader_utility;
    dftracer::utils::trace::reader::IndexedReadInput input =
        dftracer::utils::trace::reader::IndexedReadInput::from_file(
            dstd::Path(gz_path))
            .with_index(dstd::Path(dstd::fmt<"{}.idx">(gz_path)));

    auto reader = dftu_utils_test::ok(reader_utility(input).get());
    REQUIRE(reader != nullptr);
    return reader;
}

auto open_with(dstd::PathView gz_path, dstd::CStringView db_root,
               std::size_t checkpoint_size, bool force_rebuild = false) {
    dftracer::utils::trace::reader::IndexedFileReaderUtility reader_utility;
    dftracer::utils::trace::reader::IndexedReadInput input =
        dftracer::utils::trace::reader::IndexedReadInput::from_file(
            dstd::Path(gz_path))
            .with_index(dstd::Path(db_root))
            .with_checkpoint_size(checkpoint_size);
    if (force_rebuild) input.with_force_rebuild(true);
    auto reader = dftu_utils_test::ok(reader_utility(input).get());
    CHECK(reader != nullptr);
    CHECK(dstd::fs::exists(db_root).value());
    return reader;
}

// `lines` lines of trace with the index this file's cases rebuild, kept at
// `<trace>.idx`.
struct IndexedTraceCase {
    TestEnvironment env;
    dstd::Path gz_path;
    dstd::Path index_path;
    dstd::Path db_root;

    explicit IndexedTraceCase(std::size_t lines)
        : env(lines),
          gz_path(env.create_test_gzip_file()),
          index_path(dftu_utils_test::with_suffix(gz_path, ".idx")),
          db_root(determine_index_path(gz_path)) {
        auto indexer =
            dftu_utils_test::create_indexer(gz_path, index_path, 1024, true);
        dftu_utils_test::build_indexer(*indexer);
    }
};

// The reader of `gz_path` over the index kept at `index_path`.
auto open_over(dstd::PathView gz_path, dstd::PathView index_path) {
    dftracer::utils::trace::reader::IndexedFileReaderUtility reader_utility;
    dftracer::utils::trace::reader::IndexedReadInput input =
        dftracer::utils::trace::reader::IndexedReadInput::from_file(
            dstd::Path(gz_path))
            .with_index(dstd::Path(index_path));
    return dftu_utils_test::ok(reader_utility(input).get());
}

void expect_open_error(dstd::PathView gz_path, dstd::PathView index_path,
                       dftracer::utils::common::ErrorCode code,
                       dstd::Optional<dstd::StringView> text = {}) {
    dftracer::utils::trace::reader::IndexedFileReaderUtility reader_utility;
    dftracer::utils::trace::reader::IndexedReadInput input =
        dftracer::utils::trace::reader::IndexedReadInput::from_file(
            dstd::Path(gz_path))
            .with_index(dstd::Path(index_path));
    dftu_utils_test::expect_error(reader_utility(input).get(), code, text);
}

void expect_open_not_found(dstd::PathView gz_path, dstd::PathView index_path) {
    expect_open_error(gz_path, index_path,
                      dftracer::utils::common::ErrorCode::NotFound);
}

}  // namespace

TEST_SUITE("IndexedFileReader") {
    TEST_CASE("IndexedFileReader - Basic File Processing") {
        SUBCASE("Process gzip file without existing index") {
            TestEnvironment env(10);
            dstd::Path gz_path = env.create_test_gzip_file();
            dstd::Path db_root = determine_index_path(gz_path);

            // Ensure no index exists initially
            if (dstd::fs::exists(db_root).value()) {
                dstd::fs::remove_all(db_root).discard();
            }

            auto reader = open_with(gz_path, db_root, 1024);

            // Verify reader can read lines
            auto stream = dftu_utils_test::ok(
                reader->stream(StreamConfig()
                                   .stream_type(StreamType::MultiLines)
                                   .range_type(RangeType::LineRange)
                                   .from(1)
                                   .to(10)));
            CHECK(stream != nullptr);

            dstd::Vector<char> buffer(1024);
            CHECK(dftu_utils_test::ok(
                      stream->read(buffer.data(), buffer.size())) > 0);
        }

        SUBCASE("Process gzip file with existing index") {
            BuiltIndex built(5);
            const dstd::Path& gz_path = built.gz_path;
            const dstd::Path& db_root = built.db_root;

            // Process with existing index (should not rebuild)
            auto reader = open_with(gz_path, db_root, 1024);
            CHECK(reader->line_count() > 0);
        }

        SUBCASE("Force rebuild existing index") {
            BuiltIndex built(5);
            const dstd::Path& gz_path = built.gz_path;
            const dstd::Path& db_root = built.db_root;

            // Sleep to ensure different timestamp
            std::this_thread::sleep_for(std::chrono::milliseconds(10));

            // Process with force rebuild
            auto reader = open_with(gz_path, db_root, 1024, true);

            // Reader should work
            CHECK(reader->line_count() > 0);
        }
    }

    TEST_CASE("a file that an existing index does not hold is indexed first") {
        BuiltIndex built(5);
        const dstd::Path fresh = built.env.dir() / "fresh.pfw.gz";
        SUBCASE("a trace") {
            write_gz_trace(fresh, "{\"id\":1}\n{\"id\":2}\n");
            const auto reader = open_over(fresh, built.db_root);
            CHECK(reader->line_count() == 2);
        }
        SUBCASE("no gzip") {
            const auto check_refused = [&](const dstd::Path& file) {
                REQUIRE(dstd::fs::write_file(file, dstd::String(4096, 'x'))
                            .has_value());
                const dstd::String error = dstd::fmt<
                    "failed to index {}: Indexer: {} is not gzip; an "
                    "index reads gzip traces only. Gzip it first">(file, file);
                expect_open_error(file, built.db_root,
                                  dftracer::utils::common::ErrorCode::Io,
                                  error);
            };
            check_refused(fresh);
            check_refused(built.env.dir() / "fresh.pfw");
        }
        const auto reader = open_over(built.gz_path, built.db_root);
        CHECK(reader->line_count() > 0);
    }

    TEST_CASE("a file with the default checkpoint size is not built again") {
        TestEnvironment env(50);
        const dstd::Path file(env.create_test_gzip_file());
        const dstd::Path root = determine_index_path(file);
        trace::index::build::ResolveAndBuildInput input;
        input.files.push_back(file);
        input.checkpoint_size = 0;
        const auto built =
            ok(trace::index::build::resolve_and_build_index(std::move(input))
                   .get());
        REQUIRE(built.failures.empty());

        const auto chunk_count = [&] {
            const auto snapshot = ok(trace::index::plan::open_snapshot(root));
            const auto found = dftu_utils_test::index_take(
                snapshot.file(dftracer::utils::fileio::get_logical_path(file)));
            REQUIRE(found.has_value());
            const auto scalar =
                ok(trace::index::scalar_stats(snapshot, *found));
            return scalar ? scalar->chunk_count : 0;
        };
        REQUIRE(chunk_count() > 0);
        const auto reader = open_over(file, root);
        CHECK(reader->line_count() > 0);
        // A new build by the reader drops the statistics.
        CHECK(chunk_count() > 0);
    }

    TEST_CASE("IndexedFileReader - Configuration") {
        SUBCASE("Configure checkpoint size") {
            TestEnvironment env(20);
            dstd::Path gz_path = env.create_test_gzip_file();
            dstd::Path db_root = determine_index_path(gz_path);

            auto reader = open_with(gz_path, db_root, 2048);

            // Verify reader works
            CHECK(reader->line_count() == 20);
        }

        SUBCASE("Fluent configuration API") {
            TestEnvironment env(5);
            dstd::Path gz_path = env.create_test_gzip_file();

            dftracer::utils::trace::reader::IndexedFileReaderUtility
                reader_utility;

            // Test fluent API
            auto input =
                dftracer::utils::trace::reader::IndexedReadInput::from_file(
                    gz_path.str())
                    .with_index(determine_index_path(gz_path))
                    .with_checkpoint_size(512)
                    .with_force_rebuild(false);

            auto reader = dftu_utils_test::ok(reader_utility(input).get());

            CHECK(reader != nullptr);
            CHECK(reader->line_count() > 0);
        }

        SUBCASE("Constructor with all parameters") {
            TestEnvironment env(5);
            dstd::Path gz_path = env.create_test_gzip_file();
            dstd::Path db_root = determine_index_path(gz_path);

            dftracer::utils::trace::reader::IndexedFileReaderUtility
                reader_utility;

            // Use constructor directly
            dftracer::utils::trace::reader::IndexedReadInput input(
                gz_path.str(), db_root, 1024, false);

            auto reader = dftu_utils_test::ok(reader_utility(input).get());

            CHECK(reader != nullptr);
            CHECK(dstd::fs::exists(db_root).value());
        }
    }

    TEST_CASE("IndexedFileReader - Error Handling") {
        SUBCASE("Non-existent file") {
            expect_open_not_found("non_existent.gz",
                                  "non_existent.gz.dftindex");
        }

        SUBCASE("Invalid file path") {
            expect_open_not_found("/invalid/path/file.gz",
                                  "/invalid/path/.dftindex");
        }

        SUBCASE("Empty file path") { expect_open_not_found("", ".dftindex"); }
    }

    TEST_CASE("IndexedFileReader - Different File Types") {
        SUBCASE("Gzip compressed file") {
            TestEnvironment env(15);
            dstd::Path gz_path = env.create_test_gzip_file();

            dftracer::utils::trace::reader::IndexedFileReaderUtility
                reader_utility;
            dftracer::utils::trace::reader::IndexedReadInput input =
                dftracer::utils::trace::reader::IndexedReadInput::from_file(
                    gz_path.str())
                    .with_index(determine_index_path(gz_path));

            auto reader = dftu_utils_test::ok(reader_utility(input).get());

            CHECK(reader != nullptr);
            CHECK(reader->line_count() == 15);
        }

        // TODO: Enable when TAR.GZ support is implemented
        // SUBCASE("TAR.GZ file") {
        //     TestEnvironment env(10, Format::TAR_GZIP);
        //     std::string tar_gz_path = env.create_test_tar_gzip_file();

        //     IndexedFileReaderUtility reader_utility;
        //     IndexedReadInput input = IndexedReadInput::from_file(tar_gz_path)
        //         .with_index(tar_gz_path + ".idx");

        //     auto reader = reader_utility(input);

        //     CHECK(reader != nullptr);
        //     // TAR.GZ files have different structure, just verify it works
        //     CHECK(reader->line_count() >= 0);
        // }
    }

    TEST_CASE("IndexedFileReader - Index Rebuild Detection") {
        SUBCASE("Rebuild when file modified after index") {
            IndexedTraceCase c(5);
            REQUIRE(dstd::fs::exists(c.db_root).value());

            // Sleep to ensure different timestamp
            std::this_thread::sleep_for(std::chrono::milliseconds(100));

            // Modify the gz file (touch it to update mtime)
            dstd::String ofs;
            dstd::fs::append_file(c.gz_path, ofs).discard();

            // Process should detect outdated index and rebuild
            auto reader = open_over(c.gz_path, c.index_path);

            CHECK(reader != nullptr);
            // Note: We can't easily verify rebuild happened without checking
            // internals but the reader should still work
            CHECK(reader->line_count() >= 0);
        }

        SUBCASE("No rebuild when index is up to date") {
            IndexedTraceCase c(5);

            // Process without modifying file
            auto reader = open_over(c.gz_path, c.index_path);

            CHECK(reader != nullptr);
            CHECK(dstd::fs::exists(c.db_root).value());
            CHECK(reader->line_count() > 0);
        }
    }

    TEST_CASE("IndexedFileReader - Reader Functionality") {
        SUBCASE("Read specific lines") {
            TestEnvironment env(20);
            dstd::Path gz_path = env.create_test_gzip_file();

            auto reader = open_indexed_reader(gz_path);

            // Create line stream to read specific lines
            auto stream = dftu_utils_test::ok(
                reader->stream(StreamConfig()
                                   .stream_type(StreamType::MultiLines)
                                   .range_type(RangeType::LineRange)
                                   .from(5)
                                   .to(10)));
            CHECK(stream != nullptr);

            dstd::Vector<char> buffer(1024);
            int lines_read = 0;
            while (dftu_utils_test::ok(
                       stream->read(buffer.data(), buffer.size())) > 0) {
                lines_read++;
            }

            CHECK(lines_read > 0);
            CHECK(lines_read <= 6);  // Lines 5-10 inclusive
        }

        SUBCASE("Get reader metadata") {
            TestEnvironment env(10);
            dstd::Path gz_path = env.create_test_gzip_file();

            auto reader = open_indexed_reader(gz_path);

            CHECK(reader->line_count() == 10);
            CHECK(dstd::StringView(reader->archive_path()) == gz_path.str());
            CHECK(dstd::StringView(reader->index_path()) ==
                  determine_index_path(gz_path));
        }
    }
}
