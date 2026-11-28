// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_compressor_utility.h>
#include <doctest/doctest.h>
#include <fileio/file_utility.h>
#include <testing_utilities.h>
#include <zlib.h>

#include <random>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::fileio;
using fileio_test::check_missing_input;
using fileio_test::check_written_to;
using fileio_test::compress_file;
using fileio_test::write;

/// What one compressor gives for @p first and then for @p second.
static auto compress_pair(const FileCompressionUtilityInput& first,
                          const FileCompressionUtilityInput& second) {
    FileCompressorUtility compressor;
    auto one = compressor(first).get();
    auto two = compressor(second).get();
    return dstd::make_pair(std::move(one), std::move(two));
}

TEST_SUITE("FileCompressor") {
    TEST_CASE("FileCompressor - Basic Compression") {
        const fileio_test::ScratchDir dir("dftracer_test_compressor");

        SUBCASE("Compress small text file") {
            dstd::String test_file = dir.file("test_compress.txt");
            dstd::String expected_output = dstd::fmt<"{}.gz">(test_file);

            dstd::String ofs;
            for (int i = 0; i < 100; ++i) {
                ofs += dstd::fmt<
                    "This is line {} of test content that will be "
                    "compressed.\n">(i);
            }
            write(test_file, ofs);

            auto original_size = dstd::fs::file_size(test_file).value();

            auto result =
                compress_file(FileCompressionUtilityInput::from_file(test_file)
                                  .with_compression_level(6));

            REQUIRE(result.has_value());
            CHECK(result->input_path == test_file);
            CHECK(result->output_path == expected_output);
            CHECK(result->original_size == original_size);
            CHECK(result->compressed_size > 0);
            CHECK(result->compressed_size < result->original_size);
            CHECK(result->compression_ratio() > 0.0);
            CHECK(result->compression_ratio() < 1.0);
            CHECK(dstd::fs::exists(expected_output).value());
        }

        SUBCASE("File without a final newline") {
            dstd::String test_file = dir.file("no_newline.txt");
            dstd::String content;
            for (int i = 0; i < 500; ++i) {
                content += dstd::fmt<"line {} of the file\n">(i);
            }
            content += "last line without newline";
            {
                dstd::String ofs;
                ofs += dstd::fmt<"{}">(content);
                write(test_file, ofs);
            }

            auto result =
                compress_file(FileCompressionUtilityInput::from_file(test_file)
                                  .with_member_size(1000));
            REQUIRE(result.has_value());

            gzFile g = gzopen(result->output_path.c_str(), "rb");
            REQUIRE(g != nullptr);
            dstd::String decoded;
            char buf[4096];
            int n;
            while ((n = gzread(g, buf, sizeof(buf))) > 0)
                decoded.append(buf, n);
            gzclose(g);
            CHECK(decoded == content);
        }

        SUBCASE("Compress with custom output path") {
            dstd::String test_file = dir.file("test_input.txt");
            dstd::String custom_output = dir.file("custom_output.gz");

            write(test_file, "Test content for custom output path\n");

            auto result = compress_file(
                FileCompressionUtilityInput::from_file(test_file).with_output(
                    custom_output));

            check_written_to(result, custom_output);
        }
    }

    TEST_CASE("FileCompressor - Compression Levels") {
        const fileio_test::ScratchDir dir("dftracer_test_compressor");

        SUBCASE("Different compression levels") {
            dstd::String test_file = dir.file("test_levels.txt");

            dstd::String ofs;
            for (int i = 0; i < 1000; ++i) {
                ofs += "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n";
            }
            write(test_file, ofs);

            auto [result1, result9] =
                compress_pair(FileCompressionUtilityInput::from_file(test_file)
                                  .with_output(dir.file("level1.gz"))
                                  .with_compression_level(1),
                              FileCompressionUtilityInput::from_file(test_file)
                                  .with_output(dir.file("level9.gz"))
                                  .with_compression_level(9));

            REQUIRE(result1.has_value());
            REQUIRE(result9.has_value());
            CHECK(result9->compressed_size <= result1->compressed_size);
        }
    }

    TEST_CASE("FileCompressor - Large Files") {
        const fileio_test::ScratchDir dir("dftracer_test_compressor");

        SUBCASE("Compress file with different chunk sizes") {
            dstd::String test_file = dir.file("test_chunks.txt");

            dstd::String ofs;
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_int_distribution<> dis(33, 126);

            for (int i = 0; i < 10000; ++i) {
                for (int j = 0; j < 80; ++j) {
                    ofs += dstd::fmt<"{}">(static_cast<char>(dis(gen)));
                }
                ofs += dstd::fmt<"\n">();
            }
            write(test_file, ofs);

            auto [result_small, result_large] =
                compress_pair(FileCompressionUtilityInput::from_file(test_file)
                                  .with_output(dir.file("small_chunks.gz"))
                                  .with_member_size(1024),
                              FileCompressionUtilityInput::from_file(test_file)
                                  .with_output(dir.file("large_chunks.gz"))
                                  .with_member_size(64 * 1024));

            REQUIRE(result_small.has_value());
            REQUIRE(result_large.has_value());

            double size_diff =
                std::abs(static_cast<double>(result_small->compressed_size) -
                         static_cast<double>(result_large->compressed_size));
            double avg_size =
                static_cast<double>(result_small->compressed_size +
                                    result_large->compressed_size) /
                2.0;
            double diff_ratio = size_diff / avg_size;

            CHECK(diff_ratio < 0.1);
        }
    }

    TEST_CASE("FileCompressor - Error Handling") {
        const fileio_test::ScratchDir dir("dftracer_test_compressor");

        SUBCASE("Non-existent input file") {
            FileCompressorUtility compressor;

            dstd::String non_existent = dir.file("non_existent.txt");
            auto input = FileCompressionUtilityInput::from_file(non_existent);
            auto result = compressor(input).get();

            check_missing_input(result);
            CHECK(!dstd::fs::exists(dstd::fmt<"{}.gz">(non_existent)).value());
        }

        SUBCASE("Empty file") {
            dstd::String test_file = dir.file("empty.txt");
            dstd::String output_file = dstd::fmt<"{}.gz">(test_file);

            write(test_file, "");

            auto result = compress_file(
                FileCompressionUtilityInput::from_file(test_file));

            REQUIRE(result.has_value());
            CHECK(result->original_size == 0);
            CHECK(result->compressed_size >= 0);
            CHECK(dstd::fs::exists(output_file).value());
        }

        SUBCASE("Invalid compression level") {
            dstd::String test_file = dir.file("test.txt");

            write(test_file, "Test content");

            auto result =
                compress_file(FileCompressionUtilityInput::from_file(test_file)
                                  .with_compression_level(100));

            if (result.has_value()) {
                CHECK(dstd::fs::exists(dstd::fmt<"{}.gz">(test_file)).value());
            }
        }
    }

    TEST_CASE("FileCompressor - Binary Files") {
        const fileio_test::ScratchDir dir("dftracer_test_compressor");

        SUBCASE("Compress binary data") {
            dstd::String test_file = dir.file("binary.dat");
            dstd::String output_file = dstd::fmt<"{}.gz">(test_file);

            dstd::String ofs;
            std::random_device rd;
            std::mt19937 gen(rd());
            std::uniform_int_distribution<> dis(0, 255);

            dstd::Vector<unsigned char> data(10000);
            for (auto& byte : data) {
                byte = static_cast<unsigned char>(dis(gen));
            }
            ofs.append(reinterpret_cast<const char*>(data.data()), data.size());
            write(test_file, ofs);

            auto result = compress_file(
                FileCompressionUtilityInput::from_file(test_file));

            REQUIRE(result.has_value());
            CHECK(result->original_size == data.size());
            CHECK(result->compressed_size > 0);
            CHECK(dstd::fs::exists(output_file).value());
        }
    }
}
