// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <doctest/doctest.h>
#ifdef _WIN32
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/vector.h>
#include <fcntl.h>
#include <io.h>
#else
#include <unix_process.h>
#endif

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>

using namespace dftracer::utils;

TEST_CASE("program_path names the file of this test") {
    const dstd::Path path(dstd::internal::program_path());
    CHECK(path.view().is_absolute());
    CHECK(path.view().stem().ends_with("test_process_info"));
    CHECK(dstd::File::open(path, {}).has_value());
}

TEST_CASE("the peak of the memory grows with what the process touches") {
    const std::uint64_t before = dstd::internal::peak_memory_bytes();
    CHECK(before > 0);
    constexpr std::size_t BYTES = std::size_t{128} << 20;
    dstd::String filled(BYTES, 'x');
    const std::uint64_t after = dstd::internal::peak_memory_bytes();
    CHECK(filled[BYTES / 2] == 'x');
    CHECK(after >= before + BYTES / 2);
    CHECK(after < before + 4 * BYTES);
}

TEST_CASE("the open-file limit stays where it was raised to") {
    const std::uint64_t limit = dstd::internal::raise_open_file_limit();
    CHECK(limit > 0);
    CHECK(dstd::internal::raise_open_file_limit() == limit);
}

TEST_CASE("the machine and the user have names") {
    CHECK_FALSE(dstd::internal::host_name().empty());
    CHECK_FALSE(dstd::internal::user_name().empty());
}

TEST_CASE("the last start of the machine has one name") {
    const dstd::String boot = dstd::internal::boot_id();
    CHECK_FALSE(boot.empty());
    CHECK(boot.find('\n') == dstd::String::npos);
    CHECK(dstd::internal::boot_id() == boot);
}

TEST_CASE("a process can open files and write them") {
    CHECK(dstd::internal::free_open_files(3) == 3);
    CHECK(dstd::internal::file_size_limit() > 0);
}

TEST_CASE("only a folder that is there takes files") {
    auto dir = dstd::TempDir::create("process_info");
    REQUIRE(dir.has_value());
    const dstd::Path missing = dir->path() / "missing";
    CHECK(dstd::internal::check_can_add_files(
              dstd::CStringView(dir->path().c_str()))
              .has_value());
    CHECK_FALSE(
        dstd::internal::check_can_add_files(dstd::CStringView(missing.c_str()))
            .has_value());
}

TEST_CASE("an empty folder goes, but no file and no full folder") {
    auto dir = dstd::TempDir::create("process_info");
    REQUIRE(dir.has_value());
    const dstd::Path inner = dir->path() / "inner";
    const dstd::Path file = inner / "file";
    const auto remove = [](const dstd::Path& path) {
        return dstd::internal::remove_empty_directory(
            dstd::CStringView(path.c_str()));
    };
    REQUIRE(dstd::fs::create_directory(inner).has_value());
    REQUIRE(dstd::fs::write_file(file, "x").has_value());
    CHECK(remove(inner) == ENOTEMPTY);
    CHECK(remove(file) == ENOTDIR);
    REQUIRE(dstd::fs::remove(file).has_value());
    CHECK(remove(inner) == 0);
    CHECK(remove(inner) == ENOENT);
}

TEST_CASE("a pipe tells when its reader left, and a file never does") {
    int ends[2] = {-1, -1};
#ifdef _WIN32
    REQUIRE(::_pipe(ends, 4096, _O_BINARY) == 0);
    std::FILE* writer = ::_fdopen(ends[1], "wb");
    const auto close_reader = [&] { return ::_close(ends[0]); };
#else
    REQUIRE(::pipe(ends) == 0);
    std::FILE* writer = ::fdopen(ends[1], "wb");
    const auto close_reader = [&] { return ::close(ends[0]); };
#endif
    REQUIRE(writer != nullptr);
    CHECK_FALSE(dstd::internal::has_lost_reader(writer));
    REQUIRE(close_reader() == 0);
    CHECK(dstd::internal::has_lost_reader(writer));
    std::fclose(writer);

    auto dir = dstd::TempDir::create("process_info");
    REQUIRE(dir.has_value());
    const dstd::Path path = dir->path() / "file";
#if defined(_WIN32)
    dstd::Vector<wchar_t> wide;
    REQUIRE(dstd::internal::widen(path.str(), wide) == 0);
    std::FILE* file = ::_wfopen(wide.data(), L"wb");
#else
    std::FILE* file = std::fopen(path.c_str(), "wb");
#endif
    REQUIRE(file != nullptr);
    CHECK_FALSE(dstd::internal::has_lost_reader(file));
    std::fclose(file);
}

TEST_CASE("kill_reason tells what ended a program") {
#if defined(_WIN32)
    CHECK(dstd::internal::kill_reason(static_cast<int>(0xC0000005U)) ==
          "status 0xC0000005 (access violation)");
    CHECK(dstd::internal::kill_reason(static_cast<int>(0xC0001234U)) ==
          "status 0xC0001234 (unknown status)");
#else
    CHECK(dstd::internal::kill_reason(11) == "signal 11 (SIGSEGV)");
    CHECK(dstd::internal::kill_reason(63) == "signal 63 (unknown signal)");
#endif
}
