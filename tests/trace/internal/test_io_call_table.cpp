// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/internal/io_call_table.h>
#include <doctest/doctest.h>

#include <algorithm>
#include <cstdint>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::internal;

TEST_CASE("each spelling of a call has its kind") {
    const trace::IoCallArgs args{
        .ret = 9, .size = 4, .ret_len = 7, .str_len = 5};
    const struct {
        dstd::StringView names;
        dstd::StringView op;
        std::uint64_t bytes;
    } kinds[] = {
        {"read pread pread64 readv preadv preadv64 preadv2 preadv64v2 "
         "__read_chk __pread_chk __pread64_chk getline getdelim "
         "copy_file_range __arm64_sys_read __x64_sys_pread64 "
         "__ia32_compat_sys_preadv",
         "read", 9},
        {"fread fread_unlocked __fread_chk __fread_unlocked_chk", "read", 36},
        {"fgetc fgetc_unlocked getc getc_unlocked _IO_getc", "read", 1},
        {"fgets fgets_unlocked __fgets_chk __fgets_unlocked_chk", "read", 7},
        {"fscanf vfscanf mmap mmap64", "read", 0},
        {"write pwrite pwrite64 writev pwritev pwritev64 pwritev2 "
         "pwritev64v2 fprintf vfprintf dprintf vdprintf __fprintf_chk "
         "__vfprintf_chk __dprintf_chk __vdprintf_chk sendfile sendfile64",
         "write", 9},
        {"fwrite fwrite_unlocked", "write", 36},
        {"fputc fputc_unlocked putc putc_unlocked _IO_putc", "write", 1},
        {"fputs fputs_unlocked", "write", 5},
        {"ftruncate ftruncate64 truncate truncate64", "write", 0},
        {"open open64 openat openat64 __open_2 __open64_2 __openat_2 "
         "__openat64_2 creat creat64 fopen fopen64 fdopen freopen freopen64",
         "open", 0},
        {"unlink unlinkat remove rmdir", "delete", 0},
        {"close fclose stat fstat __xstat64 lseek fsync fdatasync msync mkdir "
         "rename readlink readdir __x64_sys_close",
         "meta", 0},
    };
    for (const auto& kind : kinds) {
        dstd::StringView rest = kind.names;
        while (!rest.empty()) {
            const auto space = std::min(rest.find(' '), rest.size());
            const auto name = rest.substr(0, space);
            rest.remove_prefix(std::min(space + 1, rest.size()));
            CAPTURE(name);
            const auto call = io_call_of(name);
            REQUIRE(call.has_value());
            CHECK(call->op == kind.op);
            CHECK(call->bytes_moved(args) == kind.bytes);
        }
    }
}

TEST_CASE("a name of no POSIX or STDIO call has no kind") {
    for (const char* name : {"", "sys_", "pthread_create", "reader", "MPI_Send",
                             "__!_sys_write", "__not a kernel_sys_read"}) {
        CAPTURE(name);
        CHECK(!io_call_of(name).has_value());
    }
}
