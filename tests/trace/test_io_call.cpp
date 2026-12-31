// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/trace/io_call.h>
#include <doctest/doctest.h>

#include <cstdint>

using namespace dftracer::utils;
using trace::io_bytes;

TEST_CASE("a call moves bytes in its direction") {
    const struct {
        dstd::StringView name;
        trace::IoCallArgs args;
        std::uint64_t read;
        std::uint64_t write;
    } calls[] = {
        {"read", {.ret = 100}, 100, 0},
        {"__arm64_sys_read", {.ret = 100}, 100, 0},
        {"__se_sys_read", {.ret = 100}, 100, 0},
        {"__ia32_compat_sys_preadv", {.ret = 100}, 100, 0},
        {"sys_read", {.ret = 100}, 100, 0},
        {"ksys_write", {.ret = 100}, 0, 100},
        {"__do_sys_pwrite64", {.ret = 100}, 0, 100},
        {"fread", {.ret = 5, .size = 8}, 40, 0},
        {"fgets", {.ret_len = 7}, 7, 0},
        {"fgetc", {.ret = 65}, 1, 0},
        {"write", {.ret = 100}, 0, 100},
        {"fwrite", {.ret = 3, .size = 4}, 0, 12},
        {"fputs", {.ret = 1, .str_len = 9}, 0, 9},
        // At the end of the file and after a failure.
        {"fgetc", {.ret = -1}, 0, 0},
        {"read", {.ret = 0}, 0, 0},
        {"read", {.ret = -1}, 0, 0},
        {"fwrite", {.ret = -1, .size = 4}, 0, 0},
        {"fputs", {.ret = -1, .str_len = 9}, 0, 0},
        // A call that moves none.
        {"open", {.ret = 3}, 0, 0},
        {"close", {.ret = 0}, 0, 0},
        {"unlink", {.ret = 0}, 0, 0},
        {"fsync", {}, 0, 0},
        {"readlink", {.ret = 40}, 0, 0},
        // A field that the trace does not hold.
        {"read", {}, 0, 0},
        {"fread", {.ret = 5}, 5, 0},
        {"fread", {.size = 8}, 0, 0},
        {"fgets", {.ret = 7}, 0, 0},
        {"fgetc", {}, 0, 0},
        {"fputs", {.str_len = 3}, 0, 3},
        {"fputs", {.ret = 1}, 0, 0},
    };
    for (const auto& call : calls) {
        CAPTURE(call.name);
        const auto moved = io_bytes(call.name, call.args);
        REQUIRE(moved.has_value());
        CHECK(moved->read == call.read);
        CHECK(moved->write == call.write);
    }
}

TEST_CASE("a name that is not known gives nothing") {
    for (const char* name :
         {"", "no_such_call", "pthread_create", "my_sys_read", "my_ksys_read",
          "_x64_sys_read", "___sys_read"}) {
        CAPTURE(name);
        CHECK(!io_bytes(name, {.ret = 100, .size = 8}).has_value());
    }
}
