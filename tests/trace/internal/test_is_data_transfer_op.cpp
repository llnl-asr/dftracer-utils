// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/trace/internal/utils.h>
#include <doctest/doctest.h>

using namespace dftracer::utils::trace::internal;

TEST_SUITE("IsDataTransferOp") {
    TEST_CASE("POSIX read/write are data transfer") {
        for (const char* op :
             {"read", "write", "pread", "pwrite", "pread64", "pwrite64"}) {
            CAPTURE(op);
            CHECK(is_data_transfer_op("POSIX", op));
        }
    }

    TEST_CASE("STDIO fread/fwrite are data transfer") {
        for (const char* op : {"fread", "fwrite"}) {
            CAPTURE(op);
            CHECK(is_data_transfer_op("STDIO", op));
        }
    }

    TEST_CASE("POSIX non-transfer ops") {
        for (const char* op :
             {"lseek64", "open", "close", "fork", "mkdir", "__fxstat64"}) {
            CAPTURE(op);
            CHECK_FALSE(is_data_transfer_op("POSIX", op));
        }
    }

    TEST_CASE("non-POSIX/STDIO category") {
        const char* const cases[][2] = {
            {"USER", "read"}, {"MPI", "write"}, {"HDF5", "fread"}};
        for (const auto& c : cases) {
            CAPTURE(c[0]);
            CAPTURE(c[1]);
            CHECK_FALSE(is_data_transfer_op(c[0], c[1]));
        }
    }

    TEST_CASE("empty category") {
        for (const char* op : {"read", "write"}) {
            CAPTURE(op);
            CHECK_FALSE(is_data_transfer_op("", op));
        }
    }

    TEST_CASE("network ops") {
        for (const char* op : {"recv", "send", "recvfrom", "sendto"}) {
            CAPTURE(op);
            CHECK(is_data_transfer_op("POSIX", op));
        }
    }
}
