// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_FILEIO_GUNZIP_H
#define DFTRACER_UTILS_TESTS_FILEIO_GUNZIP_H

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <zlib.h>

#include <cstddef>

namespace dftu_fileio_test {

/// Decompresses the whole file through gzread, which reads concatenated
/// members as one stream.
inline dftracer::utils::dstd::String gunzip_all(
    dftracer::utils::dstd::CStringView path) {
    gzFile file = gzopen(path.c_str(), "rb");
    REQUIRE(file != nullptr);
    dftracer::utils::dstd::String out;
    char buffer[65536];
    int count;
    while ((count = gzread(file, buffer, sizeof(buffer))) > 0)
        out.append(buffer, count);
    gzclose(file);
    return out;
}

/// Inflates every member of the gzip file at `path` and appends the last byte
/// of each member to `last_bytes`. A bad or empty member fails the test.
inline dftracer::utils::dstd::String inflate_members(
    dftracer::utils::dstd::PathView path,
    dftracer::utils::dstd::String& last_bytes) {
    using dftracer::utils::dstd::String;
    String gz = dftracer::utils::dstd::fs::read_file(path).value_or(String());
    z_stream zs{};
    REQUIRE(inflateInit2(&zs, 15 + 16) == Z_OK);
    zs.next_in = reinterpret_cast<Bytef*>(gz.data());
    zs.avail_in = static_cast<uInt>(gz.size());
    String out;
    dftracer::utils::dstd::Vector<char> buf(1 << 16);
    std::size_t member_start = 0;
    while (zs.avail_in > 0) {
        zs.next_out = reinterpret_cast<Bytef*>(buf.data());
        zs.avail_out = static_cast<uInt>(buf.size());
        const int rc = inflate(&zs, Z_NO_FLUSH);
        REQUIRE((rc == Z_OK || rc == Z_STREAM_END));
        out.append(buf.data(), buf.size() - zs.avail_out);
        if (rc == Z_STREAM_END) {
            REQUIRE(out.size() > member_start);
            last_bytes.push_back(out.back());
            member_start = out.size();
            REQUIRE(inflateReset(&zs) == Z_OK);
        }
    }
    inflateEnd(&zs);
    return out;
}

}  // namespace dftu_fileio_test

#endif  // DFTRACER_UTILS_TESTS_FILEIO_GUNZIP_H
