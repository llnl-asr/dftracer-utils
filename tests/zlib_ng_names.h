// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_ZLIB_NG_NAMES_H
#define DFTRACER_UTILS_TESTS_ZLIB_NG_NAMES_H

// The names of zlib that the tests call, on top of zlib-ng.
// tests/CMakeLists.txt gives it as <zlib.h> to a system that brings no zlib of
// its own.
#define WITH_GZFILEOP
#include <dftracer/utils/dstd/cstring_view.h>
#include <zlib-ng.h>

#include <cstddef>
#include <cstdint>

using z_stream = zng_stream;

inline gzFile gzopen(dftracer::utils::dstd::CStringView path,
                     dftracer::utils::dstd::CStringView mode) {
    return zng_gzopen(path.c_str(), mode.c_str());
}
inline int gzread(gzFile file, void* out, unsigned size) {
    return zng_gzread(file, out, size);
}
inline int gzwrite(gzFile file, const void* data, unsigned size) {
    return zng_gzwrite(file, data, size);
}
inline int gzputs(gzFile file, dftracer::utils::dstd::CStringView text) {
    return zng_gzputs(file, text.c_str());
}
inline char* gzgets(gzFile file, char* out, int size) {
    return zng_gzgets(file, out, size);
}
inline int gzclose(gzFile file) { return zng_gzclose(file); }

inline int inflateInit2(z_stream* stream, int window_bits) {
    return zng_inflateInit2(stream, window_bits);
}
inline int inflate(z_stream* stream, int flush) {
    return zng_inflate(stream, flush);
}
inline int inflateReset(z_stream* stream) { return zng_inflateReset(stream); }
inline int inflateEnd(z_stream* stream) { return zng_inflateEnd(stream); }

inline int deflateInit2(z_stream* stream, int level, int method,
                        int window_bits, int memory_level, int strategy) {
    return zng_deflateInit2(stream, level, method, window_bits, memory_level,
                            strategy);
}
inline uLong deflateBound(z_stream* stream, std::size_t size) {
    return zng_deflateBound(stream, static_cast<uLong>(size));
}
inline int deflate(z_stream* stream, int flush) {
    return zng_deflate(stream, flush);
}
inline int deflateEnd(z_stream* stream) { return zng_deflateEnd(stream); }

inline std::size_t compressBound(std::size_t size) {
    return zng_compressBound(size);
}
inline std::uint32_t crc32(uLong crc, const Bytef* data, unsigned size) {
    return zng_crc32(static_cast<std::uint32_t>(crc), data, size);
}

#endif  // DFTRACER_UTILS_TESTS_ZLIB_NG_NAMES_H
