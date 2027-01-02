// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <doctest/doctest.h>
#include <zlib.h>

#include <algorithm>
#include <cstdint>

using namespace dftracer::utils;

namespace {

dstd::Vector<std::uint8_t> gzip(dstd::StringView text) {
    fileio::compress::GzipMemberCompressor c;
    dstd::Vector<std::uint8_t> out(c.bound(text.size()));
    auto n = c.compress(text.data(), text.size(), out.data(), out.size());
    REQUIRE(n.has_value());
    out.resize(*n);
    return out;
}

// Reference: zlib's own prefix decode, then the complete lines of it.
std::size_t reference_complete_lines(dstd::Span<const std::uint8_t> comp) {
    z_stream zs{};
    REQUIRE(inflateInit2(&zs, 16 + MAX_WBITS) == Z_OK);
    dstd::Vector<unsigned char> out(1 << 22);
    zs.next_in = const_cast<Bytef*>(comp.data());
    zs.avail_in = static_cast<uInt>(comp.size());
    zs.next_out = out.data();
    zs.avail_out = static_cast<uInt>(out.size());
    inflate(&zs, Z_SYNC_FLUSH);
    const std::size_t produced = out.size() - zs.avail_out;
    inflateEnd(&zs);
    return static_cast<std::size_t>(
        std::count(out.begin(), out.begin() + produced, '\n'));
}

dstd::String lines(int n) {
    dstd::String s;
    for (int i = 0; i < n; ++i)
        s += dstd::fmt<"{\"id\":{},\"name\":\"read\",\"ph\":1,\"ts\":{}}\n">(
            i, i * 7);
    return s;
}

using fileio::compress::GzipDecode;

// What is kept of `comp` in a buffer of `out_cap` bytes, which the decode does
// not write past.
GzipDecode decode(dstd::Span<const std::uint8_t> comp, std::size_t out_cap,
                  dstd::String& kept) {
    constexpr char GUARD = '\x7f';
    dstd::String out(out_cap + 64, GUARD);
    std::size_t keep = 0;
    const auto status = fileio::compress::decode_truncated_member(
        comp.data(), comp.size(), out.data(), out_cap, keep);
    CHECK(out.find_first_not_of(GUARD, out_cap) == dstd::String::npos);
    if (status == GzipDecode::Ok) kept = out.substr(0, keep);
    return status;
}

constexpr std::size_t ROOM = std::size_t{4} << 20;

}  // namespace

TEST_CASE("a complete member keeps all output") {
    const auto text = lines(500);
    dstd::String kept;
    REQUIRE(decode(gzip(text), ROOM, kept) == GzipDecode::Ok);
    CHECK(kept == text);
}

TEST_CASE("a cut member keeps the complete lines of the prefix") {
    const auto text = lines(20000);
    const auto comp = gzip(text);
    for (double frac : {0.05, 0.5, 0.9, 0.99}) {
        CAPTURE(frac);
        dstd::Vector<std::uint8_t> cut(
            comp.begin(),
            comp.begin() + static_cast<std::ptrdiff_t>(
                               static_cast<double>(comp.size()) * frac));
        dstd::String kept;
        REQUIRE(decode(cut, ROOM, kept) == GzipDecode::Ok);
        const auto kept_lines = static_cast<std::size_t>(
            std::count(kept.begin(), kept.end(), '\n'));
        CHECK(kept_lines == reference_complete_lines(cut));
        CHECK(kept_lines > 0);
        CHECK(kept.ends_with('\n'));
        CHECK(text.starts_with(kept));
    }
}

TEST_CASE("a cut inside the first line keeps nothing") {
    const dstd::String text(200000, 'x');
    const auto comp = gzip(dstd::fmt<"{}\n">(text));
    dstd::Vector<std::uint8_t> cut(comp.begin(), comp.begin() + 40);
    dstd::String kept;
    REQUIRE(decode(cut, ROOM, kept) == GzipDecode::Ok);
    CHECK(kept.empty());
}

TEST_CASE("text that fills the buffer fits, and one byte more does not") {
    const auto text = lines(5000);
    const auto whole = gzip(text);
    dstd::Vector<std::uint8_t> cut(whole.begin(), whole.end() - 8);
    for (const auto& comp : {whole, cut}) {
        CAPTURE(comp.size());
        dstd::String kept;
        REQUIRE(decode(comp, text.size(), kept) == GzipDecode::Ok);
        CHECK(kept == text);
        for (const std::size_t out_cap :
             {text.size() - 1, text.size() / 2, std::size_t{1}, std::size_t{0}})
            CHECK(decode(comp, out_cap, kept) == GzipDecode::InsufficientSpace);
    }
}

TEST_CASE("invalid deflate data is not recovered") {
    auto comp = gzip(lines(100));
    std::fill(comp.begin() + 10, comp.end(), 0xFF);  // reserved block type
    dstd::String kept;
    CHECK(decode(comp, ROOM, kept) == GzipDecode::BadData);
}
