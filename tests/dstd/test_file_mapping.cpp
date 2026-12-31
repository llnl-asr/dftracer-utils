// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_mapping.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_file.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <utility>

using namespace dftracer::utils;

namespace {

dstd::StringView text_of(const dstd::FileMapping& mapping) {
    return {reinterpret_cast<const char*>(mapping.bytes().data()),
            mapping.bytes().size()};
}

}  // namespace

TEST_CASE("a mapping shows the file after the file is closed") {
    // Longer than a page, and no multiple of one.
    dstd::String text;
    while (text.size() < 200000) text.append("some bytes of a file, ");

    dstd::FileMapping kept;
    CHECK(kept.bytes().empty());
    {
        auto temp = dstd::TempFile::create();
        REQUIRE(temp.has_value());
        REQUIRE(temp->file().write_at(0, dstd::ByteView(text)).value_or(0) ==
                text.size());
        auto mapping = dstd::FileMapping::open(temp->file(), text.size());
        REQUIRE(mapping.has_value());
        kept = std::move(*mapping);
        CHECK(mapping->bytes().empty());

        const auto part = dstd::FileMapping::open(temp->file(), 5);
        REQUIRE(part.has_value());
        CHECK(text_of(*part) == "some ");
        CHECK_FALSE(dstd::FileMapping::open(temp->file(), 0).has_value());
    }
    CHECK(text_of(kept) == text);
}

TEST_CASE("a part of a file shows what is written to it later") {
    const std::size_t from = dstd::FileMapping::alignment();
    auto temp = dstd::TempFile::create();
    REQUIRE(temp.has_value());
    dstd::File& file = temp->file();
    REQUIRE(file.resize(from + 100).has_value());
    const auto part = dstd::FileMapping::open_part(file, from, 100);
    REQUIRE(part.has_value());
    CHECK(part->bytes().size() == 100);
    CHECK(part->bytes()[0] == 0);
    CHECK_FALSE(dstd::FileMapping::open_part(file, from, 0).has_value());
    CHECK_FALSE(dstd::FileMapping::open_part(file, 1, 100).has_value());
    // The file can grow while a part of it is mapped.
    REQUIRE(file.resize(3 * from).has_value());
    REQUIRE(file.write_at(from, dstd::ByteView("later")).value_or(0) == 5);
    CHECK(text_of(*part).starts_with("later"));
}

TEST_CASE("a file that is not open cannot be mapped") {
    const auto mapping = dstd::FileMapping::open(dstd::File(), 1);
    REQUIRE_FALSE(mapping.has_value());
    CHECK_FALSE(mapping.error().message().empty());
}
