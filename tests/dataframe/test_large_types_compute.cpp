// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/group_key_cases.h>
#include <dataframe/series_bit.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>

// Confirms LargeString/LargeBinary/LargeList compute, not just round-trip:
// they keep their own 64-bit-offset physical layout end to end (no narrowing
// copy on import), and every kernel that already worked on String/Binary/List
// works on them directly - equality, comparison, sort, group_by, a string op,
// is_in, and take/gather (which sort's reordering relies on).
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/c_api.h>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

TEST_SUITE("dataframe_large_types_compute") {
    TEST_CASE(
        "large_utf8 imports as LargeString with its own 64-bit "
        "offsets, not narrowed to String") {
        Series s = make_large_utf8({"alpha", "beta", "gamma"});
        REQUIRE(s.valid());
        CHECK(s.type() == TypeId::LargeString);
        CHECK(is_wide_offset_type(s.type()));
        CHECK(narrow_varwidth_type(s.type()) == TypeId::String);
        REQUIRE(s.offsets64() != nullptr);
        CHECK(s.offsets() == nullptr);  // no int32 offsets buffer at all
        CHECK(s.string_at(0) == "alpha");
        CHECK(s.string_at(1) == "beta");
        CHECK(s.string_at(2) == "gamma");
    }

    TEST_CASE(
        "LargeString: equality and comparison (!=) run directly on the "
        "wide-offset column") {
        Series s = make_large_utf8({"foo", "bar", "foo", "baz"});
        REQUIRE(s.valid());

        Series eq = s.str_eq("foo");
        REQUIRE(eq.valid());
        REQUIRE(eq.length() == 4);
        const std::uint8_t* bits = eq.data<std::uint8_t>();
        REQUIRE(bits != nullptr);
        CHECK(bit(eq, 0) == true);
        CHECK(bit(eq, 1) == false);
        CHECK(bit(eq, 2) == true);
        CHECK(bit(eq, 3) == false);

        dftu_series* ne = dftu_series_logical_not(eq.handle());
        REQUIRE(ne != nullptr);
        Series neq{ne};
        const std::uint8_t* nbits = neq.data<std::uint8_t>();
        REQUIRE(nbits != nullptr);
        CHECK(bit(neq, 0) == false);
        CHECK(bit(neq, 1) == true);
        CHECK(bit(neq, 2) == false);
        CHECK(bit(neq, 3) == true);
    }

    TEST_CASE(
        "LargeString: str_contains runs directly on the wide-offset "
        "column") {
        Series s = make_large_utf8({"hello world", "goodbye", "worldly"});
        REQUIRE(s.valid());
        Series mask = s.str_contains("world");
        REQUIRE(mask.valid());
        REQUIRE(mask.length() == 3);
        const std::uint8_t* bits = mask.data<std::uint8_t>();
        REQUIRE(bits != nullptr);
        CHECK(bit(mask, 0) == true);
        CHECK(bit(mask, 1) == false);
        CHECK(bit(mask, 2) == true);
    }

    TEST_CASE("LargeString: normalize, translate and wrap run on the column") {
        Series s = make_large_utf8(
            {"cafe\xCC\x81 au lait", "\xEF\xAC\x81 one two three", "a\xFF"});
        REQUIRE(s.valid());
        REQUIRE(s.type() == TypeId::LargeString);
        Series nfkc = s.str_normalize(DFTU_NORM_NFKC);
        REQUIRE(nfkc.valid());
        CHECK(nfkc.string_at(0) == "caf\xC3\xA9 au lait");
        CHECK(nfkc.string_at(1) == "fi one two three");
        CHECK(nfkc.is_null(2));
        Series tr = s.str_translate(
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"a", "o"})),
            Series::strings(
                dftu_utils_test::span_of<dstd::StringView>({"A", "0"})));
        REQUIRE(tr.valid());
        CHECK(tr.string_at(1) == "\xEF\xAC\x81 0ne tw0 three");
        CHECK(tr.is_null(2));
        Series wr = s.str_wrap(6, 31);
        REQUIRE(wr.valid());
        CHECK(wr.string_at(1) == "\xEF\xAC\x81 one\ntwo\nthree");
        CHECK(wr.is_null(2));
    }

    TEST_CASE("LargeString: is_in runs directly on the wide-offset column") {
        Series s = make_large_utf8({"a", "b", "c", "d"});
        Series needles = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"b", "d"}));
        REQUIRE(s.valid());
        REQUIRE(needles.valid());
        Series mask = s.is_in(needles);
        REQUIRE(mask.valid());
        REQUIRE(mask.length() == 4);
        const std::uint8_t* bits = mask.data<std::uint8_t>();
        REQUIRE(bits != nullptr);
        CHECK(bit(mask, 0) == false);
        CHECK(bit(mask, 1) == true);
        CHECK(bit(mask, 2) == false);
        CHECK(bit(mask, 3) == true);
    }

    TEST_CASE(
        "LargeString: sort (argsort + take) reorders correctly and "
        "stays LargeString, offsets still 64-bit") {
        Series s = make_large_utf8({"banana", "apple", "cherry"});
        REQUIRE(s.valid());
        Series sorted = s.sort(false);
        REQUIRE(sorted.valid());
        CHECK(sorted.type() == TypeId::LargeString);
        CHECK(is_wide_offset_type(sorted.type()));
        REQUIRE(sorted.offsets64() != nullptr);
        REQUIRE(sorted.length() == 3);
        CHECK(sorted.string_at(0) == "apple");
        CHECK(sorted.string_at(1) == "banana");
        CHECK(sorted.string_at(2) == "cherry");
    }

    TEST_CASE("LargeString: dftu_series_group_by groups correctly") {
        Series keys = make_large_utf8({"x", "y", "x", "z", "y", "x"});
        check_abi_group_counts(keys, {3, 2, 1});
    }

    TEST_CASE(
        "LargeBinary: element data survives take/gather at 64-bit "
        "offsets") {
        dstd::String b0(3, '\x00');
        b0[1] = '\x01';
        Series s = make_large_binary({b0, "abc", "de"});
        REQUIRE(s.valid());
        CHECK(s.type() == TypeId::LargeBinary);
        CHECK(is_wide_offset_type(s.type()));

        Series taken = s.take(dstd::Vector<std::int64_t>{2, 0, 1});
        REQUIRE(taken.valid());
        CHECK(taken.type() == TypeId::LargeBinary);
        REQUIRE(taken.offsets64() != nullptr);
        REQUIRE(taken.length() == 3);
        CHECK(taken.string_at(0) == "de");
        CHECK(taken.string_at(1) == b0);
        CHECK(taken.string_at(2) == "abc");
    }

    TEST_CASE(
        "LargeList<int64>: child data survives materialize/take at "
        "64-bit offsets") {
        Series s = make_large_list_i64(
            dftu_utils_test::span_of<dstd::Vector<std::int64_t>>(
                {{1, 2, 3}, {}, {4, 5}}));
        REQUIRE(s.valid());
        CHECK(s.type() == TypeId::LargeList);
        CHECK(is_wide_offset_type(s.type()));
        REQUIRE(s.offsets64() != nullptr);
        REQUIRE(s.length() == 3);

        Series taken = s.take(dstd::Vector<std::int64_t>{2, 0});
        REQUIRE(taken.valid());
        CHECK(taken.type() == TypeId::LargeList);
        REQUIRE(taken.offsets64() != nullptr);
        REQUIRE(taken.length() == 2);
        Series child = taken.child(0);
        REQUIRE(child.valid());
        REQUIRE(child.type() == TypeId::Int64);
        const std::int64_t* vals = child.data<std::int64_t>();
        REQUIRE(vals != nullptr);
        // Row 0 of `taken` is source row 2 ({4, 5}); row 1 is source row 0
        // ({1, 2, 3}).
        REQUIRE(child.length() == 5);
        CHECK(vals[0] == 4);
        CHECK(vals[1] == 5);
        CHECK(vals[2] == 1);
        CHECK(vals[3] == 2);
        CHECK(vals[4] == 3);
    }

    TEST_CASE(
        "Nested large_list<large_utf8>: both levels are wide-offset "
        "and the string data survives") {
        Series s = make_large_list(
            dftu_utils_test::span_of<std::int64_t>({0, 2, 3, 3}),
            make_large_utf8({"a", "bb", "ccc"}));
        REQUIRE(s.valid());
        CHECK(s.type() == TypeId::LargeList);
        CHECK(is_wide_offset_type(s.type()));
        REQUIRE(s.length() == 3);

        Series child = s.child(0);
        REQUIRE(child.valid());
        CHECK(child.type() == TypeId::LargeString);
        CHECK(is_wide_offset_type(child.type()));
        REQUIRE(child.length() == 3);
        CHECK(child.string_at(0) == "a");
        CHECK(child.string_at(1) == "bb");
        CHECK(child.string_at(2) == "ccc");

        // take/gather on the outer LargeList recurses into the LargeString
        // child, exercising the nested wide-offset gather path.
        Series taken = s.take(dstd::Vector<std::int64_t>{1, 0});
        REQUIRE(taken.valid());
        CHECK(taken.type() == TypeId::LargeList);
        Series tchild = taken.child(0);
        REQUIRE(tchild.valid());
        CHECK(tchild.type() == TypeId::LargeString);
        REQUIRE(tchild.length() == 3);  // "ccc", "a", "bb"
        CHECK(tchild.string_at(0) == "ccc");
        CHECK(tchild.string_at(1) == "a");
        CHECK(tchild.string_at(2) == "bb");
    }

    TEST_CASE(
        "DataFrame::group_by groups a LargeString key by exact value, "
        "keeping the wide-offset layout") {
        Series keys = make_large_utf8({"x", "y", "x", "z", "y", "x"});
        DataFrame grouped = count_by_key(keys, 3);
        Series gk = grouped.column("k");
        REQUIRE(gk.type() == TypeId::LargeString);
        CHECK(is_wide_offset_type(gk.type()));
        check_text_group_counts(grouped, "LargeString",
                                {{"x", 3}, {"y", 2}, {"z", 1}});
    }

    TEST_CASE(
        "LargeString group keys merge correctly across two partial "
        "AggStates and survive a spill round trip") {
        Series k1 = make_large_utf8({"x", "y", "x"});
        Series k2 = make_large_utf8({"z", "y", "x"});
        AggStatePtr st1 = merged_count_state(k1, k2, 3);

        // Round-trip the merged partial through the spill blob before
        // finalizing, exercising the same path agg/serialize.cpp writes.
        AggStatePtr back = spill_round_trip(*st1, 3);
        DataFrame out = finalized_counts(*back, 3);
        CHECK(out.column("k").type() == TypeId::LargeString);
        check_state_key_counts(out, *st1, "LargeString",
                               {{"x", 3}, {"y", 2}, {"z", 1}});
    }
}
