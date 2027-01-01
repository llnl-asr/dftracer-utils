// SPDX-License-Identifier: MIT
// The expression forms of the eager Series.str methods: each gives the eager
// result (values, nulls, type), infer_type agrees with eval, index / rindex
// fail the plan run on a miss, and a bool cast then capitalize spells
// True / False.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/expr_ok.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>

#include <atomic>
#include <cstdint>
#include <limits>
#include <stdexcept>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

Series sample() {
    const dstd::Vector<dstd::StringView> rows{
        "hello world", "Foo-Bar,baz", "",    "  x1 ",
        "ABC",         "a,b,c",       "-42", "null row"};
    const std::uint8_t validity = 0b11111011;  // row 2 is null
    return Series::strings(rows, &validity);
}

// Equal rows, nulls and type.
void same(const Series& got, const Series& want) {
    REQUIRE(got.valid());
    REQUIRE(want.valid());
    REQUIRE(got.type() == want.type());
    REQUIRE(got.length() == want.length());
    for (std::int64_t i = 0; i < want.length(); ++i) {
        REQUIRE(got.is_null(i) == want.is_null(i));
        if (want.is_null(i)) continue;
        if (want.type() == TypeId::String)
            REQUIRE(got.string_at(i) == want.string_at(i));
        else if (want.type() == TypeId::Int64)
            REQUIRE(got.data<std::int64_t>()[i] ==
                    want.data<std::int64_t>()[i]);
        else if (want.type() == TypeId::Bool)
            REQUIRE((((got.data<std::uint8_t>()[i >> 3] >> (i & 7)) & 1)) ==
                    (((want.data<std::uint8_t>()[i >> 3] >> (i & 7)) & 1)));
    }
}

Series run(const Expr& e, const Series& s) {
    dstd::Vector<const Series*> in{&s};
    Series out = dftu_utils_test::eval_ok(e, in);
    DataType dt = dftu_utils_test::infer_type_ok(
        e, dftu_utils_test::span_of<dftracer::utils::dataframe::DataType>(
               {s.data_type()}));
    REQUIRE(out.valid());
    CHECK(dt.id == out.type());
    return out;
}

// Whether compiling or evaluating `e` over `s` fails with InvalidArgument.
bool refused(const Expr& e, const Series& s) {
    dstd::Vector<const Series*> in{&s};
    return dftu_utils_test::is_invalid(dftracer::utils::dataframe::eval(e, in));
}

Expr fn(StrFn f, dstd::StringView t = {}, std::int64_t i0 = 0,
        dstd::StringView t2 = {}, std::int64_t i1 = 0) {
    return expr_str_fn(f, expr_col(0), nullptr, t, t2, i0, i1);
}

}  // namespace

TEST_SUITE("expression string methods") {
    TEST_CASE("character classes equal the eager kernels") {
        Series s = sample();
        for (int cls = 0; cls <= 8; ++cls)
            same(run(fn(static_cast<StrFn>(cls)), s),
                 Series{dftu_series_str_is(s.handle(), cls)});
    }

    TEST_CASE("case maps") {
        Series s = sample();
        same(run(expr_str_map(StrMapOp::Capitalize, expr_col(0)), s),
             Series{dftu_series_str_case(s.handle(), DFTU_STR_CAPITALIZE)});
        same(run(expr_str_map(StrMapOp::Title, expr_col(0)), s),
             Series{dftu_series_str_case(s.handle(), DFTU_STR_TITLE_CASE)});
        same(run(expr_str_map(StrMapOp::Swapcase, expr_col(0)), s),
             Series{dftu_series_str_case(s.handle(), DFTU_STR_SWAPCASE)});
    }

    TEST_CASE("case maps and strips of all languages, and duql's of ASCII") {
        const Series s =
            Series::strings(dftu_utils_test::span_of<dstd::StringView>(
                {"\xC2\xA0stra\xC3\x9F"
                 "e\xE2\x80\x83",
                 " \xC3\x89T\xC3\x89 "}));
        const Expr c = expr_col(0);
        same(run(expr_str_map(StrMapOp::Lower, c), s), s.to_lowercase());
        same(run(expr_str_map(StrMapOp::Upper, c), s), s.to_uppercase());
        same(run(expr_str_map(StrMapOp::Strip, c), s), s.str_strip());
        same(run(expr_str_map(StrMapOp::Casefold, c), s),
             Series{dftu_series_str_case(s.handle(), DFTU_STR_CASEFOLD)});
        CHECK(run(expr_str_map(StrMapOp::Upper, c), s).string_at(0) ==
              "\xC2\xA0STRASSE\xE2\x80\x83");
        const Series up = run(expr_str_map(StrMapOp::AsciiUpper, c), s);
        CHECK(up.string_at(0) ==
              "\xC2\xA0STRA\xC3\x9F"
              "E\xE2\x80\x83");
        const Series low = run(expr_str_map(StrMapOp::AsciiLower, c), s);
        CHECK(low.string_at(1) == " \xC3\x89t\xC3\x89 ");
        const Series trimmed = run(expr_str_map(StrMapOp::AsciiStrip, c), s);
        CHECK(trimmed.string_at(0) == s.string_at(0));
        CHECK(trimmed.string_at(1) == "\xC3\x89T\xC3\x89");
    }

    TEST_CASE("argument maps equal the eager kernels") {
        Series s = sample();
        same(run(fn(StrFn::PadStart, "*", 14), s),
             Series{dftu_series_str_pad_start(s.handle(), 14, '*')});
        same(run(fn(StrFn::PadEnd, "*", 14), s),
             Series{dftu_series_str_pad_end(s.handle(), 14, '*')});
        same(run(fn(StrFn::Center, ".", 15), s),
             Series{dftu_series_str_center(s.handle(), 15, '.')});
        same(run(fn(StrFn::Zfill, {}, 8), s),
             Series{dftu_series_str_zfill(s.handle(), 8)});
        same(run(fn(StrFn::RemovePrefix, "he"), s),
             Series{dftu_series_str_remove_prefix(s.handle(), "he", 2)});
        same(run(fn(StrFn::RemoveSuffix, "ld"), s),
             Series{dftu_series_str_remove_suffix(s.handle(), "ld", 2)});
        same(run(fn(StrFn::Repeat, {}, 3), s),
             Series{dftu_series_str_repeat(s.handle(), 3)});
        same(run(fn(StrFn::Rfind, "o"), s),
             Series{dftu_series_str_rfind(s.handle(), "o", 1)});
    }

    TEST_CASE("slice_replace composes slice and cat as the eager form does") {
        Series s = sample();
        Series out =
            run(fn(StrFn::SliceReplace, "##", 2, {}, std::int64_t{4}), s);
        REQUIRE(out.type() == TypeId::String);
        CHECK(out.string_at(0) == "he##o world");
        CHECK(out.is_null(2));
        CHECK(out.string_at(4) == "AB##");  // the tail past 4 is empty
        // No stop: the rest of the row is replaced.
        Series open = run(fn(StrFn::SliceReplace, "!", 1, {},
                             std::numeric_limits<std::int64_t>::min()),
                          s);
        CHECK(open.string_at(0) == "h!");
    }

    TEST_CASE("splitting and extraction") {
        Series s = sample();
        Series parts = run(fn(StrFn::Split, ","), s);
        CHECK(parts.type() == TypeId::List);
        Series eager{dftu_series_str_split(s.handle(), ",", 1)};
        REQUIRE(eager.valid());
        CHECK(parts.length() == eager.length());
        // The pieces by position, through the list element expression.
        Series second = run(expr_list_get(fn(StrFn::Split, ","), 1), s);
        CHECK(second.string_at(1) == "baz");
        Series joined = run(expr_str_fn(StrFn::Join, fn(StrFn::Split, ","),
                                        nullptr, "+", {}, 0, 0),
                            s);
        CHECK(joined.string_at(5) == "a+b+c");
        CHECK(joined.is_null(2));
        Series head = run(expr_list_get(fn(StrFn::Partition, ","), 0), s);
        CHECK(head.string_at(5) == "a");
        Series tail = run(expr_list_get(fn(StrFn::RPartition, ","), 2), s);
        CHECK(tail.string_at(5) == "c");
        Series digits = run(fn(StrFn::Extract, "([0-9]+)", 1), s);
        CHECK(digits.string_at(3) == "1");
        CHECK(digits.string_at(6) == "42");
        Series all = run(expr_list_get(fn(StrFn::Findall, "[a-z]+"), -1), s);
        CHECK(all.string_at(5) == "c");
    }

    TEST_CASE("wrap breaks a long word after its hyphen") {
        const Series s = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"a-bcdef"}));
        const Series out = run(fn(StrFn::Wrap, {}, 4, {}, 31), s);
        CHECK(out.string_at(0) == "a-\nbcde\nf");
    }

    TEST_CASE("normalize, translate and wrap equal the eager kernels") {
        Series s = sample();
        same(run(fn(StrFn::Normalize, {}, DFTU_NORM_NFKD), s),
             s.str_normalize(DFTU_NORM_NFKD));
        same(run(fn(StrFn::Wrap, {}, 5, {}, 31), s), s.str_wrap(5, 31));
        // Keys "o" and "-"; "o" -> "00", "-" deleted. Per key a codepoint L
        // (1 + the value's codepoints, 0 to delete), then the value.
        const dstd::String text2(
            "\x03"
            "00"
            "\x00",
            4);
        same(run(fn(StrFn::Translate, "o-", 0, text2), s),
             s.str_translate(
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"o", "-"})),
                 Series::strings(
                     dftu_utils_test::span_of<dstd::StringView>({"00", ""}))));
        CHECK(run(fn(StrFn::Translate, "o-", 0, text2), s).string_at(0) ==
              "hell00 w00rld");
        CHECK(refused(fn(StrFn::Normalize, {}, 4), s));
        CHECK(refused(fn(StrFn::Wrap, {}, 0, {}, 31), s));
        CHECK(refused(fn(StrFn::Translate, "aa", 0, "\x01\x01"), s));
        CHECK(refused(fn(StrFn::Translate, "a", 0, ""), s));
    }

    TEST_CASE("get reads a list element or a string character") {
        Series s = sample();
        Series byte = run(fn(StrFn::Get, {}, 1), s);
        CHECK(byte.string_at(0) == "e");
        CHECK(byte.is_null(2));  // a null row
        CHECK(byte.is_null(7) == false);
        Series past = run(fn(StrFn::Get, {}, 50), s);
        CHECK(past.is_null(0));
        Series last = run(fn(StrFn::Get, {}, -1), s);
        CHECK(last.string_at(0) == "d");
        // On a list the same call reads the element.
        Series elem = run(expr_str_fn(StrFn::Get, fn(StrFn::Split, ","),
                                      nullptr, {}, {}, 1, 0),
                          s);
        CHECK(elem.string_at(1) == "baz");
    }

    TEST_CASE("cat joins two columns with a separator") {
        Series s = sample();
        Series t = Series::strings(dftu_utils_test::span_of<dstd::StringView>(
            {"1", "2", "3", "4", "5", "6", "7", "8"}));
        dstd::Vector<const Series*> in{&s, &t};
        Expr e = expr_str_fn(StrFn::Cat, expr_col(0), nullptr, "-", {}, 0, 0);
        CHECK(dftu_utils_test::is_invalid(
            dftracer::utils::dataframe::eval(e, in)));  // no other column
        const Expr other = expr_col(1);
        Expr cat = expr_str_fn(StrFn::Cat, expr_col(0), &other, "-", {}, 0, 0);
        Series out = dftu_utils_test::eval_ok(cat, in);
        REQUIRE(out.valid());
        CHECK(out.string_at(0) == "hello world-1");
        CHECK(out.is_null(2));
    }

    TEST_CASE("index and rindex fail the run on a row without the substring") {
        Series s = sample();
        dstd::Vector<const Series*> in{&s};
        auto failed =
            dftracer::utils::dataframe::eval(fn(StrFn::Index, "o"), in);
        REQUIRE(dftu_utils_test::is_invalid(failed));
        const dstd::String message(failed.error().message());
        CHECK(message.find("not found in every row") != dstd::String::npos);
        CHECK(message.find("'o'") != dstd::String::npos);
        // A null row is not a miss.
        const std::uint8_t only_first = 0b01;
        const dstd::Vector<dstd::StringView> pair{"foo", "x"};
        Series with_null = Series::strings(pair, &only_first);
        Series idx0 = run(fn(StrFn::Index, "o"), with_null);
        CHECK(idx0.is_null(1));
        Series ok = Series::strings(
            dftu_utils_test::span_of<dstd::StringView>({"foo", "bo"}));
        Series idx = run(fn(StrFn::Index, "o"), ok);
        CHECK(idx.data<std::int64_t>()[0] == 1);
        Series ridx = run(fn(StrFn::Rindex, "o"), ok);
        CHECK(ridx.data<std::int64_t>()[0] == 2);
    }

    TEST_CASE("concurrent failing evals each report their own message") {
        Series s = sample();
        std::atomic<int> wrong{0};
        auto worker = [&](dstd::StringView needle) {
            const Expr e = fn(StrFn::Index, needle);
            dstd::Vector<const Series*> in{&s};
            for (int i = 0; i < 300; ++i) {
                auto r = dftracer::utils::dataframe::eval(e, in);
                if (r.has_value() || dstd::String(r.error().message())
                                             .find(dstd::fmt<"'{}'">(needle)) ==
                                         dstd::String::npos)
                    ++wrong;
            }
        };
        dstd::Thread a([&] { worker("Q"); });
        dstd::Thread b([&] { worker("Z"); });
        a.join();
        b.join();
        CHECK(wrong.load() == 0);
    }

    TEST_CASE("a bool cast to string then capitalize spells True and False") {
        const std::uint8_t bits = 0b101;
        Series b = Series::flat(TypeId::Bool, &bits, 3);
        Series out = run(expr_str_map(StrMapOp::Capitalize,
                                      expr_cast(TypeId::String, expr_col(0))),
                         b);
        REQUIRE(out.type() == TypeId::String);
        CHECK(out.string_at(0) == "True");
        CHECK(out.string_at(1) == "False");
        CHECK(out.string_at(2) == "True");
    }

    TEST_CASE("a non-string operand is refused") {
        const std::int64_t v[] = {1, 2};
        Series n = Series::flat_i64(v, 2);
        dstd::Vector<const Series*> in{&n};
        CHECK(dftu_utils_test::is_invalid(
            dftracer::utils::dataframe::eval(fn(StrFn::IsAlpha), in)));
        CHECK(dftu_expr_str_fn(99, nullptr, nullptr, "", 0, "", 0, 0, 0) ==
              nullptr);
        dftu_expr* c0 = dftu_expr_col(0);
        dftu_expr* wrapped = dftu_expr_str_fn(DFTU_STR_FN_WRAP, c0, nullptr,
                                              nullptr, 0, nullptr, 0, 3, 31);
        CHECK(wrapped != nullptr);
        dftu_expr_free(wrapped);
        dftu_expr_free(c0);
    }
}
