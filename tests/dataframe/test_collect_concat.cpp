// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/columns_match.h>
#include <dataframe/frame_parts_cursor.h>
#include <dataframe/frame_values.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

constexpr int PARTS = 60;

dstd::Vector<DataFrame> shared(dstd::Span<const DataFrame> parts) {
    dstd::Vector<DataFrame> out;
    for (const DataFrame& p : parts) {
        DataFrame df;
        df.names = p.names;
        for (const Series& c : p.columns) df.columns.push_back(c.share());
        out.push_back(std::move(df));
    }
    return out;
}

class PartsSource : public Source {
   public:
    PartsSource(dstd::Span<const DataFrame> parts, std::size_t leading)
        : parts_(
              dstd::make_shared<const dstd::Vector<DataFrame>>(shared(parts))),
          leading_(leading) {}

    Schema schema() const override {
        Schema s;
        const DataFrame& first = parts_->front();
        for (std::size_t c = 0; c < leading_; ++c)
            s.fields.push_back(Field{
                dstd::String{first.names[c].view()},
                dftracer::utils::dataframe::scalar(first.columns[c].type()),
                true});
        return s;
    }

    dstd::Result<dftracer::utils::dataframe::ScanResult> scan(
        const dftracer::utils::dataframe::ScanRequest& req) const override {
        dftracer::utils::dataframe::ScanResult r;
        r.cursor = dstd::make_unique<test_types::FramePartsCursor>(parts_);
        r.filters.assign(req.filters.size(),
                         dftracer::utils::dataframe::Pushed::No);
        return r;
    }

   private:
    dstd::SharedPtr<const dstd::Vector<DataFrame>> parts_;
    std::size_t leading_;
};

dstd::Result<DataFrame> collect_result(dstd::Span<const DataFrame> parts,
                                       std::size_t leading) {
    auto source = dstd::make_shared<PartsSource>(parts, leading);
    return dftracer::utils::default_runtime()
        .submit(LazyFrame::scan(source).collect())
        .get();
}

DataFrame collect(dstd::Span<const DataFrame> parts, std::size_t leading) {
    return dftu_utils_test::ok(collect_result(parts, leading));
}

DataFrame serial(dstd::Span<const DataFrame> parts, ConcatHow how) {
    dstd::Vector<const DataFrame*> ptrs;
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    return dftu_utils_test::ok(dftracer::utils::dataframe::concat(ptrs, how));
}

void check_equal(const DataFrame& got, const DataFrame& want) {
    REQUIRE(got.names == want.names);
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        CAPTURE(want.names[c]);
        const bool chunked = got.columns[c].encoding() == Encoding::Chunked;
        const Series g =
            chunked ? got.columns[c].materialize() : got.columns[c].share();
        const Series& w = want.columns[c];
        REQUIRE(g.type() == w.type());
        if (!chunked) CHECK(g.encoding() == w.encoding());
        CHECK(g.is_json() == w.is_json());
        test_types::check_same_cells(g, w);
    }
}

Series ints(std::int64_t base, std::int64_t n) {
    dstd::Vector<std::int64_t> v(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        v[static_cast<std::size_t>(i)] = base + i;
    return Series::flat_i64(v.data(), n);
}

Series doubles(std::int64_t base, std::int64_t n) {
    dstd::Vector<double> v(static_cast<std::size_t>(n));
    for (std::int64_t i = 0; i < n; ++i)
        v[static_cast<std::size_t>(i)] = static_cast<double>(base + i) / 4;
    return Series::flat_f64(v.data(), n);
}

Series words(std::int64_t base, std::int64_t n) {
    dstd::Vector<dstd::String> v;
    for (std::int64_t i = 0; i < n; ++i)
        v.push_back(dstd::fmt<"w{}">(base + i));
    return Series::strings(v);
}

/// Parts whose columns get their type from the data.
struct UntypedSource : PartsSource {
    using PartsSource::PartsSource;
    Schema schema() const override {
        Schema untyped = PartsSource::schema();
        for (Field& field : untyped.fields)
            field.type = scalar(TypeId::Unknown);
        return untyped;
    }
};

dstd::Vector<DataFrame> equal_parts() {
    dstd::Vector<DataFrame> parts;
    std::int64_t base = 0;
    for (int k = 0; k < PARTS; ++k) {
        const std::int64_t n = 5 + k % 7;
        DataFrame df = test_types::frame({"i", "f", "s"}, ints(base, n),
                                         doubles(base, n), words(base, n));
        parts.push_back(std::move(df));
        base += n;
    }
    return parts;
}

dstd::Vector<DataFrame> ragged_parts() {
    dstd::Vector<DataFrame> parts;
    std::int64_t base = 0;
    for (int k = 0; k < PARTS; ++k) {
        const std::int64_t n = 4 + k % 5;
        DataFrame df = test_types::frame({"i"}, ints(base, n));
        df.names.push_back(dstd::SharedString{dstd::fmt<"x{}">(k % 3)});
        df.columns.push_back(ints(base * 2, n));
        df.names.push_back(dstd::SharedString{"v"});
        df.columns.push_back(k % 2 ? doubles(base, n) : ints(base, n));
        if (k % 4 == 0) {
            df.names.push_back(dstd::SharedString{"s"});
            df.columns.push_back(words(base, n));
        }
        parts.push_back(std::move(df));
        base += n;
    }
    return parts;
}

}  // namespace

TEST_CASE("a spilled sort joins the types of its key as one in memory does") {
    // Each part is more than a sort always keeps in memory.
    constexpr std::int64_t COPIES = 8192;
    const auto many = [](const Series& two) {
        dstd::Vector<std::int64_t> at;
        for (std::int64_t i = 0; i < 2 * COPIES; ++i) at.push_back(i % 2);
        return two.take(at).materialize();
    };
    const auto sorted = [&](const Series& first, const Series& second,
                            bool is_spilled) {
        const DataFrame parts[] = {test_types::frame({"price"}, many(first)),
                                   test_types::frame({"price"}, many(second))};
        const std::uint64_t before = common::spill_bytes().written;
        auto got = LazyFrame::scan(dstd::make_shared<UntypedSource>(parts, 1))
                       .sort_by("price")
                       .memory_budget(is_spilled ? 1 : 64 << 20)
                       .collect()
                       .get();
        if (got) CHECK((common::spill_bytes().written > before) == is_spilled);
        return got;
    };
    const Series whole = test_types::i64s({4, -1});
    const Series floats = test_types::f64s({1.5, -2.5});
    for (const bool is_spilled : {false, true}) {
        CAPTURE(is_spilled);
        const auto refused = sorted(whole, words(0, 2), is_spilled);
        REQUIRE_FALSE(refused);
        CHECK(common::errorcode_of(refused.error()) ==
              common::ErrorCode::InvalidArgument);
        const dstd::String message = refused.error().c_str();
        CAPTURE(message);
        for (const dstd::StringView part :
             {dstd::StringView("price"), dstd::StringView("'int64'"),
              dstd::StringView("'string'")})
            CHECK(message.find(part) != dstd::String::npos);
    }
    const Series counts = test_types::i64s({1, 2}).cast(TypeId::Uint64);
    test_types::check_cell_texts(
        dftu_utils_test::ok(sorted(whole, counts, true)),
        dftu_utils_test::ok(sorted(whole, counts, false)));

    // Nulls compare with values of any type.
    for (const bool is_null : {false, true}) {
        CAPTURE(is_null);
        const Series first =
            is_null ? Series::nulls(TypeId::Int64, 2) : whole.share();
        const DataFrame held =
            dftu_utils_test::ok(sorted(first, floats, false));
        const DataFrame spilled =
            dftu_utils_test::ok(sorted(first, floats, true));
        CHECK(spilled.columns[0].type() == TypeId::Float64);
        test_types::check_cell_texts(spilled, held);
        const Series prices = held.columns[0].materialize();
        REQUIRE(prices.length() == 4 * COPIES);
        CHECK(prices.data<double>()[0] == -2.5);
        CHECK(prices.data<double>()[COPIES] == (is_null ? 1.5 : -1.0));
        CHECK(prices.is_null(4 * COPIES - 1) == is_null);
    }
}

TEST_CASE("a collect of many equal-schema parts equals the serial concat") {
    const auto parts = equal_parts();
    check_equal(collect(parts, 3), serial(parts, ConcatHow::Vertical));
}

TEST_CASE("a collect of parts with different columns equals the diagonal") {
    const auto parts = ragged_parts();
    const DataFrame want = serial(parts, ConcatHow::Diagonal);
    REQUIRE(want.names.size() == 6);
    const DataFrame got = collect(parts, 1);
    check_equal(got, want);
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < got.num_rows(); ++i)
        nulls += got.columns[3].is_null(i);
    CHECK(nulls > 0);
}

TEST_CASE("an error in one column fails the collect") {
    auto parts = ragged_parts();
    for (std::size_t k = 0; k < parts.size(); ++k) {
        dstd::Vector<Series> field;
        dstd::Vector<Series> nested;
        nested.push_back(ints(0, parts[k].num_rows()));
        field.push_back(k == 7 ? Series::structs({"b"}, std::move(nested))
                               : ints(0, parts[k].num_rows()));
        parts[k].names.push_back(dstd::SharedString{"st"});
        parts[k].columns.push_back(Series::structs({"a"}, std::move(field)));
    }

    dstd::Vector<const DataFrame*> ptrs;
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    const auto serial_result =
        dftracer::utils::dataframe::concat(ptrs, ConcatHow::Diagonal);
    REQUIRE(!serial_result.has_value());
    const dstd::String serial_error = serial_result.error().c_str();
    REQUIRE_FALSE(serial_error.empty());
    const auto collected = collect_result(parts, 1);
    REQUIRE_FALSE(collected.has_value());
    CHECK(dstd::String(collected.error().c_str()) == serial_error);
}

TEST_CASE("ConcatPlan columns equal the serial concat, column by column") {
    for (const ConcatHow how : {ConcatHow::Vertical, ConcatHow::Diagonal}) {
        const auto parts =
            how == ConcatHow::Vertical ? equal_parts() : ragged_parts();
        dstd::Vector<const DataFrame*> ptrs;
        for (const DataFrame& p : parts) ptrs.push_back(&p);
        const ConcatPlan plan =
            dftu_utils_test::ok(ConcatPlan::make(ptrs, how));
        DataFrame got;
        got.names = plan.names();
        for (std::size_t c = 0; c < got.names.size(); ++c)
            got.columns.push_back(dftu_utils_test::ok(plan.column(c)));
        check_equal(got, serial(parts, how));
    }
}

TEST_CASE("ConcatPlan refuses vertical parts with different schemas") {
    const auto parts = ragged_parts();
    dstd::Vector<const DataFrame*> ptrs;
    for (const DataFrame& p : parts) ptrs.push_back(&p);
    const auto plan = ConcatPlan::make(ptrs, ConcatHow::Vertical);
    REQUIRE(!plan.has_value());
    CHECK(common::errorcode_of(plan.error()) ==
          common::ErrorCode::InvalidArgument);
}

TEST_CASE("a concat cast does not apply to a later untyped side") {
    const std::int64_t values[] = {3};
    const auto part = [&](TimeUnit unit) {
        return test_types::frame({"x"},
                                 test_types::make_timestamp(values, unit));
    };
    const DataFrame parts[] = {part(TimeUnit::Nano)};
    const auto last =
        LazyFrame::scan(dstd::make_shared<UntypedSource>(parts, 1));
    auto plan = part(TimeUnit::Second)
                    .lazy()
                    .concat(part(TimeUnit::Milli).lazy())
                    .concat(last);
    const auto out = test_types::run(plan.collect());
    CHECK(out.columns[0].data_type() == parts[0].columns[0].data_type());
    CHECK(test_types::i64_col(out, "x") ==
          dstd::Vector<test_types::I>{3000000000, 3000000, 3});
}
