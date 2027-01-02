// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_OP_INPUTS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_OP_INPUTS_H

// Inputs for a test that runs every registered operation: a column of each
// layout, and operands made from the signature of the operation.

#include <dataframe/builders_types.h>
#include <dataframe/c_abi_columns.h>
#include <dataframe/frame_values.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/c_api.h>
#include <doctest/doctest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe::op_inputs {

/// A permutation of the rows, so no two rows share a value and none is sorted.
inline std::int64_t mixed(std::int64_t i, std::int64_t rows) {
    return i * 7919 % rows;
}

template <class T, class Of>
dstd::Vector<T> each_row(std::int64_t rows, Of of) {
    dstd::Vector<T> out;
    out.reserve(static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i) out.push_back(of(i));
    return out;
}

inline dstd::Vector<std::int64_t> backwards(std::int64_t rows) {
    return each_row<std::int64_t>(rows,
                                  [&](std::int64_t i) { return rows - 1 - i; });
}

/// False for each third row.
inline Series most_rows(std::int64_t rows) {
    return test_types::bool_column(each_row<std::uint8_t>(
        rows, [](std::int64_t i) { return std::uint8_t{i % 3 != 1}; }));
}

inline Series ints(std::int64_t rows) {
    return test_types::i64s(each_row<std::int64_t>(
        rows, [&](std::int64_t i) { return mixed(i, rows); }));
}
inline Series few_ints(std::int64_t rows) {
    return test_types::i64s(each_row<std::int64_t>(
        rows, [&](std::int64_t i) { return mixed(i, rows) % 7; }));
}
inline Series floats_with_nulls(std::int64_t rows) {
    dstd::Vector<bool> valid(static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i)
        valid[static_cast<std::size_t>(i)] = i % 31 != 5;
    return test_types::f64s(
        each_row<double>(
            rows,
            [&](std::int64_t i) {
                return i % 37 == 11 ? std::numeric_limits<double>::quiet_NaN()
                                    : static_cast<double>(mixed(i, rows)) / 8;
            }),
        test_types::pack_bits(valid));
}
inline Series halves(std::int64_t rows) {
    Series out =
        test_types::make_float16(each_row<float>(rows, [&](std::int64_t i) {
            return i % 37 == 11 ? std::numeric_limits<float>::quiet_NaN()
                                : static_cast<float>(mixed(i, rows) % 1000) / 8;
        }));
    const Series nulls = floats_with_nulls(rows);
    out.handle()->validity = nulls.handle()->validity;
    out.handle()->null_count = nulls.handle()->null_count;
    return out;
}
inline Series texts(std::int64_t rows) {
    return Series::strings(each_row<dstd::String>(rows, [&](std::int64_t i) {
        return dstd::fmt<"{:x}-a">(mixed(i, rows));
    }));
}
inline Series few_texts(std::int64_t rows) {
    return Series::strings(each_row<dstd::String>(rows, [&](std::int64_t i) {
        return dstd::fmt<"{} a">(mixed(i, rows) % 7);
    }));
}
inline Series long_texts(std::int64_t rows) {
    return Series::strings(each_row<dstd::String>(rows, [&](std::int64_t i) {
        return dstd::fmt<"a text of more than 32 bytes, row {}">(
            mixed(i, rows));
    }));
}
/// One text that grows with the rows, and short ones.
inline Series one_long_text(std::int64_t rows) {
    dstd::String all;
    for (std::int64_t i = 0; i < rows; ++i) all += "a\u00e9 1";
    dstd::Vector<dstd::String> out(static_cast<std::size_t>(rows), "a 1");
    out[0] = std::move(all);
    return Series::strings(out);
}
inline Series bools(std::int64_t rows) { return most_rows(rows); }
inline Series times(std::int64_t rows) {
    return test_types::make_timestamp(
        each_row<std::int64_t>(
            rows,
            [&](std::int64_t i) { return mixed(i, rows) * 3'700'000'000; }),
        TimeUnit::Nano, "");
}
inline Series views(std::int64_t rows) {
    return selection_over(ints(rows), backwards(rows));
}
inline Series views_of_views(std::int64_t rows) {
    return selection_over(views(rows), backwards(rows));
}
inline Series text_views(std::int64_t rows) {
    return selection_over(long_texts(rows), backwards(rows));
}
inline Series chunks_of(const Series& whole) {
    constexpr std::int64_t CHUNKS = 4;
    const std::int64_t rows = whole.length();
    dstd::Vector<dstd::SharedPtr<dftu_series>> parts;
    for (std::int64_t c = 0; c < CHUNKS; ++c) {
        const std::int64_t from = rows * c / CHUNKS;
        parts.push_back(adopt_series(
            whole.slice(from, rows * (c + 1) / CHUNKS - from).release()));
    }
    return Series{make_chunked(std::move(parts))};
}
inline Series chunked_ints(std::int64_t rows) { return chunks_of(ints(rows)); }
inline Series chunked_texts(std::int64_t rows) {
    return chunks_of(long_texts(rows));
}
/// Text with a null in every second row.
inline Series chunked_text_nulls(std::int64_t rows) {
    Series whole = long_texts(rows);
    dstd::Vector<bool> valid(static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i)
        valid[static_cast<std::size_t>(i)] = i % 2 == 0;
    const auto bits = test_types::pack_bits(valid);
    whole.handle()->validity = copy_buffer(bits.data(), bits.size());
    whole.handle()->null_count = rows / 2;
    return chunks_of(whole);
}
inline Series dictionary(std::int64_t rows) {
    return few_texts(rows).dictionary_encode();
}
inline Series lists(std::int64_t rows) {
    dstd::Vector<std::int32_t> offsets{0};
    dstd::Vector<std::int64_t> items;
    for (std::int64_t i = 0; i < rows; ++i) {
        for (std::int64_t j = 0; j < i % 4; ++j)
            items.push_back(mixed(i, rows) + j);
        offsets.push_back(static_cast<std::int32_t>(items.size()));
    }
    return Series::list(offsets, test_types::i64s(std::move(items)));
}
inline Series text_lists(std::int64_t rows) {
    auto offsets = each_row<std::int32_t>(
        rows + 1, [](std::int64_t i) { return static_cast<std::int32_t>(i); });
    return Series::list(offsets, texts(rows));
}
inline Series fixed_lists(std::int64_t rows) {
    constexpr std::int32_t WIDTH = 4;
    auto* col = test_types::new_column(TypeId::FixedSizeList, rows);
    col->set_fixed_size(WIDTH);
    col->set_child(adopt_series(ints(rows * WIDTH).release()));
    return Series{col};
}
inline Series structs(std::int64_t rows) {
    dstd::Vector<Series> fields;
    fields.push_back(ints(rows));
    fields.push_back(texts(rows));
    return Series::structs({"a", "b"}, std::move(fields));
}
inline Series indexed(std::int64_t rows) {
    return test_types::labelled(ints(rows), texts(rows));
}

/// A layout of a column. A table has it as its column "x".
struct Kind {
    dstd::StringView name;
    Series (*make)(std::int64_t rows);
};

inline constexpr Kind KINDS[] = {{"int", &ints},
                                 {"few_ints", &few_ints},
                                 {"float_nulls", &floats_with_nulls},
                                 {"text", &texts},
                                 {"few_texts", &few_texts},
                                 {"long_text", &long_texts},
                                 {"bool", &bools},
                                 {"time", &times},
                                 {"view", &views},
                                 {"view_of_view", &views_of_views},
                                 {"text_view", &text_views},
                                 {"chunked", &chunked_ints},
                                 {"chunked_text", &chunked_texts},
                                 {"dictionary", &dictionary},
                                 {"list", &lists},
                                 {"text_list", &text_lists},
                                 {"fixed_list", &fixed_lists},
                                 {"struct", &structs},
                                 {"indexed", &indexed},
                                 {"half", &halves},
                                 {"chunked_text_nulls", &chunked_text_nulls},
                                 {"one_long_text", &one_long_text}};

/// A table with keys and times around the column "x", which floats have twice.
inline DataFrame table_of(const Series& x) {
    const std::int64_t rows = x.length();
    auto keys = each_row<std::int64_t>(
        rows, [&](std::int64_t i) { return mixed(i, rows) % (rows / 20 + 1); });
    auto ts =
        each_row<std::int64_t>(rows, [](std::int64_t i) { return i * 10; });
    auto end =
        each_row<std::int64_t>(rows, [](std::int64_t i) { return i * 10 + 5; });
    DataFrame out = test_types::frame(
        {"id", "k", "few", "ts", "end", "x"}, ints(rows),
        test_types::i64s(std::move(keys)), few_ints(rows),
        test_types::i64s(std::move(ts)), test_types::i64s(std::move(end)),
        x.has_index() ? x.without_index() : x.share());
    if (x.type() == TypeId::Float16 || x.type() == TypeId::Float64) {
        out.names.push_back(dstd::SharedString{"y"});
        out.columns.push_back(x.reverse());
    }
    return out;
}

/// The table of a hundred more columns, which share one buffer.
inline DataFrame wide_table(std::int64_t rows) {
    DataFrame out = table_of(few_ints(rows));
    const Series flag = most_rows(rows);
    dstd::Vector<dstd::String> names;
    for (const auto& name : out.names) names.emplace_back(name);
    for (int c = 0; c < 200; ++c) {
        names.push_back(dstd::fmt<"c{}">(c));
        out.columns.push_back(flag.share());
    }
    out.names = dstd::make_shared_strings(names);
    return out;
}

/// What an operation reads: the column and the table of one layout at one size.
struct Input {
    Series x;
    DataFrame table;
    Series mask;
    Series edges;
    Series from;
    Series to;
    Series table_mask;
    /// A text for each row, no two alike.
    Series words;
    dstd::Vector<std::int64_t> rows;

    explicit Input(const Kind& kind, std::int64_t n)
        : Input(kind.make(n), DataFrame{}) {}
    /// The table of its own columns, for an operation of tables only.
    explicit Input(DataFrame whole)
        : Input(ints(whole.num_rows()), whole.share()) {}

   private:
    Input(Series column, DataFrame whole)
        : x(std::move(column)),
          table(whole.columns.empty() ? table_of(x) : whole.share()),
          mask(most_rows(x.length())),
          edges(test_types::f64s({0, 10, 1000, 1e12})),
          from(Series::strings(dstd::Vector<dstd::String>{"a", "1"})),
          to(Series::strings(dstd::Vector<dstd::String>{"bb", ""})),
          table_mask(most_rows(x.length())),
          words(texts(x.length())),
          rows(backwards(x.length())) {}
};

/// Runs `op` over `in`, its operands made from the signature. Gives whether it
/// took them; `see` gets the result, a handle or a scalar.
class OpCall {
   public:
    OpCall(const dftu_op_desc* op, const Input& in)
        : op_(op),
          in_(in),
          name_(op->name),
          handle_(dataframe_handle_wrap(in.table.share())),
          duql_(dftu_duql_parse("few > 3")) {
        const OpSig sig(op->sig);
        for (std::uint32_t i = 0; i < DFTU_OP_MAX_ARGS; ++i) set(i, sig.arg(i));
        special();
    }
    ~OpCall() {
        dftu_dataframe_free(handle_);
        dftu_duql_free(duql_);
    }
    OpCall(const OpCall&) = delete;
    OpCall& operator=(const OpCall&) = delete;

    bool run() const {
        return run([](const auto&) {});
    }
    template <class See>
    bool run(See see) const {
        const OpSig sig(op_->sig);
        switch (sig.kind()) {
            case OpKind::Series: {
                const dftu_series* in[3] = {in_.x.handle(), second_, third_};
                if (name_ == "dftu.series.where") {
                    in[0] = in_.mask.handle();
                    in[1] = in[2] = in_.x.handle();
                }
                dftu_series* out = dftu_op_run(op_, in, sig.arity(), args_);
                if (out != nullptr) see(out);
                dftu_series_free(out);
                return out != nullptr;
            }
            case OpKind::Aggregate: {
                int ok = 0;
                const dftu_scalar out =
                    dftu_op_run_aggregate(op_, in_.x.handle(), args_, &ok);
                if (ok != 0) see(out);
                return ok != 0 && out.kind != DFTU_SCALAR_TAG_ERR;
            }
            case OpKind::Frame: {
                const dftu_dataframe* in[2] = {handle_, handle_};
                dftu_dataframe* out =
                    dftu_op_run_frame(op_, in, sig.arity(), args_);
                if (out != nullptr) see(out);
                dftu_dataframe_free(out);
                return out != nullptr;
            }
            case OpKind::Lazy:
                break;
        }
        return false;
    }

   private:
    bool is(dstd::StringView leaf) const { return name_.ends_with(leaf); }

    void set(std::uint32_t i, OpTok tok) {
        const std::int64_t rows = in_.x.length();
        switch (tok) {
            case OpTok::None:
            case OpTok::Bool:
            case OpTok::Lazy:
            case OpTok::Expr:
                return;
            case OpTok::Series:
                args_.series(i, i == 0 ? in_.x.handle() : second_);
                return;
            case OpTok::Frame:
                args_.frame(i, handle_);
                return;
            case OpTok::Scalar:
                args_.scalar(i, i64_scalar(3));
                return;
            case OpTok::I64:
                args_.i64(i, rows * 3 / 4);
                return;
            case OpTok::U64:
                args_.u64(i, 1);
                return;
            case OpTok::F64:
                args_.f64(i, 0.5);
                return;
            case OpTok::Char:
                args_.ch(i, '.');
                return;
            case OpTok::Dtype:
                args_.i32(i, DFTU_TYPE_FLOAT64);
                return;
            case OpTok::Reduce:
                args_.i32(i, DFTU_REDUCE_MAX);
                return;
            case OpTok::Cmp:
            case OpTok::Prim:
            case OpTok::Logical:
            case OpTok::I32:
            case OpTok::Rank:
            case OpTok::Rolling:
                args_.i32(i, 0);
                return;
            case OpTok::Str:
                args_.str(i, "a");
                return;
            case OpTok::StrList:
                args_.strlist(i, KEYS);
                return;
            case OpTok::I32List:
                args_.i32list(i, FLAGS);
                return;
            case OpTok::I64List:
                args_.i64list(i, in_.rows);
                return;
            case OpTok::Duql:
                args_.duql(i, duql_);
                return;
            case OpTok::AggList:
                args_.agglist(i, AGGS);
                return;
            case OpTok::WinList:
                args_.winlist(i, WINDOWS);
                return;
        }
    }

    // Operands that mean something for the operation, where a value of the
    // right type does not.
    void special() {
        if (is("series.filter")) second_ = in_.mask.handle();
        if (is("frame.filter")) args_.series(1, in_.table_mask.handle());
        if (is("series.logical")) second_ = in_.x.handle();
        if (is("series.cut")) second_ = in_.edges.handle();
        if (is("series.str_translate")) {
            second_ = in_.from.handle();
            third_ = in_.to.handle();
        }
        if (is("rolling_var") || is("rolling_std") || is("rolling_median") ||
            is("series.rolling") || is("rolling_quantile"))
            args_.i64(1, 5);
        if (is("str_pad_start") || is("str_pad_end") || is("str_zfill") ||
            is("str_center"))
            args_.i64(1, 40);
        if (is("str_repeat")) args_.i64(1, 2);
        if (is("str_slice") || is("str_slice_stop")) args_.i64(1, 1).i64(2, 9);
        if (is("str_wrap")) args_.i64(1, 20);
        if (is("str_extract")) args_.str(1, "([0-9]+)").i64(2, 1);
        if (is("list_get")) args_.i64(1, 0);
        if (is("series.shift")) args_.i64(1, 3);
        if (is("series.rank")) args_.i64(2, 0);
        if (is("series.qcut")) args_.i32(1, 4);
        if (is("series.slice") || is("frame.slice"))
            args_.i64(1, in_.x.length() / 8).i64(2, in_.x.length() / 2);
        if (is("dt_round")) args_.i64(1, 1'000'000'000);
        if (is("dt_format")) args_.str(1, "%F %T");
        if (is("with_timezone") || is("tz_localize"))
            args_.str(1, "UTC").i64(2, 0);
        if (is("frame.sort_by") || is("frame.topk")) args_.str(1, "x");
        if (is("frame.sort_by_multi") || is("frame.unique_by") ||
            is("frame.select"))
            args_.strlist(1, KEY_AND_X);
        if (is("frame.rename")) args_.strlist(1, NEW_NAMES);
        if (is("sort_by_multi_per_col")) args_.strlist(1, KEYS);
        if (is("frame.explode") || is("frame.unnest")) args_.str(1, "x");
        if (is("frame.to_dummies")) args_.str(1, "few");
        if (is("frame.with_column")) args_.str(1, "new").series(2, x_plain());
        if (is("frame.unpivot")) args_.strlist(1, X_ONLY).strlist(2, KEYS);
        if (is("frame.pivot"))
            args_.str(1, "k").str(2, "few").str(3, "id").str(4, "sum");
        if (is("frame.group_by_dynamic"))
            args_.str(1, "ts").i64(2, 100).i64(3, 100);
        if (is("frame.group_by")) args_.strlist(1, KEY_ONLY);
        if (is("frame.join"))
            args_.strlist(2, ID_ONLY).strlist(3, ID_ONLY).str(5, "_r");
        if (is("frame.compare_agg")) args_.i64(2, 1);
        if (is("frame.partition_id")) args_.i64(2, 4);
        if (is("frame.reduce")) args_.i32(1, DFTU_REDUCE_MAX);
        if (is("frame.group_transform"))
            args_.strlist(1, KEY_ONLY).i32(2, DFTU_GROUPWISE_SHIFT).i64(3, 1);
        if (is("frame.column_op"))
            args_.str(1, "x")
                .str(2, "dftu.series.reverse")
                .str(3, "")
                .str(6, "");
        if (is("frame.window")) args_.strlist(1, KEY_ONLY).strlist(2, ID_ONLY);
        if (is("frame.gap_fill"))
            args_.strlist(1, FEW_ONLY)
                .str(2, "ts")
                .i64(3, 10)
                .strlist(4, ID_ONLY)
                .i32(5, DFTU_GAP_FILL_LOCF)
                .i64list(6, {});
        if (is("frame.asof"))
            args_.str(2, "ts").strlist(3, FEW_ONLY).f64(5, -1);
        if (is("frame.interval"))
            args_.str(2, "id").str(3, "ts").str(4, "end").strlist(5, {});
    }

    const dftu_series* x_plain() const {
        return in_.table.columns[in_.table.columns.size() - 1].handle();
    }

    static constexpr const char* KEYS[] = {"k", "few"};
    static constexpr const char* KEY_AND_X[] = {"k", "x"};
    static constexpr const char* KEY_ONLY[] = {"k"};
    static constexpr const char* FEW_ONLY[] = {"few"};
    static constexpr const char* ID_ONLY[] = {"id"};
    static constexpr const char* X_ONLY[] = {"x"};
    static constexpr const char* NEW_NAMES[] = {"a", "b", "c", "d", "e", "f"};
    static constexpr std::int32_t FLAGS[] = {0, 1};
    static constexpr dftu_group_agg AGGS[] = {{"sum", "id", "s"},
                                              {"count", "x", "n"}};
    static inline const dftu_window_spec WINDOWS[] = {
        {DFTU_WINDOW_RUNNING_SUM, "id", "w", {}}};

    const dftu_op_desc* op_;
    const Input& in_;
    dstd::StringView name_;
    dftu_dataframe* handle_;
    dftu_duql* duql_;
    const dftu_series* second_ = in_.x.handle();
    const dftu_series* third_ = in_.x.handle();
    OpArgs args_;
};

}  // namespace dftracer::utils::dataframe::op_inputs

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_OP_INPUTS_H
