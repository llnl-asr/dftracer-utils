// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_C_ABI_COLUMNS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_C_ABI_COLUMNS_H

// Int64 columns, scalars and frames made through the C ABI, for the tests of
// the lazy and op entry points.

#include <dftracer/utils/dataframe/c_api.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <initializer_list>
#include <utility>

inline dftu_series* i64_col(const std::int64_t* v, std::int64_t n) {
    return dftu_series_new_flat(DFTU_TYPE_INT64, v, n, nullptr);
}

inline const std::int64_t* i64_of(const dftu_series* c) {
    return static_cast<const std::int64_t*>(dftu_series_data(c));
}

inline dftu_scalar i64_scalar(std::int64_t v) {
    dftu_scalar s;
    s.kind = DFTU_SCALAR_TAG_I64;
    s.value.i = v;
    return s;
}

// A two-column frame: "k" keys, "v" values.
inline dftu_dataframe* make_frame(std::initializer_list<std::int64_t> k,
                                  std::initializer_list<std::int64_t> v) {
    dftu_series* cols[2] = {
        i64_col(k.begin(), static_cast<std::int64_t>(k.size())),
        i64_col(v.begin(), static_cast<std::int64_t>(v.size()))};
    const char* names[2] = {"k", "v"};
    return dftu_dataframe_new(names, cols, 2);
}

// An Int64 column or any other series that a C ABI call handed out; non-null,
// freed with the object.
class AbiColumn {
   public:
    explicit AbiColumn(dftu_series* series) : series_(series) {
        REQUIRE(series_ != nullptr);
    }
    AbiColumn(const AbiColumn&) = delete;
    AbiColumn& operator=(const AbiColumn&) = delete;
    ~AbiColumn() { dftu_series_free(series_); }

    const std::int64_t* i64() const { return i64_of(series_); }

    // Bit `i` of a Bool column.
    bool bit(std::int64_t i) const {
        return (static_cast<const std::uint8_t*>(
                    dftu_series_data(series_))[i / 8] >>
                (i % 8)) &
               1;
    }

   private:
    dftu_series* series_;
};

// A frame that a C ABI call handed out; non-null, freed with the object.
class AbiFrame {
   public:
    explicit AbiFrame(dftu_dataframe* frame) : frame_(frame) {
        REQUIRE(frame_ != nullptr);
    }
    AbiFrame(const AbiFrame&) = delete;
    AbiFrame& operator=(const AbiFrame&) = delete;
    AbiFrame(AbiFrame&& other) noexcept
        : frame_(std::exchange(other.frame_, nullptr)) {}
    ~AbiFrame() { dftu_dataframe_free(frame_); }

    dftu_dataframe* get() const { return frame_; }
    std::int64_t rows() const { return dftu_dataframe_num_rows(frame_); }
    std::int32_t columns() const { return dftu_dataframe_num_columns(frame_); }
    AbiColumn column(const char* name) const {
        return AbiColumn(dftu_dataframe_column(frame_, name));
    }

   private:
    dftu_dataframe* frame_;
};

// A lazy plan that a C ABI call handed out; non-null, freed with the object.
class AbiPlan {
   public:
    explicit AbiPlan(dftu_lazyframe* plan) : plan_(plan) {
        REQUIRE(plan_ != nullptr);
    }
    AbiPlan(const AbiPlan&) = delete;
    AbiPlan& operator=(const AbiPlan&) = delete;
    ~AbiPlan() { dftu_lazyframe_free(plan_); }

    dftu_lazyframe* get() const { return plan_; }
    // Collecting does not consume the plan.
    AbiFrame collect() const {
        return AbiFrame(dftu_lazyframe_collect(plan_, 0));
    }

   private:
    dftu_lazyframe* plan_;
};

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_C_ABI_COLUMNS_H
