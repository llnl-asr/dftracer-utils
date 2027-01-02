// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_LIMITED_ROWS_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_LIMITED_ROWS_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/string_reader.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>
#include <mutex>
#include <utility>

namespace dftracer::utils::dataframe::kernels {

// The strings whose regex match reached its work limit; their rows turn null.
class LimitedRows {
   public:
    void add(dstd::StringView s) {
        std::lock_guard<std::mutex> lock(mu_);
        if (texts_.try_find_or_add(s, 0) == texts_.REFUSED)
            refusals_.keep(texts_.refusal());
    }

    // `out` with every row of `v` whose string is listed made null. NULL, with
    // `out` freed, when the memory is not available.
    dftu_series* apply(dftu_series* out, const dftu_series* v) const {
        if (!out) return nullptr;
        Series made{out};
        if (!refusals_.settle()) return nullptr;
        if (texts_.size() == 0) return made.release();
        const Series ok{string_mask(
            v, [this](dstd::StringView s) { return !texts_.contains(s); })};
        const std::size_t bytes = buffer_bytes(TypeId::Bool, v->length);
        BufferView valid = or_empty(try_make_buffer(bytes));
        if (!ok.valid() || !valid.block()) return nullptr;
        for (std::size_t k = 0; k < bytes; ++k) {
            const std::uint8_t have = out->validity.block()
                                          ? out->validity.data()[k]
                                          : std::uint8_t{0xFF};
            writable(valid)[k] =
                static_cast<std::uint8_t>(ok.handle()->data.data()[k] & have);
        }
        std::int64_t nulls = 0;
        for (std::int64_t i = 0; i < v->length; ++i)
            if (!((valid.data()[i >> 3] >> (i & 7)) & 1)) ++nulls;
        out->validity = std::move(valid);
        out->null_count = nulls;
        return made.release();
    }

   private:
    std::mutex mu_;
    // Views into the column, which outlives them.
    KeyTable<dstd::StringView> texts_;
    TaskRefusals refusals_;
};

}  // namespace dftracer::utils::dataframe::kernels

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_LIMITED_ROWS_H
