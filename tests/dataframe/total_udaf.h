// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_TOTAL_UDAF_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_TOTAL_UDAF_H

#include <dftracer/utils/dataframe/udaf.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

// A parallel-safe sum of an Int64 column. `Self` gives its NAME, and `Cell` is
// the state, with an Int64 `total`.
template <class Self, class Cell>
struct TotalUdaf {
    static constexpr UdafFlag FLAGS = UdafFlag::ParallelSafe;
    using State = Cell;
    static dstd::Result<dstd::UniquePtr<Self>> bind(UdfBind& bind) {
        bind.result(TypeId::Int64);
        return dstd::make_unique<Self>();
    }
    dstd::Result<void> update(UdafStateSet<State>& states,
                              const UdfBatch& batch) const {
        const auto in = batch.arg(0).values<std::int64_t>();
        for (std::uint64_t i = 0; i < states.size(); ++i)
            if (State* s = states[i])
                s->total += in[static_cast<std::size_t>(i)];
        return {};
    }
    dstd::Result<void> combine(State& into, const State& from) const {
        into.total += from.total;
        return {};
    }
    dstd::Result<Column> finalize(UdafStateSet<State>& states) const {
        dstd::Vector<std::int64_t> out;
        for (std::uint64_t i = 0; i < states.size(); ++i)
            out.push_back(states[i]->total);
        return Column::from_int64(std::move(out));
    }
};

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_TOTAL_UDAF_H
