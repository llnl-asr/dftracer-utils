// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_OUT_OF_ORDER_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_OUT_OF_ORDER_H

// A source whose parts arrive out of order, as those of a parallel scan.

#include <dataframe/frame_parts_cursor.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

// Every row of `parts` as text, in the order they came.
inline dstd::Vector<dstd::String> texts_of(dstd::Span<const DataFrame> parts) {
    dstd::Vector<dstd::String> out;
    for (const DataFrame& f : parts) {
        dstd::Vector<dstd::Vector<dstd::String>> columns;
        for (const Series& c : f.columns) columns.push_back(cell_texts(c));
        for (std::int64_t r = 0; r < f.num_rows(); ++r) {
            dstd::String row;
            for (const auto& c : columns)
                dstd::fmt_append<"{}|">(row, c[static_cast<std::size_t>(r)]);
            out.push_back(std::move(row));
        }
    }
    return out;
}

// Gives each frame as one morsel, its row id from `ids`, or none for -1. A
// scan that asks for the order gets the frames by their ids when each has one,
// and raises `ordered`.
class PartsWithIds : public Source {
   public:
    PartsWithIds(dstd::Vector<DataFrame> parts, dstd::Vector<std::int64_t> ids,
                 dstd::SharedPtr<std::atomic<int>> ordered = nullptr)
        : parts_(dstd::make_shared<const dstd::Vector<DataFrame>>(
              std::move(parts))),
          ids_(std::move(ids)),
          ordered_(std::move(ordered)) {}
    Schema schema() const override {
        const DataFrame& f = parts_->front();
        Schema s;
        for (std::size_t c = 0; c < f.columns.size(); ++c)
            s.fields.push_back(Field{dstd::String(f.names[c].view()),
                                     f.columns[c].data_type(), true});
        return s;
    }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<FramePartsCursor>(parts_, ids_);
        if (req.ordered && ordered_) ++*ordered_;
        if (req.ordered && *std::min_element(ids_.begin(), ids_.end()) >= 0) {
            dstd::Vector<std::size_t> at(ids_.size());
            std::iota(at.begin(), at.end(), std::size_t{0});
            std::sort(at.begin(), at.end(), [&](std::size_t a, std::size_t b) {
                return ids_[a] < ids_[b];
            });
            dstd::Vector<DataFrame> parts;
            dstd::Vector<std::int64_t> ids;
            for (const std::size_t i : at) {
                parts.push_back((*parts_)[i].slice(0, (*parts_)[i].num_rows()));
                ids.push_back(ids_[i]);
            }
            r.cursor = dstd::make_unique<FramePartsCursor>(
                dstd::make_shared<const dstd::Vector<DataFrame>>(
                    std::move(parts)),
                std::move(ids));
        }
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    dstd::SharedPtr<const dstd::Vector<DataFrame>> parts_;
    dstd::Vector<std::int64_t> ids_;
    dstd::SharedPtr<std::atomic<int>> ordered_;
};

// The rows of `f` in parts of `size` rows that arrive from the last one to the
// first, two at a time, each with the id of its place in `f`.
inline LazyFrame out_of_order(
    const DataFrame& f, std::int64_t size,
    dstd::SharedPtr<std::atomic<int>> ordered = nullptr) {
    dstd::Vector<std::int64_t> ids;
    for (std::int64_t at = 0; at < f.num_rows(); at += size) ids.push_back(at);
    std::reverse(ids.begin(), ids.end());
    for (std::size_t i = 0; i + 1 < ids.size(); i += 2)
        std::swap(ids[i], ids[i + 1]);
    dstd::Vector<DataFrame> parts;
    for (const std::int64_t at : ids) parts.push_back(f.slice(at, size));
    return LazyFrame::scan(dstd::make_shared<PartsWithIds>(
        std::move(parts), std::move(ids), std::move(ordered)));
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_OUT_OF_ORDER_H
