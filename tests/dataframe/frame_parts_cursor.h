// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_PARTS_CURSOR_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_PARTS_CURSOR_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

// A cursor that gives each frame of `parts` as one morsel.
class FramePartsCursor : public Cursor {
   public:
    explicit FramePartsCursor(
        dstd::SharedPtr<const dstd::Vector<DataFrame>> parts)
        : parts_(std::move(parts)) {}

    coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (next_ >= parts_->size()) co_return MorselResult(dstd::nullopt);
        const DataFrame& df = (*parts_)[next_++];
        Morsel m;
        m.rows = df.num_rows();
        auto& dyn = m.dyn_state();
        dyn.intern = intern_;
        for (std::size_t c = 0; c < df.columns.size(); ++c) {
            m.columns.push_back(df.columns[c].share());
            dyn.name_ids.push_back(intern_->get_or_insert(df.names[c]));
        }
        co_return MorselResult(std::move(m));
    }

   private:
    dstd::SharedPtr<const dstd::Vector<DataFrame>> parts_;
    dstd::SharedPtr<dstd::StringIntern> intern_ =
        dstd::make_shared<dstd::StringIntern>();
    std::size_t next_ = 0;
};

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_PARTS_CURSOR_H
