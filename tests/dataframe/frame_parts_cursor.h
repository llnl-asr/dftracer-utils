// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_PARTS_CURSOR_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_PARTS_CURSOR_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

// A cursor that gives each frame of `parts` as one morsel. With `ids`, a part
// has its number there as the row id of its first row, and none for -1.
class FramePartsCursor : public Cursor {
   public:
    explicit FramePartsCursor(
        dstd::SharedPtr<const dstd::Vector<DataFrame>> parts,
        dstd::Vector<std::int64_t> ids = {})
        : parts_(std::move(parts)), ids_(std::move(ids)) {}

    coro::CoroTask<MorselResult> next(std::int64_t) override {
        if (next_ >= parts_->size()) co_return MorselResult(dstd::nullopt);
        const DataFrame& df = (*parts_)[next_];
        Morsel m;
        m.rows = df.num_rows();
        if (!ids_.empty() && ids_[next_] >= 0) m.set_row_id(ids_[next_]);
        ++next_;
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
    dstd::Vector<std::int64_t> ids_;
    dstd::SharedPtr<dstd::StringIntern> intern_ =
        dstd::make_shared<dstd::StringIntern>();
    std::size_t next_ = 0;
};

inline dstd::Vector<DataFrame> shared(dstd::Span<const DataFrame> parts) {
    dstd::Vector<DataFrame> out;
    for (const DataFrame& p : parts) {
        DataFrame df;
        df.names = p.names;
        for (const Series& c : p.columns) df.columns.push_back(c.share());
        out.push_back(std::move(df));
    }
    return out;
}

// `parts`, one morsel each, whose schema declares the first `leading` columns.
class PartsSource : public Source {
   public:
    PartsSource(dstd::Span<const DataFrame> parts, std::size_t leading,
                dstd::Vector<std::int64_t> ids = {})
        : parts_(
              dstd::make_shared<const dstd::Vector<DataFrame>>(shared(parts))),
          leading_(leading),
          ids_(std::move(ids)) {}

    Schema schema() const override {
        Schema s;
        const DataFrame& first = parts_->front();
        for (std::size_t c = 0; c < leading_; ++c)
            s.fields.push_back(Field{dstd::String{first.names[c].view()},
                                     scalar(first.columns[c].type()), true});
        return s;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor =
            dstd::make_unique<test_types::FramePartsCursor>(parts_, ids_);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    dstd::SharedPtr<const dstd::Vector<DataFrame>> parts_;
    std::size_t leading_;
    dstd::Vector<std::int64_t> ids_;
};

// Parts whose columns get their type from the data.
struct UntypedSource : PartsSource {
    using PartsSource::PartsSource;
    Schema schema() const override {
        Schema untyped = PartsSource::schema();
        for (Field& field : untyped.fields)
            field.type = scalar(TypeId::Unknown);
        return untyped;
    }
};

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_FRAME_PARTS_CURSOR_H
