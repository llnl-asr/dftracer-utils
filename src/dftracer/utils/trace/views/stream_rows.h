// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_STREAM_ROWS_H
#define DFTRACER_UTILS_TRACE_VIEWS_STREAM_ROWS_H

// Cursors over a stream of frames that a view source narrows and serves.
// Internal to the views; not installed.

#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::views::detail {

/// One morsel of no rows, for the columns and types of a frame of no rows.
class NoRowsCursor final : public dataframe::Cursor {
   public:
    explicit NoRowsCursor(dstd::Vector<dataframe::Series> columns) {
        none_.emplace().columns = std::move(columns);
    }

    coro::CoroTask<dataframe::MorselResult> next(std::int64_t) override {
        co_return dataframe::MorselResult(std::exchange(none_, dstd::nullopt));
    }

   private:
    dstd::Optional<dataframe::Morsel> none_;
};

/// A cursor over @p f, narrowed to @p projection when it names columns.
inline dstd::Result<dstd::UniquePtr<dataframe::Cursor>> scan_projected(
    dataframe::DataFrame f, dstd::Span<const dstd::String> projection) {
    if (!projection.empty()) {
        auto selected = f.select(projection);
        if (!selected) return selected.error();
        f = std::move(*selected);
    }
    if (f.num_rows() == 0 && !f.columns.empty())
        return dstd::UniquePtr<dataframe::Cursor>(
            dstd::make_unique<NoRowsCursor>(std::move(f.columns)));
    auto scanned = dataframe::InMemorySource(std::move(f)).scan({});
    if (!scanned) return scanned.error();
    return std::move(scanned->cursor);
}

/// The scan of a source that pushes no filter and reads through @p Rows.
template <class Rows, class Source>
dstd::Result<dataframe::ScanResult> scan_rows(
    const Source& source, const dataframe::ScanRequest& req) {
    dataframe::ScanResult r;
    r.cursor = dstd::make_unique<Rows>(source, req.projection);
    r.filters.assign(req.filters.size(), dataframe::Pushed::No);
    return r;
}

/// A cursor that pulls each frame of `batches_`, turns it into rows with
/// `Derived::transform(frame, cancel)`, narrows them to the projection and
/// names their columns with `Derived::ids_of(frame, intern, ids)`, which
/// refills `ids`. A cancelled transform stops the task. A stream with no row
/// ends with its first frame of no rows.
template <class Derived>
class StreamedRows : public dataframe::Cursor {
   public:
    coro::CoroTask<dataframe::MorselResult> next(
        std::int64_t max_rows) override {
        const coro::CancelView cancel = co_await coro::this_coro::cancel_view;
        for (;;) {
            if (rows_) {
                auto next_task = rows_->next(max_rows);
                auto m = co_await std::move(next_task);
                if (!m) co_return m.error();
                if (*m) {
                    any_ = true;
                    (*m)->dyn_state().name_ids = ids_;
                    (*m)->dyn->intern = intern_;
                    co_return m;
                }
            }
            auto batch = co_await batches_.next();
            if (!batch) {
                if (any_ || !none_)
                    co_return dataframe::MorselResult(dstd::nullopt);
                rows_ = std::move(none_);
                continue;
            }
            if (!*batch) co_return batch->error();
            auto framed = self().transform(std::move(**batch), cancel);
            if (!framed) {
                if (framed.error().condition() == dstd::Condition::Cancelled)
                    co_await coro::stop_here();
                co_return framed.error();
            }
            dataframe::DataFrame f = std::move(*framed);
            auto narrowed = select_projection(f);
            if (!narrowed) co_return narrowed.error();
            const bool is_empty = f.num_rows() == 0;
            if (is_empty && (any_ || none_ || f.columns.empty())) continue;
            self().ids_of(f, *intern_, ids_);
            auto scanned = scan_projected(std::move(f), {});
            if (!scanned) co_return scanned.error();
            (is_empty ? none_ : rows_) = std::move(*scanned);
        }
    }

   protected:
    StreamedRows(
        coro::AsyncGenerator<dstd::Result<dataframe::DataFrame>> batches,
        dstd::Vector<dstd::String> projection)
        : batches_(std::move(batches)), projection_(std::move(projection)) {}

   private:
    Derived& self() { return static_cast<Derived&>(*this); }

    dstd::Result<void> select_projection(dataframe::DataFrame& f) {
        if (projection_.empty()) return {};
        auto selected = f.select(projection_);
        if (!selected) return selected.error();
        f = std::move(*selected);
        return {};
    }

    dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern_ =
        dstd::make_shared<dftracer::utils::dstd::StringIntern>();
    dstd::Vector<std::uint32_t> ids_;
    coro::AsyncGenerator<dstd::Result<dataframe::DataFrame>> batches_;
    dstd::Vector<dstd::String> projection_;
    dstd::UniquePtr<dataframe::Cursor> rows_;
    dstd::UniquePtr<dataframe::Cursor> none_;
    bool any_ = false;
};

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_STREAM_ROWS_H
