// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_HOOKED_SOURCE_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_HOOKED_SOURCE_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <initializer_list>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

// A source of `morsels` morsels of `rows` Int64 rows. Column c of row r is
// `cell(c, r)`, with r counted across morsels. `hook` runs before morsel i is
// made. An untyped source declares its columns with no type, as a plan whose
// types are only known once it runs.
class HookedSource : public Source {
   public:
    using Hook = dstd::Function<void(std::int64_t)>;
    using Cell = std::int64_t (*)(std::int64_t column, std::int64_t row);

    HookedSource(std::int64_t morsels, std::int64_t rows,
                 std::initializer_list<dstd::StringView> names, Cell cell,
                 Hook hook, bool typed = true)
        : morsels_(morsels),
          rows_(rows),
          cell_(cell),
          hook_(dstd::make_shared<Hook>(std::move(hook))),
          typed_(typed) {
        for (dstd::StringView name : names)
            names_.push_back(dstd::String(name));
    }

    Schema schema() const override {
        const std::int64_t zero = 0;
        const DataType i =
            typed_ ? Series::flat_i64(&zero, 1).data_type() : DataType{};
        Schema out;
        for (const dstd::String& name : names_)
            out.fields.push_back(Field{name, i, true});
        return out;
    }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        r.cursor = dstd::make_unique<Rows>(*this);
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

    // Every row of every morsel as one frame.
    DataFrame whole() const {
        DataFrame f;
        for (const dstd::String& name : names_)
            f.names.push_back(dstd::SharedString{name});
        for (std::size_t c = 0; c < names_.size(); ++c) {
            dstd::Vector<std::int64_t> values;
            for (std::int64_t i = 0; i < morsels_ * rows_; ++i)
                values.push_back(cell_(static_cast<std::int64_t>(c), i));
            f.columns.push_back(Series::flat_i64(
                values.data(), static_cast<std::int64_t>(values.size())));
        }
        return f;
    }

   private:
    class Rows : public Cursor {
       public:
        explicit Rows(const HookedSource& source)
            : names_count_(static_cast<std::int64_t>(source.names_.size())),
              morsels_(source.morsels_),
              rows_(source.rows_),
              cell_(source.cell_),
              hook_(source.hook_) {}

        coro::CoroTask<MorselResult> next(std::int64_t) override {
            if (at_ >= morsels_) co_return MorselResult(dstd::nullopt);
            if (*hook_) (*hook_)(at_);
            Morsel m;
            m.rows = rows_;
            for (std::int64_t c = 0; c < names_count_; ++c) {
                dstd::Vector<std::int64_t> values(
                    static_cast<std::size_t>(rows_));
                for (std::int64_t i = 0; i < rows_; ++i)
                    values[static_cast<std::size_t>(i)] =
                        cell_(c, at_ * rows_ + i);
                m.columns.push_back(Series::flat_i64(values.data(), rows_));
            }
            ++at_;
            co_return MorselResult(std::move(m));
        }

       private:
        std::int64_t names_count_;
        std::int64_t morsels_, rows_;
        Cell cell_;
        dstd::SharedPtr<Hook> hook_;
        std::int64_t at_ = 0;
    };

    dstd::Vector<dstd::String> names_;
    std::int64_t morsels_, rows_;
    Cell cell_;
    dstd::SharedPtr<Hook> hook_;
    bool typed_;
};

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_HOOKED_SOURCE_H
