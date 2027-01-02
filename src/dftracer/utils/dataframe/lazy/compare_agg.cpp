// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazy/numeric.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace lazy_internal {

LazyFrame compose_compared(const LazyFrame& base, LazyFrame variant,
                           dstd::Span<const Field> metrics,
                           dstd::Vector<dstd::String> keys) {
    LazyFrame out =
        base.join(std::move(variant), keys, keys, JoinHow::Outer, "_right")
            .sort_by_multi(keys, false);
    const Schema joined = out.output_schema();
    auto index_of = [&](dstd::StringView name) {
        for (std::size_t i = 0; i < joined.fields.size(); ++i)
            if (joined.fields[i].name == name)
                return static_cast<std::int32_t>(i);
        return std::int32_t{-1};
    };
    for (const Field& metric : metrics) {
        const dstd::String& m = metric.name;
        const std::int32_t li = index_of(dstd::fmt<"l_{}">(m)),
                           ri = index_of(dstd::fmt<"r_{}">(m));
        if (ri < 0 || !is_numeric_dispatchable(joined.fields[li].type.id) ||
            !is_numeric_dispatchable(joined.fields[ri].type.id))
            continue;
        const Expr delta = expr_col(ri) - expr_col(li);
        out = out.with_column(dstd::fmt<"delta_{}">(m), delta)
                  .with_column(dstd::fmt<"pct_{}">(m),
                               (delta * lit(1.0)) / (expr_col(li) * lit(1.0)) *
                                   lit(100.0));
    }
    return out;
}

dstd::Result<LazyFrame> compose_compare_agg(const LazyFrame& base,
                                            const LazyFrame& variant,
                                            dstd::Span<const Field> lhs,
                                            dstd::Span<const Field> rhs,
                                            std::size_t nk) {
    if (nk > lhs.size() || nk > rhs.size())
        return invalid_argument<
            "compare_agg: n_key exceeds a frame's column count">();
    dstd::Vector<dstd::String> keys;
    for (std::size_t i = 0; i < nk; ++i) {
        if (lhs[i].name != rhs[i].name)
            return invalid_argument<
                "compare_agg: key column {} is '{}' vs '{}'">(i, lhs[i].name,
                                                              rhs[i].name);
        keys.push_back(lhs[i].name);
    }
    dstd::Vector<dstd::String> from_l, to_l, from_r, to_r;
    for (std::size_t i = nk; i < lhs.size(); ++i) {
        from_l.push_back(lhs[i].name);
        to_l.push_back(dstd::fmt<"l_{}">(lhs[i].name));
    }
    for (std::size_t i = nk; i < rhs.size(); ++i) {
        from_r.push_back(rhs[i].name);
        to_r.push_back(dstd::fmt<"r_{}">(rhs[i].name));
    }
    LazyFrame out = compose_compared(base.rename_columns(from_l, to_l),
                                     variant.rename_columns(from_r, to_r),
                                     lhs.subspan(nk), std::move(keys));
    if (auto built = out.status(); !built) return built.error();
    return out;
}

}  // namespace lazy_internal

namespace {

// Calls `after` when `in` gave a morsel.
class ToldCursor : public Cursor {
   public:
    ToldCursor(dstd::UniquePtr<Cursor> in, const dstd::Function<void()>& after)
        : in_(std::move(in)), after_(after) {}

    coro::CoroTask<MorselResult> next(std::int64_t max_rows) override {
        auto reading = in_->next(max_rows);
        MorselResult rows = co_await std::move(reading);
        after_();
        co_return rows;
    }

   private:
    dstd::UniquePtr<Cursor> in_;
    const dstd::Function<void()>& after_;
};

// A plan source over the rows a cursor produced, with the schema read off its
// first morsel. One scan takes the rows, and calls `after` for each morsel.
class SpoolSource : public Source {
   public:
    SpoolSource(spill::Spool& spool, Schema schema,
                const dstd::Function<void()>& after)
        : spool_(spool), schema_(std::move(schema)), after_(after) {}

    Schema schema() const override { return schema_; }

    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult r;
        auto opened = spool_.last_reader();
        if (!opened) return opened.error();
        dstd::UniquePtr<Cursor> reader =
            dstd::make_unique<ToldCursor>(std::move(*opened), after_);
        if (req.projection.empty()) {
            r.cursor = std::move(reader);
        } else {
            dstd::Vector<std::size_t> pick;
            for (const dstd::String& name : req.projection) {
                const auto it = std::find_if(
                    schema_.fields.begin(), schema_.fields.end(),
                    [&](const Field& f) { return f.name == name; });
                if (it == schema_.fields.end())
                    return not_found<"scan: no column named {}">(name).error();
                pick.push_back(
                    static_cast<std::size_t>(it - schema_.fields.begin()));
            }
            r.cursor = dstd::make_unique<ProjectCursor>(std::move(reader),
                                                        std::move(pick));
        }
        r.filters.assign(req.filters.size(), Pushed::No);
        return r;
    }

   private:
    spill::Spool& spool_;
    Schema schema_;
    const dstd::Function<void()>& after_;
};

// compare_agg over two plans whose columns are only known once they run: both
// sides are spooled (and spill past the budget), their names and types are read
// off the spooled morsels, and the typed plan of compose_compare_agg runs over
// the two spools.
class CompareAggCursor final : public EndingCursor, private Offer {
   public:
    CompareAggCursor(dstd::UniquePtr<Cursor> in, dstd::Vector<dstd::String> sch,
                     LazyFrame other, std::int64_t n_key, std::uint64_t budget)
        : in_(std::move(in)),
          sch_(std::move(sch)),
          other_(std::move(other)),
          n_key_(n_key),
          budget_(budget),
          loop_("compare_agg", budget, *this, true) {}

    std::uint64_t resident_bytes() const override { return loop_.bytes(); }

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t) override {
        // The build has read it.
        other_.reset();
        auto df = co_await gen_->next();
        if (!df) co_return MorselResult(dstd::nullopt);
        if (!*df) co_return named("compare_agg", MorselResult(df->error()));
        out_names_ = dstd::to_strings((*df)->names);
        co_return morsel_of("compare_agg", **df);
    }

    void close() override {
        in_.reset();
        other_.reset();
        gen_.reset();
        plan_.reset();
        left_.reset();
        right_.reset();
        in_hand_ = 0;
        loop_.hold();
    }

   private:
    Holder::Room held() const noexcept override {
        std::uint64_t resident = in_hand_;
        if (left_) resident += left_->resident_bytes();
        if (right_) resident += right_->resident_bytes();
        return {resident, next_spill(), 0};
    }
    bool is_settled() const noexcept override { return plan_.has_value(); }
    std::uint64_t next_spill() const noexcept override {
        if (plan_) return 0;
        return (left_ ? left_->spillable_bytes() : 0) +
               (right_ ? right_->spillable_bytes() : 0);
    }
    dstd::Result<void> spill() override {
        DFTRACER_UTILS_TRY_VOID(left_->spill());
        if (right_) DFTRACER_UTILS_TRY_VOID(right_->spill());
        return {};
    }

    dstd::UniquePtr<spill::Spool> make_spool() {
        const bool can_write = has_cap(budget_) && loop_.can_spill();
        auto out = dstd::make_unique<spill::Spool>(
            can_write ? budget_ / share::SPOOL : memory::NO_SPILL_BUDGET);
        out->set_promise(&loop_.promise());
        return out;
    }

    // Keeps `cols`, FLAT when `make_flat`, once there is room.
    coro::CoroTask<dstd::Result<void>> keep(spill::Spool& spool,
                                            dstd::Vector<Series> cols,
                                            std::int64_t rows, bool make_flat) {
        in_hand_ = spill::columns_bytes(cols);
        loop_.hold();
        if (has_cap(budget_)) {
            std::uint64_t bytes = in_hand_;
            for (const Series& c : cols)
                if (make_flat && !c.is_flat())
                    bytes = dstd::bits::add_sat<std::uint64_t>(
                        bytes, spill::flat_bytes(c));
            auto asking = loop_.take(1, bytes, "keep its rows");
            const auto asked = co_await std::move(asking);
            if (!asked) co_return asked.error();
        }
        for (Series& c : cols) {
            if (!make_flat || c.is_flat()) continue;
            auto flat = named("compare_agg", try_materialize(*c.handle()));
            if (!flat) co_return flat.error();
            c = std::move(*flat);
        }
        auto added = spool.add(std::move(cols), rows);
        in_hand_ = 0;
        loop_.hold();
        co_return added;
    }

    // The type of a column is the first one a morsel gives it that is known:
    // a column that is null so far has the type Unknown.
    static void note_types(dstd::Vector<DataType>& types,
                           dstd::Span<const Series> cols) {
        if (types.empty()) types.resize(cols.size());
        for (std::size_t i = 0; i < cols.size() && i < types.size(); ++i)
            if (types[i].id == TypeId::Unknown) types[i] = cols[i].data_type();
    }

    static dstd::Result<dstd::Vector<Field>> fields_of(
        dstd::Span<const dstd::String> names,
        dstd::Span<const DataType> types) {
        if (!types.empty() && types.size() != names.size())
            return common::make_error<
                "compare_agg: a plan names {} columns and returns {}">(
                common::ErrorCode::Internal, names.size(), types.size());
        dstd::Vector<Field> out;
        for (std::size_t i = 0; i < names.size(); ++i)
            out.push_back(
                Field{names[i], types.empty() ? DataType{} : types[i], true});
        return out;
    }

    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) override {
        auto building = build_plan(max_rows);
        auto built = co_await std::move(building);
        co_return named("compare_agg", std::move(built));
    }

    coro::CoroTask<dstd::Result<void>> build_plan(std::int64_t max_rows) {
        left_ = make_spool();
        dstd::Vector<dstd::String> lnames = sch_;
        dstd::Vector<DataType> ltypes;
        for (;;) {
            auto task = in_->next(max_rows);
            auto m = co_await std::move(task).or_fail();
            if (!m) break;
            note_types(ltypes, m->columns);
            auto keeping = keep(*left_, std::move(m->columns), m->rows, false);
            auto kept = co_await std::move(keeping);
            if (!kept) co_return kept;
        }
        if (auto produced = in_->out_names(); produced && !produced->empty())
            lnames = std::move(*produced);
        in_.reset();

        const LazyFrame& other = *other_;
        dstd::Vector<dstd::String> rnames;
        dstd::Vector<DataType> rtypes;
        right_ = make_spool();
        auto gen = stream_unordered(other, max_rows, true);
        for (;;) {
            auto next_df = co_await gen.next();
            if (!next_df) break;
            if (!*next_df) co_return next_df->error();
            DataFrame* df = &**next_df;
            if (rtypes.empty()) rnames = dstd::to_strings(df->names);
            note_types(rtypes, df->columns);
            dstd::Vector<Series> cols;
            for (const Series& c : df->columns) cols.push_back(c.share());
            auto keeping = keep(*right_, std::move(cols), df->num_rows(), true);
            next_df.reset();
            auto kept = co_await std::move(keeping);
            if (!kept) co_return kept;
        }

        auto left_fields = fields_of(lnames, ltypes);
        if (!left_fields) co_return left_fields.error();
        auto right_fields = fields_of(rnames, rtypes);
        if (!right_fields) co_return right_fields.error();
        const dstd::Vector<Field> lf = std::move(*left_fields);
        const dstd::Vector<Field> rf = std::move(*right_fields);
        const LazyFrame left = LazyFrame::scan(
            dstd::make_shared<SpoolSource>(*left_, Schema{lf}, after_read_));
        const LazyFrame right = LazyFrame::scan(
            dstd::make_shared<SpoolSource>(*right_, Schema{rf}, after_read_));
        auto composed = compose_compare_agg(left, right, lf, rf,
                                            static_cast<std::size_t>(n_key_));
        if (!composed) co_return composed.error();
        if (has_cap(budget_)) *composed = composed->memory_budget(budget_);
        plan_.emplace(std::move(*composed));
        loop_.hold();
        gen_.emplace(plan_->stream(max_rows));
        co_return dstd::Result<void>{};
    }

    dstd::UniquePtr<Cursor> in_;
    dstd::Vector<dstd::String> sch_;
    // The right plan, until it is read.
    dstd::Optional<LazyFrame> other_;
    std::int64_t n_key_;
    std::uint64_t budget_;
    StepLoop loop_;
    dstd::UniquePtr<spill::Spool> left_;
    dstd::UniquePtr<spill::Spool> right_;
    std::uint64_t in_hand_ = 0;  // the morsel that goes to a spool
    // The rows that the plan took are its own.
    dstd::Function<void()> after_read_ = [this] { loop_.hold(); };
    dstd::Optional<LazyFrame> plan_;
    dstd::Optional<coro::AsyncGenerator<dstd::Result<DataFrame>>> gen_;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
};

}  // namespace

namespace lazy_internal {

CursorResult make_compare_agg(dstd::UniquePtr<Cursor> in,
                              dstd::Vector<dstd::String> sch, LazyFrame other,
                              std::int64_t n_key, std::uint64_t budget) {
    return dstd::make_unique<CompareAggCursor>(std::move(in), std::move(sch),
                                               std::move(other), n_key, budget);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
