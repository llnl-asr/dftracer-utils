// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/udf_registry.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/stream_rows.h>
#include <dftracer/utils/trace/views/view_duql_internal.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::trace::views::duql_detail {

namespace {

// The names of the columns of `f`, a frame a source declaring `declared`
// hands out: its own when it has every declared column, else the declared
// ones by position, as the ops above read it, then its own. Columns past the
// declared ones are those its input returned beyond its schema.
void frame_ids(const dataframe::DataFrame& f,
               dstd::Span<const dstd::String> declared,
               dftracer::utils::dstd::StringIntern& intern,
               dstd::Vector<std::uint32_t>& ids) {
    const bool by_name =
        std::all_of(declared.begin(), declared.end(), [&](const auto& n) {
            return std::find(f.names.begin(), f.names.end(), n) !=
                   f.names.end();
        });
    ids.clear();
    for (std::size_t i = 0; i < f.names.size(); ++i)
        ids.push_back(intern.get_or_insert(!by_name && i < declared.size()
                                               ? dstd::StringView{declared[i]}
                                               : f.names[i].view()));
}

dstd::Vector<dstd::String> field_names(const dataframe::Schema& s) {
    dstd::Vector<dstd::String> out;
    for (const auto& f : s.fields) out.push_back(f.name);
    return out;
}

// A source over `inner` whose rows `Rows` reads and passes through `fn`.
template <class Rows>
class InnerSource final : public dataframe::Source {
   public:
    InnerSource(dataframe::LazyFrame inner, dataframe::Schema schema,
                FrameFn fn, FrameFn shape)
        : inner_(std::move(inner)),
          schema_(std::move(schema)),
          fn_(dstd::make_shared<FrameFn>(std::move(fn))),
          shape_(shape ? dstd::make_shared<FrameFn>(std::move(shape)) : fn_) {}

    dataframe::Schema schema() const override { return schema_; }
    // The rows carry the columns the inner scan returned beyond its schema.
    bool undeclared_columns() const override { return true; }
    bool has_open_columns() const override {
        return Rows::STREAMS &&
               (dataframe::lazy_internal::is_untyped(schema_.fields) ||
                dataframe::lazy_internal::can_vary(inner_));
    }

    // `lf`, a plan over this source, with `asked` named at the scan inside it.
    dstd::Result<dstd::Optional<dataframe::LazyFrame>> named(
        const dataframe::LazyFrame& lf,
        dstd::Span<const dstd::String> asked) const {
        auto inner = detail::name_scan_columns(inner_, asked, false);
        if (!inner || !*inner) return inner;
        if (auto loaded = dataframe::load_schema(**inner); !loaded)
            return loaded.error();
        const dstd::Vector<dstd::String> has = field_names(schema_);
        dataframe::Schema schema = schema_;
        dstd::Vector<dstd::String> added;
        for (const dataframe::Field& f : (*inner)->output_schema().fields) {
            if (std::find(asked.begin(), asked.end(), f.name) == asked.end())
                continue;
            if (std::find(has.begin(), has.end(), f.name) != has.end())
                return dstd::nullopt;
            schema.fields.push_back(f);
            added.push_back(f.name);
        }
        dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> all;
        for (const auto& f : schema.fields) all.emplace_back(f.name, f.type.id);
        // The rows can lack a field that no record holds, and frame_ids()
        // reads rows that lack a column by position. A field that `fn` takes
        // away is no field of its rows, so it gets no nulls.
        const auto whole = [&all, &added](const dstd::SharedPtr<FrameFn>& fn) {
            return [fn, all, added](dataframe::DataFrame f)
                       -> dstd::Result<dataframe::DataFrame> {
                dstd::Vector<dstd::String> held;
                for (const dstd::String& name : added)
                    if (f.column_index(name) >= 0) held.push_back(name);
                auto made = (*fn)(std::move(f));
                if (!made || made->names.empty()) return made;
                for (const dstd::String& name : held)
                    if (made->column_index(name) < 0)
                        return common::make_error<
                            "View::duql a step takes the column {} away">(
                            common::ErrorCode::NotFound, name);
                return aligned(std::move(*made), all);
            };
        };
        const auto keep = [](const dataframe::LazyFrame&) {
            return dstd::Optional<dataframe::LazyFrame>{};
        };
        return dataframe::detail::rebase_wider(
            lf,
            dstd::make_shared<InnerSource>(
                std::move(**inner), std::move(schema), whole(fn_),
                shape_ == fn_ ? FrameFn{} : FrameFn(whole(shape_))),
            keep, keep);
    }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        dataframe::ScanResult r;
        r.cursor = dstd::make_unique<Rows>(
            dataframe::detail::within_budget(inner_, req.memory_budget), fn_,
            shape_, req.projection,
            req.projection.empty() ? field_names(schema_) : req.projection);
        r.filters.assign(req.filters.size(), dataframe::Pushed::No);
        return r;
    }

    coro::CoroTask<dstd::Result<dstd::Optional<dataframe::DataFrame>>> no_rows()
        const override {
        auto reading = inner_.no_rows();
        auto read = co_await std::move(reading);
        if (!read || !*read) co_return read;
        auto made = (*shape_)(std::move(**read));
        if (!made) co_return made.error();
        if (made->names.empty())
            co_return dstd::Optional<dataframe::DataFrame>{};
        co_return dstd::Optional<dataframe::DataFrame>(made->slice(0, 0));
    }

   private:
    dataframe::LazyFrame inner_;
    dataframe::Schema schema_;
    dstd::SharedPtr<FrameFn> fn_;
    // What stands in for `fn_` over no rows, else `fn_`.
    dstd::SharedPtr<FrameFn> shape_;
};

// Rows of `inner`, collected, then passed through `finish` before any op
// above reads them.
class FinishRows final : public dataframe::Cursor {
   public:
    static constexpr bool STREAMS = false;
    FinishRows(dataframe::LazyFrame inner, dstd::SharedPtr<FrameFn> finish,
               const dstd::SharedPtr<FrameFn>&,
               // types
               dstd::Vector<dstd::String> projection,
               // types
               dstd::Vector<dstd::String> declared)
        : inner_(std::move(inner)),
          finish_(std::move(finish)),
          projection_(std::move(projection)),
          declared_(std::move(declared)) {}

    coro::CoroTask<dataframe::MorselResult> next(
        std::int64_t max_rows) override {
        if (!rows_) {
            // GCC 12 destroys a temporary built inside co_await twice.
            auto collecting = inner_.collect();
            auto collected = co_await std::move(collecting);
            if (!collected) co_return collected.error();
            auto joining = dataframe::join_chunks(std::move(*collected));
            auto joined = co_await std::move(joining);
            if (!joined) co_return joined.error();
            auto finished = (*finish_)(std::move(*joined));
            if (!finished) co_return finished.error();
            dataframe::DataFrame f = std::move(*finished);
            if (!projection_.empty()) {
                auto selected = f.select(projection_);
                if (!selected) co_return selected.error();
                f = std::move(*selected);
            }
            intern_ = dstd::make_shared<dftracer::utils::dstd::StringIntern>();
            frame_ids(f, declared_, *intern_, ids_);
            auto scanned = detail::scan_projected(std::move(f), {});
            if (!scanned) co_return scanned.error();
            rows_ = std::move(*scanned);
        }
        auto next_task = rows_->next(max_rows);
        auto m = co_await std::move(next_task);
        if (m && *m) {
            (*m)->dyn_state().name_ids = ids_;
            (*m)->dyn->intern = intern_;
        }
        co_return m;
    }

   private:
    dataframe::LazyFrame inner_;
    dstd::SharedPtr<FrameFn> finish_;
    dstd::Vector<dstd::String> projection_;
    dstd::Vector<dstd::String> declared_;
    dstd::UniquePtr<dataframe::Cursor> rows_;
    dstd::SharedPtr<dftracer::utils::dstd::StringIntern> intern_;
    dstd::Vector<std::uint32_t> ids_;
};

using FinishSource = InnerSource<FinishRows>;

// `map` over `f`, with a UDF in it polling the cancel of the task that reads.
dstd::Result<dataframe::DataFrame> map_batch(const FrameFn& map,
                                             dataframe::DataFrame f,
                                             coro::CancelView cancel) {
    const dataframe::UdfCancelScope scope(cancel);
    return map(std::move(f));
}

// Rows of `inner`, each batch passed through `map` as it streams.
class MapRows final : public detail::StreamedRows<MapRows> {
   public:
    static constexpr bool STREAMS = true;
    MapRows(const dataframe::LazyFrame& inner, dstd::SharedPtr<FrameFn> map,
            dstd::SharedPtr<FrameFn> shape,
            dstd::Vector<dstd::String> projection,
            dstd::Vector<dstd::String> declared)
        // The types of the rows behind a limit are not learned before they run.
        : StreamedRows(
              dataframe::lazy_internal::stream_typed(
                  inner, 0, dataframe::lazy_internal::has_limit(inner)),
              std::move(projection)),
          map_(std::move(map)),
          shape_(std::move(shape)),
          declared_(std::move(declared)) {}

    dstd::Result<dataframe::DataFrame> transform(dataframe::DataFrame f,
                                                 coro::CancelView cancel) {
        const FrameFn& step = f.num_rows() == 0 ? *shape_ : *map_;
        return map_batch(step, std::move(f), cancel);
    }

    void ids_of(const dataframe::DataFrame& f,
                dftracer::utils::dstd::StringIntern& intern,
                dstd::Vector<std::uint32_t>& ids) {
        frame_ids(f, declared_, intern, ids);
    }

   private:
    dstd::SharedPtr<FrameFn> map_;
    dstd::SharedPtr<FrameFn> shape_;
    dstd::Vector<dstd::String> declared_;
};

using MapSource = InnerSource<MapRows>;

}  // namespace

dstd::Result<dstd::Optional<dataframe::LazyFrame>> name_past_steps(
    const dataframe::LazyFrame& lf, dstd::Span<const dstd::String> asked) {
    const dataframe::Source* source = dataframe::detail::plan_source(lf).get();
    if (const auto* map = dynamic_cast<const MapSource*>(source))
        return map->named(lf, asked);
    if (const auto* finish = dynamic_cast<const FinishSource*>(source))
        return finish->named(lf, asked);
    return dstd::nullopt;
}

// `f` with the columns `in` names, in order; one its rows lack is null.
dstd::Result<dataframe::DataFrame> aligned(
    dataframe::DataFrame f,
    dstd::Span<const dstd::Pair<dstd::String, dataframe::TypeId>> in) {
    bool same = f.names.size() == in.size();
    for (std::size_t i = 0; same && i < in.size(); ++i)
        same = f.names[i] == in[i].first;
    if (same) return f;
    dataframe::DataFrame out;
    const std::int64_t n = f.num_rows();
    for (const auto& [name, type] : in) {
        out.names.emplace_back(name);
        const auto it = std::find(f.names.begin(), f.names.end(), name);
        if (it != f.names.end()) {
            out.columns.push_back(
                f.columns[static_cast<std::size_t>(it - f.names.begin())]
                    .share());
            continue;
        }
        const bool scalar = type != dataframe::TypeId::Unknown &&
                            type != dataframe::TypeId::List &&
                            type != dataframe::TypeId::Struct;
        DFTRACER_UTILS_TRY(dataframe::Series none,
                           scalar ? dataframe::try_nulls(type, n)
                                  : dataframe::try_untyped_nulls(n));
        out.columns.push_back(std::move(none));
    }
    for (std::size_t i = 0; i < f.names.size(); ++i)
        if (std::none_of(in.begin(), in.end(), [&](const auto& c) {
                return c.first == f.names[i];
            })) {
            out.names.emplace_back(f.names[i]);
            out.columns.push_back(f.columns[i].share());
        }
    return out;
}

namespace {

// One row per group of `inner`'s rows, folded by a GroupFold as they
// stream.
class FoldSource final : public dataframe::Source {
   public:
    FoldSource(dataframe::LazyFrame inner, dataframe::Schema schema,
               dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in,
               dstd::Vector<dataframe::DataType> key_types,
               dstd::Vector<dataframe::query::FoldAgg> aggs)
        : inner_(std::move(inner)),
          schema_(std::move(schema)),
          in_(std::move(in)),
          key_types_(std::move(key_types)),
          aggs_(std::move(aggs)) {}

    dataframe::Schema schema() const override { return schema_; }
    bool has_open_columns() const override { return false; }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        return detail::scan_rows<Rows>(*this, req);
    }

    coro::CoroTask<dstd::Result<dstd::Optional<dataframe::DataFrame>>> no_rows()
        const override {
        auto reading = inner_.no_rows();
        auto read = co_await std::move(reading);
        if (!read || !*read) co_return read;
        dataframe::query::GroupFold fold(key_types_, aggs_);
        auto rows = aligned(std::move(**read), in_);
        if (!rows) co_return rows.error();
        auto added = fold.add(std::move(*rows));
        if (!added) co_return added.error();
        dstd::Vector<dstd::String> names;
        for (const auto& f : schema_.fields) names.push_back(f.name);
        auto made = fold.finish(std::move(names));
        if (!made) co_return made.error();
        co_return dstd::Optional<dataframe::DataFrame>(made->slice(0, 0));
    }

   private:
    // Whether the fold keeps values of a column whose type can change. An
    // arg_min or arg_max compares the exact values of each block.
    bool keeps_open_values() const {
        const auto is_open = [&](std::int32_t i) {
            return i >= 0 && in_[static_cast<std::size_t>(i)].second ==
                                 dataframe::TypeId::Unknown;
        };
        for (std::size_t k = 0; k < key_types_.size(); ++k)
            if (is_open(static_cast<std::int32_t>(k))) return true;
        return std::ranges::any_of(
            aggs_, [&](const dataframe::query::FoldAgg& a) {
                return a.op != dataframe::query::FoldOp::Argmin &&
                       a.op != dataframe::query::FoldOp::Argmax &&
                       (is_open(a.in) || std::ranges::any_of(a.args, is_open));
            });
    }

    class Rows final : public dataframe::Cursor {
       public:
        Rows(const FoldSource& src, const dataframe::ScanRequest& req)
            : batches_(dataframe::lazy_internal::stream_typed(
                  dataframe::detail::within_budget(src.inner_,
                                                   req.memory_budget),
                  0, src.keeps_open_values())),
              fold_(src.key_types_, src.aggs_),
              in_(src.in_),
              projection_(req.projection) {
            for (const auto& f : src.schema_.fields) names_.push_back(f.name);
            for (std::size_t i = 0; i < src.aggs_.size(); ++i) {
                const auto op = src.aggs_[i].op;
                if (op == dataframe::query::FoldOp::Argmin ||
                    op == dataframe::query::FoldOp::Argmax)
                    winners_.push_back(src.key_types_.size() + i);
            }
        }

        coro::CoroTask<dataframe::MorselResult> next(
            std::int64_t max_rows) override {
            if (!rows_) {
                if (std::exchange(folded_, true))
                    co_return dataframe::MorselResult(dstd::nullopt);
                for (;;) {
                    auto batch = co_await batches_.next();
                    if (!batch) break;
                    if (!*batch) co_return batch->error();
                    auto rows = aligned(std::move(**batch), in_);
                    if (!rows) co_return rows.error();
                    auto added = fold_.add(std::move(*rows));
                    if (!added) co_return added.error();
                }
                auto finished = fold_.finish(std::move(names_));
                if (!finished) co_return finished.error();
                dataframe::DataFrame f = std::move(*finished);
                for (const auto i : winners_)
                    if (f.columns[i].is_json())
                        f.columns[i] = detail::typed_winners(f.columns[i]);
                auto scanned =
                    detail::scan_projected(std::move(f), projection_);
                if (!scanned) co_return scanned.error();
                rows_ = std::move(*scanned);
            }
            auto next_task = rows_->next(max_rows);
            co_return co_await std::move(next_task);
        }

       private:
        coro::AsyncGenerator<dstd::Result<dataframe::DataFrame>> batches_;
        dataframe::query::GroupFold fold_;
        dstd::Vector<std::size_t> winners_;
        dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in_;
        dstd::Vector<dstd::String> names_;
        dstd::Vector<dstd::String> projection_;
        dstd::UniquePtr<dataframe::Cursor> rows_;
        bool folded_ = false;
    };

    dataframe::LazyFrame inner_;
    dataframe::Schema schema_;
    dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in_;
    dstd::Vector<dataframe::DataType> key_types_;
    dstd::Vector<dataframe::query::FoldAgg> aggs_;
};

}  // namespace

FrameFn typed_columns(dstd::Vector<dataframe::Field> made) {
    return [made = std::move(made)](
               dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
        for (const dataframe::Field& field : made) {
            auto column = dataframe::lazy_internal::null_column_of(
                field, 0, "duql", "the step has no rows");
            if (!column) return dataframe::DataFrame{};
            auto with = f.with_column(field.name, *column);
            if (!with) return with.error();
            f = std::move(*with);
        }
        return f;
    };
}

dataframe::LazyFrame finish_source(dataframe::LazyFrame inner,
                                   dataframe::Schema schema, FrameFn finish,
                                   FrameFn shape) {
    return dataframe::LazyFrame::scan(
        dstd::make_shared<FinishSource>(std::move(inner), std::move(schema),
                                        std::move(finish), std::move(shape)));
}

dataframe::LazyFrame map_source(dataframe::LazyFrame inner,
                                dataframe::Schema schema, FrameFn map,
                                FrameFn shape) {
    return dataframe::LazyFrame::scan(dstd::make_shared<MapSource>(
        std::move(inner), std::move(schema), std::move(map), std::move(shape)));
}

dataframe::LazyFrame fold_source(
    dataframe::LazyFrame inner, dataframe::Schema schema,
    dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in,
    dstd::Vector<dataframe::DataType> key_types,
    dstd::Vector<dataframe::query::FoldAgg> aggs) {
    return dataframe::LazyFrame::scan(dstd::make_shared<FoldSource>(
        std::move(inner), std::move(schema), std::move(in),
        std::move(key_types), std::move(aggs)));
}

}  // namespace dftracer::utils::trace::views::duql_detail
