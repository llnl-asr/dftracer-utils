// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os_error.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/fields.h>
#include <dftracer/utils/duql/pipeline.h>
#include <dftracer/utils/duql/syntax/parser.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/plan/rowsets.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/source.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_duql_internal.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <dftracer/utils/trace/views/view_scan.h>
#include <dftracer/utils/trace/views/view_source.h>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <tuple>
#include <utility>

namespace dftracer::utils::trace::views {

namespace duql_detail {

Applier::Applier(
    View v, const trace::index::RecordSchema& schema, const Ctx& ctx,
    Reads reads, dstd::SharedPtr<const detail::BuildStep> step,
    dstd::Vector<std::size_t> collected, bool main, Joined joined,
    dstd::Optional<dstd::Vector<dataframe::query::VectorColumn>> frame)
    : collected_(std::move(collected)),
      main_(main),
      v_(std::move(v)),
      schema_(schema),
      roles_(ctx.roles),
      ctx_(ctx),
      step_(std::move(step)),
      fields_(std::move(reads.fields)),
      arrays_(std::move(reads.arrays)),
      scalars_(std::move(reads.scalars)),
      objects_(std::move(reads.objects)),
      ordered_(std::move(reads.ordered)),
      joined_(std::move(joined)),
      closed_(reads.closed),
      pivots_(reads.pivots) {
    if (!frame) {
        columns_from_view(true);
        return;
    }
    cols_ = std::move(*frame);
    scan_ = false;
    blocker_ = "from";
}

Status Applier::status() const {
    if (tree_error_) return *tree_error_;
    return v_.status();
}

Status Applier::apply(const duql::PipelineStage& stage) {
    const Status done =
        std::visit([this](const auto& s) { return this->stage(s); }, stage);
    const bool ok = done.has_value();
    const auto* distinct = std::get_if<duql::PipelineDistinct>(&stage);
    if (std::holds_alternative<duql::PipelineSelect>(stage) ||
        std::holds_alternative<duql::PipelineGroup>(stage) ||
        std::holds_alternative<duql::PipelinePivot>(stage) ||
        (distinct && !distinct->items.empty()))
        has_scan_rows_ = false;
    if (auto kept = status(); !kept) return kept;
    if (!ok) return done;
    dstd::Vector<dstd::String> rest;
    for (const auto& c : cols_)
        if (!c.quant && !c.lookup && !c.call && !c.index && !c.list && !c.term)
            rest.push_back(c.name);
    if (rest.size() != cols_.size()) return keep(std::move(rest));
    return {};
}

Status Applier::finish_columns(bool for_union) {
    if (scan_ && !detail::scan_plan_of(v_)->ordered)
        v_ = ctx_.order(v_, columns_source_.get());
    return drop_hidden(
        [for_union, args_fallback = schema_.args_fallback](dstd::StringView n) {
            const bool is_kept =
                for_union &&
                (!args_fallback ||
                 common::has_args_prefix(detail::select_source_field(n)));
            return detail::is_own_token(n) && !is_kept;
        });
}

Status Applier::drop_hidden(dstd::Function<bool(dstd::StringView)> is_dropped) {
    dstd::Vector<dstd::String> kept = names();
    const bool has_members = std::any_of(
        cols_.begin(), cols_.end(),
        [](const auto& c) { return !detail::member_object(c.name).empty(); });
    std::erase_if(kept, [&is_dropped](const auto& n) { return is_dropped(n); });
    if (kept.size() != cols_.size())
        if (auto done = keep(std::move(kept)); !done) return done;
    if (!has_members) return {};
    map_rows(
        [is_dropped = std::move(is_dropped)](
            dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
            dataframe::DataFrame out;
            for (std::size_t i = 0; i < f.names.size(); ++i) {
                if (is_dropped(f.names[i].view())) continue;
                out.names.push_back(std::move(f.names[i]));
                out.columns.push_back(std::move(f.columns[i]));
            }
            return out;
        },
        cols_, "drop the fields of root objects");
    return {};
}

const dstd::Vector<SchemaLeaf>& Applier::tree() {
    if (!tree_) {
        auto leaves = detail::scan::catalog_tree(detail::scan_plan_of(v_), true,
                                                 joined_.traces);
        if (leaves) {
            tree_ = std::move(*leaves);
        } else {
            tree_error_ = leaves.error();
            tree_.emplace();
        }
    }
    return *tree_;
}

bool Applier::is_array(dstd::StringView field) const {
    return std::find(arrays_.begin(), arrays_.end(), field) != arrays_.end();
}

bool Applier::is_json(dstd::StringView column) const {
    const dstd::String name = common::decode_column_key(column, false);
    const dstd::StringView key = name;
    for (const auto& spec : schema_.fields)
        if (spec.type == trace::index::FieldType::Json &&
            (key == spec.name || key == spec.path ||
             (schema_.args_fallback && key.starts_with("args.") &&
              key.substr(5) == spec.name)))
            return true;
    return false;
}

dataframe::TypeId Applier::observed(dstd::StringView name) {
    if (!index_types_) {
        index_types_.emplace();
        for (const auto& l : tree())
            index_types_->emplace(l.path, observed_type(l.type));
    }
    const auto it = index_types_->find(dotted(name));
    return it == index_types_->end() ? dataframe::TypeId::Unknown : it->second;
}

namespace {

// Whether a group or window of `p` or of a union's other pipeline runs a UDAF.
bool calls_udaf(const duql::Pipeline& p) {
    for (const auto& stage : p.stages) {
        if (const auto* g = std::get_if<duql::PipelineGroup>(&stage))
            for (const auto& a : g->aggs)
                if (a.fn == duql::AggFn::Udaf) return true;
        if (const auto* w = std::get_if<duql::PipelineWindow>(&stage))
            for (const auto& c : w->calls)
                if (c.fn == duql::WinFn::Udaf) return true;
        if (const auto* u = std::get_if<duql::PipelineUnion>(&stage))
            if (calls_udaf(*u->other)) return true;
    }
    return false;
}

// Whether the rows of `p` have the columns of its trace.
bool keeps_trace_columns(const duql::Pipeline& p) {
    return p.input.kind != duql::InputKind::Side && p.scan_select.empty() &&
           std::none_of(p.stages.begin(), p.stages.end(), sets_columns);
}

// Appends the traces that the unions of `stages` add to the rows of a trace
// read under `schema`.
Status add_union_traces(const Ctx& ctx,
                        dstd::Span<const duql::PipelineStage> stages,
                        const trace::index::RecordSchema& schema,
                        dstd::Vector<detail::ScanPlan>& traces) {
    for (const auto& stage : stages) {
        if (sets_columns(stage)) break;
        const auto* u = std::get_if<duql::PipelineUnion>(&stage);
        if (!u || !keeps_trace_columns(*u->other)) continue;
        const View other = ctx.input(u->other->input);
        if (auto kept = other.status(); !kept) return kept.error();
        const trace::index::RecordSchema& theirs = ctx.schema(other);
        if (theirs.decoder == schema.decoder &&
            theirs.args_fallback == schema.args_fallback)
            traces.push_back(detail::scan_plan_of(other));
        if (auto done = add_union_traces(ctx, u->other->stages, schema, traces);
            !done)
            return done;
    }
    return {};
}

}  // namespace

bool sets_columns(const duql::PipelineStage& stage) {
    const auto* distinct = std::get_if<duql::PipelineDistinct>(&stage);
    return std::holds_alternative<duql::PipelineSelect>(stage) ||
           std::holds_alternative<duql::PipelineGroup>(stage) ||
           std::holds_alternative<duql::PipelinePivot>(stage) ||
           std::holds_alternative<duql::PipelineCallTree>(stage) ||
           (distinct && !distinct->items.empty());
}

dstd::Result<Built> build(const Ctx& ctx, const duql::Pipeline& p,
                          dstd::Vector<dstd::String>& lines, bool main,
                          bool ordered, const Joined* in_union) {
    View v = ctx.input(p.input);
    if (auto kept = v.status(); !kept) return kept.error();
    const bool is_side = !main || in_union;
    if ((ordered ||
         (p.stages.empty() && (is_side || !p.scan_select.empty()))) &&
        p.input.kind != duql::InputKind::Side)
        v = ctx.order(v, nullptr);
    dstd::Optional<dstd::Vector<dataframe::query::VectorColumn>> side_cols;
    if (p.input.kind == duql::InputKind::Side) {
        const std::size_t i = p.input.side;
        side_cols = ctx.sides->columns[i];
        dataframe::Schema schema;
        for (const auto& c : *side_cols)
            schema.fields.push_back(
                dataframe::Field{dstd::String(c.name), c.type, true});
        v = v.with_lazy(side_source(main ? ctx.sides : nullptr, ctx.sides, i,
                                    std::move(schema)));
        lines.push_back(dstd::fmt<"from {}{}">(
            ctx.sides->program.sides[i].name,
            ctx.sides->stored[i] ? " (rows stored in the index)"
                                 : " (its side runs when the query executes)"));
    }
    dstd::Vector<std::size_t> reads;
    term_reads(p, reads);
    dstd::Vector<std::size_t> sets;
    set_reads(p, sets);
    dstd::SharedPtr<detail::BuildStep> step;
    if (!reads.empty() || !sets.empty()) {
        struct Once {
            std::mutex mu;
            std::atomic<bool> prepared{false};
            dstd::Optional<Pushdown> keys;
        };
        auto once = dstd::make_shared<Once>();
        step = dstd::make_shared<detail::BuildStep>();
        step->run = [once, strong = main ? ctx.sides : nullptr,
                     weak = dstd::WeakPtr<Sides>(ctx.sides),
                     pipeline = &p](dstd::Optional<duql::Query> query)
            -> dstd::Result<dstd::Optional<duql::Query>> {
            if (!once->prepared.load(std::memory_order_acquire)) {
                const auto lock = lock_side(once->mu);
                if (!once->prepared.load(std::memory_order_relaxed)) {
                    dstd::SharedPtr<Sides> sides = strong;
                    if (!sides) {
                        auto owned = owner(weak);
                        if (!owned) return owned.error();
                        sides = std::move(*owned);
                    }
                    auto keys = sides->prepare(*pipeline);
                    if (!keys) return keys.error();
                    once->keys = std::move(*keys);
                    once->prepared.store(true, std::memory_order_release);
                }
            }
            return pushed(*once->keys, std::move(query));
        };
        v = ctx.with_step(v, step);
        for (const auto i : reads)
            lines.push_back(dstd::fmt<"reads {} before the scan">(
                ctx.sides->program.sides[i].name));
        for (const auto i : sets)
            if (std::find(reads.begin(), reads.end(), i) == reads.end())
                lines.push_back(
                    dstd::fmt<"reads the distinct rows of {} before the scan">(
                        ctx.sides->program.sides[i].name));
    }
    if (p.filter) {
        lines.push_back(dstd::fmt<"scan filter: {} (pushed)">(p.filter_text));
        v = v.filter(
            duql::detail::QueryAccess::from_node(duql::clone(*p.filter)));
    }
    each_pushed(p, [&](const duql::Term&, const duql::TField& f,
                       const duql::TLookup& l, const duql::Term*) {
        lines.push_back(dstd::fmt<"scan filter: {} in (keys of {}) (pushed)">(
            f.base, l.name));
    });
    const trace::index::RecordSchema& records = ctx.schema(v);
    const bool is_open = keeps_trace_columns(p);
    Joined share;
    if (in_union && is_open) share = *in_union;
    if (!side_cols && p.scan_select.empty())
        if (auto done = add_union_traces(ctx, p.stages, records, share.traces);
            !done)
            return done.error();
    const bool by_path =
        records.decoder == dftracer::utils::trace::index::Decoder::Path;
    const auto added = [&](const duql::PipelineStage& stage) {
        const auto* l = std::get_if<duql::PipelineLookup>(&stage);
        return l ? lookup_columns(ctx, *l, records.args_fallback)
                 : dstd::Vector<dstd::String>();
    };
    Reads fields = referenced_fields(p.stages, added, by_path);
    if (in_union && is_open) {
        Reads later =
            referenced_fields(share.later, added, by_path, fields.defined);
        if (records.args_fallback)
            for (auto* names : {&later.fields, &later.arrays, &later.scalars,
                                &later.objects, &later.ordered})
                for (dstd::String& f : *names)
                    if (f != "args")
                        f = detail::canonical_row_column_name(f, by_path);
        fields.add(later);
    }
    if (!p.scan_select.empty()) {
        lines.push_back(dstd::fmt<"scan select: {}">(joined(p.scan_select)));
        dstd::Vector<dstd::String> select;
        dstd::Optional<dstd::Vector<SchemaLeaf>> tree;
        for (const auto& f : p.scan_select) {
            const bool array =
                std::find(fields.arrays.begin(), fields.arrays.end(),
                          dstd::String(f)) != fields.arrays.end();
            if (!array && p.stages.empty() &&
                detail::row_column_type(f) != dataframe::TypeId::Unknown) {
                select.push_back(dstd::String(f));
                continue;
            }
            if (!tree) {
                auto leaves = detail::catalog_leaves(v);
                if (!leaves) return leaves.error();
                tree = std::move(*leaves);
            }
            auto columns =
                scan_reads(*tree, dstd::String(f), array, fields.arrays,
                           records.args_fallback, false,
                           detail::row_key_source(f, by_path).kind ==
                               detail::RowKeySource::Kind::Arg);
            // With no stage to read its members, an object is one column.
            // scan_reads may have added the name to the arrays.
            const bool is_list =
                std::find(fields.arrays.begin(), fields.arrays.end(),
                          dstd::String(f)) != fields.arrays.end();
            if (p.stages.empty() && !is_list && columns.size() > 1)
                columns = {dstd::String(f)};
            // The column of a bare name also holds the values of the root.
            const bool is_arg_only =
                !records.args_fallback || common::has_args_prefix(f) ||
                !lists_field(*tree, f, false, records.args_fallback);
            if (columns.size() == 1 && !is_list && is_arg_only &&
                std::find(fields.ordered.begin(), fields.ordered.end(), f) !=
                    fields.ordered.end())
                columns.push_back(detail::lost_token(
                    detail::canonical_row_column_name(columns[0], by_path)));
            for (auto& c : columns)
                if (std::find(select.begin(), select.end(), c) == select.end())
                    select.push_back(std::move(c));
        }
        v = v.select(std::move(select));
        fields.fields.clear();
    }
    if (p.stages.empty() && !in_union) {
        if (auto loaded = dataframe::load_schema(v.lazy()); !loaded)
            return loaded.error();
        dstd::Vector<dataframe::query::VectorColumn> cols;
        for (const auto& f : v.output_schema().fields)
            cols.push_back({dstd::String(f.name), f.type});
        return Built{std::move(v), std::move(cols)};
    }
    const trace::index::RecordSchema& schema = ctx.schema(v);
    Applier a(std::move(v), schema, ctx, std::move(fields), step, reads, main,
              std::move(share), std::move(side_cols));
    if (auto kept = a.status(); !kept) return kept.error();
    if (!p.scan_select.empty()) a.selected_at_scan();
    if (in_union) a.set_in_union();
    for (std::size_t i = 0; i < p.stages.size(); ++i) {
        a.set_later_stages(
            dstd::Span<const duql::PipelineStage>(p.stages).subspan(i + 1));
        if (auto done = a.apply(p.stages[i]); !done) return done.error();
    }
    if (in_union)
        if (auto done = a.end_scan("union"); !done) return done.error();
    if (auto done = a.finish_columns(in_union && is_open); !done)
        return done.error();
    if (auto kept = a.status(); !kept) return kept.error();
    for (auto& l : a.lines) lines.push_back(std::move(l));
    dstd::Vector<dataframe::query::VectorColumn> cols = a.columns();
    return Built{std::move(a).take(), std::move(cols)};
}

}  // namespace duql_detail

using namespace duql_detail;

View detail::view_of(detail::ScanPlan plan) { return View(std::move(plan)); }

detail::ScanPlan detail::scan_plan_of(const View& v) { return v.plan_; }

dstd::Result<dstd::Optional<dataframe::LazyFrame>> detail::name_scan_columns(
    const dataframe::LazyFrame& lf, dstd::Span<const dstd::String> asked,
    bool held_only) {
    using Named = dstd::Result<dstd::Optional<dataframe::LazyFrame>>;
    const auto none = [](const dstd::Error& cause) -> Named {
        if (dstd::is_os_exhausted(cause)) return cause;
        return dstd::nullopt;
    };
    const auto* src = dynamic_cast<const ViewSource*>(
        dataframe::detail::plan_source(lf).get());
    if (!src && !held_only) return name_past_steps(lf, asked);
    if (!src || !src->undeclared_columns()) return dstd::nullopt;
    const detail::ScanPlan& plan = src->scan_plan();
    if (plan->table || !plan->select.empty()) return dstd::nullopt;
    if (auto resolved = detail::resolve_record_schema(*plan); !resolved)
        return none(resolved.error());
    const bool by_path = detail::plan_by_path(*plan);
    // A held name is read from a catalog, so only a name a scan can give as a
    // column, and only a plan whose rows can hold one, is worth building it.
    if (held_only) {
        if (!dataframe::detail::carries_rest(lf)) return dstd::nullopt;
        if (std::none_of(
                asked.begin(), asked.end(), [&](dstd::StringView name) {
                    return detail::canonical_row_column_name(name, by_path) ==
                           name;
                }))
            return dstd::nullopt;
    }
    // A name that ends in the suffix of a join is the column of the right
    // side that the join renames, so both sides name its base: the indexed
    // plan lists the base on each side and the suffix takes the right one.
    // Under a join, a name the left side does not hold is a column of the
    // right side, as the indexed plan reads it, so the right plan names it.
    const bool joined =
        !held_only && dataframe::detail::joins_right_columns(lf);
    dstd::Vector<dstd::String> names;
    dstd::Vector<dstd::String> at_right;
    dstd::Vector<dstd::String> bases;
    for (const dstd::String& name : asked) {
        auto base = held_only ? dstd::Optional<dstd::String>{}
                              : dataframe::detail::join_suffixed_base(lf, name);
        if (base) {
            if (auto loaded = dataframe::detail::load_names(lf); !loaded)
                return loaded.error();
            const dstd::Vector<dstd::String> has = lf.schema();
            if (std::find(has.begin(), has.end(), *base) != has.end())
                return dstd::nullopt;
            at_right.push_back(*base);
            bases.push_back(*base);
        }
        // The name itself may also be a column that the right side holds
        // under that very spelling.
        for (const dstd::String* put : {base ? &*base : &name, &name})
            if (std::find(names.begin(), names.end(), *put) == names.end())
                names.push_back(*put);
    }
    // The suffix goes on a right column only where the left side holds the
    // name, so the catalogs say whether a name is a column of the left side.
    if (held_only || joined || !at_right.empty())
        if (auto ensured = scan::ensure_catalog(plan); !ensured)
            return none(ensured.error());
    const auto bare = scan::file_without_catalog(plan);
    if (!bare) return none(bare.error());
    if (held_only && *bare) return dstd::nullopt;
    if (*bare && !at_right.empty()) return dstd::nullopt;
    // An index built since `src` listed its columns lists them now.
    dataframe::Schema now;
    if (!*bare) {
        const ViewSource listed(plan);
        if (auto loaded = listed.load_schema(); !loaded) return loaded.error();
        now = listed.schema();
    }
    dstd::Vector<dataframe::Field> named = plan->named_columns;
    dstd::Vector<dstd::String> left_names;
    for (const dstd::String& name : names) {
        const bool is_base =
            std::find(bases.begin(), bases.end(), name) != bases.end();
        if (detail::canonical_row_column_name(name, by_path) != name) {
            if (held_only) continue;
            return dstd::nullopt;
        }
        if (*bare) {
            named.push_back(dataframe::Field{
                name, dataframe::scalar(dataframe::TypeId::Unknown), true});
            left_names.push_back(name);
            continue;
        }
        const auto listed = std::find_if(
            now.fields.begin(), now.fields.end(),
            [&](const dataframe::Field& f) { return f.name == name; });
        if (listed == now.fields.end()) {
            if (held_only) continue;
            if (joined && !is_base) {
                at_right.push_back(name);
                continue;
            }
            // A base the left side lacks is renamed by nothing.
            if (is_base) continue;
            // A field of only lists, or one no record holds: only the rows
            // tell its type, as without an index.
            named.push_back(dataframe::Field{
                name, dataframe::scalar(dataframe::TypeId::Unknown), true});
            left_names.push_back(name);
            continue;
        }
        named.push_back(*listed);
        left_names.push_back(name);
    }
    const bool left_changed = named.size() != plan->named_columns.size();
    if (!left_changed && at_right.empty()) return dstd::nullopt;
    detail::ScanPlan next =
        left_changed
            ? scan::name_columns(plan, std::move(named), plan->scalar_columns)
            : plan;
    if (next->error) return none(*next->error);
    names = std::move(left_names);
    // The columns the rebased plan scans, which a concat's other plan names
    // too. Without a new left column it keeps the source it had, whose list
    // may be older than the one a catalog built just now gives.
    dstd::Vector<dstd::String> scanned;
    const auto scans =
        left_changed ? dstd::SharedPtr<const dataframe::Source>(src->over(next))
                     : dataframe::detail::plan_source(lf);
    if (auto loaded = scans->load_schema(); !loaded) return loaded.error();
    for (const dataframe::Field& f : scans->schema().fields)
        scanned.push_back(f.name);
    // A concat's other plan names the same columns at its own scan. A join's
    // right plan (`join_right`) names the bases that the join suffixes.
    dstd::Optional<dstd::Error> failure;
    const auto readable = [&](dstd::Optional<dataframe::LazyFrame> other)
        -> dstd::Optional<dataframe::LazyFrame> {
        if (!other) return other;
        if (auto loaded = dataframe::load_schema(*other); !loaded) {
            failure = loaded.error();
            return dstd::nullopt;
        }
        return other;
    };
    const auto widen =
        [&](const dataframe::LazyFrame& other,
            bool join_right) -> dstd::Optional<dataframe::LazyFrame> {
        if (auto loaded = dataframe::detail::load_names(other); !loaded) {
            failure = loaded.error();
            return dstd::nullopt;
        }
        const dstd::Vector<dstd::String> has = other.schema();
        dstd::Vector<dstd::String> lacks;
        const auto want = [&](dstd::Span<const dstd::String> wanted) {
            for (const dstd::String& name : wanted)
                if (std::find(has.begin(), has.end(), name) == has.end() &&
                    std::find(lacks.begin(), lacks.end(), name) == lacks.end())
                    lacks.push_back(name);
        };
        want(join_right ? at_right : scanned);
        // A join in the other plan reads a name as the main plan does: a
        // column of its right side, or the right column that takes the
        // suffix, so it is asked for every name that was asked of the main.
        if (!join_right && dataframe::detail::joins_right_columns(other))
            want(asked);
        if (lacks.empty()) return readable(other);
        auto named_other = name_scan_columns(other, lacks, join_right);
        if (named_other) return readable(std::move(*named_other));
        failure = named_other.error();
        return dstd::nullopt;
    };
    auto wider = dataframe::detail::rebase_wider(
        lf, scans,
        [&](const dataframe::LazyFrame& other) { return widen(other, false); },
        [&](const dataframe::LazyFrame& other) { return widen(other, true); });
    if (failure) return *failure;
    return wider;
}

View detail::with_named_columns(const View& v,
                                dstd::Vector<dataframe::Field> columns,
                                dstd::Vector<dstd::String> scalar) {
    return v.reshape("select", [&](const detail::ScanPlan& p) {
        return scan::name_columns(p, std::move(columns), std::move(scalar));
    });
}

dstd::Result<dstd::Pair<View, dstd::Vector<dstd::String>>> View::duql_plan(
    dstd::StringView text, const duql::Params& params,
    duql::ExplainMode& mode) const {
    for (const NoCatalog policy : {NoCatalog::Stop, NoCatalog::Build}) {
        bool is_stopped = false;
        auto planned = duql_plan_typed(text, params, mode, policy, is_stopped);
        if (planned || !is_stopped) return planned;
    }
    // A missing file is the error of the run, not of the plan.
    bool is_stopped = false;
    return duql_plan_typed(text, params, mode, NoCatalog::Open, is_stopped);
}

dstd::Result<dstd::Pair<View, dstd::Vector<dstd::String>>>
View::duql_plan_typed(dstd::StringView text, const duql::Params& params,
                      duql::ExplainMode& mode, NoCatalog policy,
                      bool& is_stopped) const {
    if (auto kept = lf_.status(); !kept) return kept.error();
    if (auto resolved = detail::resolve_record_schema(*plan_); !resolved)
        return resolved.error();
    const auto build_catalog =
        [&is_stopped](const detail::ScanPlan& plan) -> dstd::Result<void> {
        auto built = detail::scan::ensure_catalog(plan);
        if (!built)
            is_stopped |=
                built.error().condition() == dstd::Condition::NotFound;
        return built;
    };
    if (policy == NoCatalog::Build)
        if (auto built = build_catalog(plan_); !built) return built.error();
    const trace::index::RecordSchema& schema =
        detail::plan_record_schema(*plan_);
    const auto is_plain_explain = [&mode](duql::ExplainMode written) {
        return (written == duql::ExplainMode::None ? mode : written) ==
               duql::ExplainMode::Plan;
    };
    Ctx ctx;
    ctx.roles = trace::index::duql_roles(schema);
    const duql::PluginCatalog plugins = registry_plugins();
    // The lookup keeps its own error and hands duql a plain one, which
    // replaces the compile error when the lookup is what failed.
    dstd::Optional<dstd::Error> leaves_failure;
    const duql::LeafPaths leaves =
        [&]() -> dstd::Expected<dstd::Vector<dstd::String>, duql::DuqlError> {
        auto fail = [&](dstd::Error cause) {
            leaves_failure = std::move(cause);
            duql::DuqlError error;
            error.message = "the leaf paths could not be read";
            return dstd::Unexpected(std::move(error));
        };
        const auto parsed = duql::syntax::parse(text);
        if (!parsed || !is_plain_explain(parsed->explain))
            if (auto ensured = detail::scan::ensure_catalog(plan_); !ensured)
                return fail(ensured.error());
        auto without = detail::scan::file_without_catalog(plan_);
        if (!without) return fail(without.error());
        if (*without)
            return fail(dstd::Error::from_format<
                        "View::duql wildcard paths expand against the "
                        "index's path catalog, which the index of {} does "
                        "not hold; build the full index (dftracer_index or "
                        "BatchIndexer) first">(
                common::ErrorCode::InvalidArgument, **without));
        auto tree = schema_tree();
        if (!tree) return fail(tree.error());
        dstd::Vector<dstd::String> out;
        for (const auto& l : *tree) out.emplace_back(l.path);
        return out;
    };
    auto p = duql::compile_program(text, params, &ctx.roles, schema.source,
                                   &plugins, &leaves);
    if (!p) {
        if (leaves_failure) return *leaves_failure;
        return refuse(p.error().format());
    }
    if (auto rejected = reject_resolved(*p); !rejected) return rejected.error();
    const bool only_explains = is_plain_explain(p->explain);
    if (only_explains) policy = NoCatalog::Open;
    if (policy == NoCatalog::Stop) ctx.lacks_types = &is_stopped;
    ctx.only_explains = only_explains;
    ctx.sides = dstd::make_shared<Sides>(std::move(*p));
    ctx.order = [](const View& in, const dataframe::Source* columns) {
        const auto* src = dynamic_cast<const ViewSource*>(
            dataframe::detail::plan_source(in.lazy()).get());
        if (!src || src->output() != TraceOutput::Events) return in;
        View out = in.reshape("duql", [](const detail::ScanPlan& s) {
            return detail::scan::ordered(s);
        });
        const auto* read = dynamic_cast<const ViewSource*>(columns);
        const auto* made = dynamic_cast<const ViewSource*>(
            dataframe::detail::plan_source(out.lazy()).get());
        if (!read || !made) return out;
        return out.with_lazy(dataframe::detail::rebase(
            out.lazy(), made->with_columns_of(*read)));
    };
    ctx.with_step = [](const View& in,
                       dstd::SharedPtr<const detail::BuildStep> step) {
        return in.reshape("duql", [&](const detail::ScanPlan& s) {
            auto next = dstd::make_shared<detail::ViewPlan>(*s);
            if (s->build_step) {
                // Chained duql calls keep both filters on the same scan.
                auto both = dstd::make_shared<detail::BuildStep>();
                both->run = [first = s->build_step,
                             step](dstd::Optional<duql::Query> query) {
                    return first->run(std::move(query)).and_then(step->run);
                };
                next->build_step = std::move(both);
            } else {
                next->build_step = step;
            }
            return detail::ScanPlan(std::move(next));
        });
    };
    ctx.input = [this, policy, &build_catalog](const duql::Input& in) -> View {
        switch (in.kind) {
            case duql::InputKind::Data: {
                // The query plans over a scan source of its own, so a schema
                // it reads before the auto index exists stays with it, and
                // the viewer reads its schema again once the index is there.
                const auto* src = dynamic_cast<const ViewSource*>(
                    dataframe::detail::plan_source(lf_).get());
                if (!src || src->output() != TraceOutput::Events) break;
                return View(
                    plan_,
                    dataframe::detail::rebase(
                        lf_, dstd::make_shared<ViewSource>(src->scan_plan())));
            }
            case duql::InputKind::All:
            case duql::InputKind::Side: {
                auto all = dstd::make_shared<detail::ViewPlan>();
                const auto kept = [](auto& plan) {
                    return std::tie(plan.files, plan.record_schema,
                                    plan.names_schema, plan.scanned_catalogs,
                                    plan.rollup_root, plan.views_root,
                                    plan.memory_budget, plan.cancelled,
                                    plan.scan_counter);
                };
                kept(*all) = kept(std::as_const(*plan_));
                all->all_records = true;
                return detail::view_of(std::move(all));
            }
            case duql::InputKind::File: {
                dstd::Path file(in.path);
                dstd::Path index = internal::determine_index_path(file);
                View v = View::from_file(std::move(file), std::move(index));
                if (policy != NoCatalog::Build) return v;
                auto built = build_catalog(v.plan_);
                return built ? v : v.failed(built.error());
            }
        }
        return *this;
    };
    ctx.schema = [](const View& v) -> const trace::index::RecordSchema& {
        return detail::plan_record_schema(*v.plan_);
    };
    Sides& sides = *ctx.sides;
    dstd::Vector<bool> needed(sides.program.sides.size(), false);
    dstd::Vector<std::size_t> reads;
    side_reads(sides.program.main, reads);
    for (const auto i : reads) needed[i] = true;
    for (std::size_t i = needed.size(); i-- > 0;) {
        if (!needed[i]) continue;
        dstd::Vector<std::size_t> more;
        side_reads(sides.program.sides[i].pipeline, more);
        for (const auto j : more) needed[j] = true;
    }
    dstd::Vector<std::size_t> asof;
    asof_reads(sides.program.main, asof);
    for (std::size_t i = 0; i < needed.size(); ++i)
        if (needed[i]) asof_reads(sides.program.sides[i].pipeline, asof);
    dstd::Vector<std::size_t> tables;
    dstd::Vector<std::size_t> sets;
    term_reads(sides.program.main, tables);
    set_reads(sides.program.main, sets);
    for (std::size_t i = 0; i < needed.size(); ++i)
        if (needed[i]) {
            term_reads(sides.program.sides[i].pipeline, tables);
            set_reads(sides.program.sides[i].pipeline, sets);
        }
    dstd::Vector<dstd::String> lines;
    for (std::size_t i = 0; i < needed.size(); ++i) {
        if (!needed[i]) continue;
        const duql::Side& side = sides.program.sides[i];
        dstd::Vector<dstd::String> side_lines;
        auto built =
            build(ctx, side.pipeline, side_lines, false,
                  std::find(asof.begin(), asof.end(), i) != asof.end());
        if (!built) return built.error();
        Built b = std::move(*built);
        // A plugin function may change between runs, so a side that calls one
        // is never stored in the lookup cache.
        bool plugin_call = false;
        duql::for_each_pipeline_term(side.pipeline, [&](const duql::Term& x) {
            const auto* c = std::get_if<duql::TCall>(&x.node);
            plugin_call = plugin_call || (c && c->fn == duql::Fn::Udf);
        });
        plugin_call = plugin_call || calls_udaf(side.pipeline);
        if (!plugin_call)
            sides.keys[i] =
                cache_key(*b.view.plan_, side.pipeline.input.kind, side.key);
        if (side.rowset) {
            for (const auto& f : plan_->files)
                sides.files[i].push_back(
                    {f.file_path,
                     f.index_path.empty()
                         ? internal::determine_index_path(f.file_path, "")
                         : f.index_path});
            const auto past = detail::is_past_pin(*plan_);
            if (!past.has_value()) return past.error();
            sides.stored[i] = !*past && trace::index::plan::has_stored_rowsets(
                                            sides.files[i]);
        }
        sides.views[i] = std::move(b.view);
        sides.columns[i] = std::move(b.cols);
        // A column whose type only the data gives (a dftracer arg) takes it
        // from the side's rows: all of them when a table reads them anyway,
        // its distinct rows for a key set, else the first TYPE_PROBE_ROWS, so
        // a joined side stays uncapped. A plain explain leaves it open.
        if (!only_explains &&
            std::any_of(sides.columns[i].begin(), sides.columns[i].end(),
                        [](const dataframe::query::VectorColumn& c) {
                            return c.type.id == dataframe::TypeId::Unknown;
                        })) {
            const bool table =
                std::find(tables.begin(), tables.end(), i) != tables.end();
            const bool set =
                std::find(sets.begin(), sets.end(), i) != sets.end();
            const auto frame = table ? sides.frame(i)
                               : set ? sides.key_frame(i)
                                     : sides.probe(i);
            if (!frame) return frame.error();
            for (auto& c : sides.columns[i])
                for (std::size_t k = 0; k < (*frame)->names.size(); ++k)
                    if (c.type.id == dataframe::TypeId::Unknown &&
                        dstd::StringView((*frame)->names[k]) == c.name) {
                        c.type = (*frame)->columns[k].data_type();
                        c.no_value = is_guess((*frame)->columns[k]);
                    }
        }
        dstd::String state("stored in the index");
        if (!sides.stored[i]) {
            auto cached = cache_state(sides.keys[i]);
            if (!cached) return cached.error();
            state = std::move(*cached);
        }
        lines.push_back(dstd::fmt<"side {}: from {}; {}">(
            side.name, input_text(side.pipeline.input, sides.program), state));
        if (!sides.stored[i])
            for (auto& l : side_lines) lines.push_back(dstd::fmt<"  {}">(l));
    }
    auto main = build(ctx, sides.program.main, lines, true);
    if (!main) return main.error();
    if (auto kept = main->view.status(); !kept) return kept.error();
    if (sides.program.explain != duql::ExplainMode::None)
        mode = sides.program.explain;
    return dstd::Pair<View, dstd::Vector<dstd::String>>{std::move(main->view),
                                                        std::move(lines)};
}

namespace {

// The explain text of a planned program: the duql steps one per line, then,
// for `explain analyze`, the plan as it ran.
dstd::Result<dstd::String> explain_text(
    const dstd::Pair<View, dstd::Vector<dstd::String>>& planned,
    duql::ExplainMode mode) {
    dstd::String out;
    for (const auto& l : planned.second) {
        out += l;
        out += '\n';
    }
    if (mode != duql::ExplainMode::Analyze) return out;
    auto ran =
        default_runtime().submit(planned.first.lazy().explain_analyze()).get();
    if (!ran) return ran.error();
    out += "run:\n";
    out += *ran;
    out += '\n';
    return out;
}

}  // namespace

View View::duql(dstd::StringView text, const duql::Params& params) const {
    duql::ExplainMode mode = duql::ExplainMode::None;
    auto planned = duql_plan(text, params, mode);
    if (!planned) return failed(planned.error());
    if (mode == duql::ExplainMode::None) return std::move(planned->first);
    // An `explain` prefix makes the query give its own plan, one row per line
    // in the column `plan`; `explain analyze` runs the plan to make it.
    auto said = explain_text(*planned, mode);
    if (!said) return failed(said.error());
    dstd::Vector<dstd::String> rows;
    dstd::StringView rest = *said;
    while (!rest.empty()) {
        const std::size_t end = rest.find('\n');
        rows.emplace_back(rest.substr(0, end));
        rest.remove_prefix(end == dstd::StringView::npos ? rest.size()
                                                         : end + 1);
    }
    dataframe::DataFrame frame;
    frame.names.emplace_back("plan");
    frame.columns.push_back(dataframe::Series::strings(
        dstd::Span<const dstd::String>(rows.data(), rows.size())));
    return planned->first.with_lazy(frame.lazy());
}

View View::duql(const duql::Pipe& pipe) const {
    if (!pipe.error().empty())
        return failed(
            dstd::Error{common::ErrorCode::InvalidArgument, pipe.error()});
    duql::Params params;
    for (const auto& [name, value] : pipe.bound()) params.emplace(name, value);
    return duql(pipe.raw(), params);
}

dstd::Result<dstd::String> View::explain_duql(
    dstd::StringView text, const duql::Params& params) const {
    duql::ExplainMode mode = duql::ExplainMode::Plan;
    auto planned = duql_plan(text, params, mode);
    if (!planned) return planned.error();
    return explain_text(*planned, mode);
}

}  // namespace dftracer::utils::trace::views
