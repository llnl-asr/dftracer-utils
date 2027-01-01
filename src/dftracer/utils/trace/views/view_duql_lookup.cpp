// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/query/overlap.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/pipeline.h>
#include <dftracer/utils/trace/index/cache/lookup_store.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/native_row_fold.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_duql_internal.h>
#include <dftracer/utils/trace/views/view_plan.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>

#include <algorithm>
#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::views::duql_detail {

dstd::Optional<std::size_t> side_column(
    dstd::Span<const dataframe::query::VectorColumn> side,
    dstd::StringView name, bool args_fallback) {
    for (std::size_t i = 0; i < side.size(); ++i)
        if (side[i].name == name) return i;
    if (args_fallback)
        for (std::size_t i = 0; i < side.size(); ++i)
            if (side[i].name == "args." + dstd::String(name)) return i;
    return dstd::nullopt;
}

dstd::Vector<dstd::String> lookup_columns(const Ctx& ctx,
                                          const duql::PipelineLookup& l,
                                          bool args_fallback) {
    dstd::Vector<dstd::String> out;
    if (const auto* into = std::get_if<duql::PipelineNest>(&l.mode)) {
        out.push_back(dstd::String(into->name));
        return out;
    }
    const auto* overlap = std::get_if<duql::PipelineOverlap>(&l.mode);
    if (overlap && !overlap->into.empty()) {
        out.push_back(dstd::String(overlap->into));
        return out;
    }
    if (l.kind == duql::syntax::LookupKind::Anti) return out;
    const auto& side = ctx.sides->columns[l.side];
    dstd::Set<std::size_t> consumed;
    const auto consume = [&](dstd::StringView name) {
        if (const auto i = side_column(side, name, args_fallback))
            consumed.insert(*i);
    };
    for (const auto& key : l.keys) consume(key.second);
    if (const auto* asof = std::get_if<duql::PipelineAsof>(&l.mode))
        consume(asof->column);
    if (overlap) {
        consume(overlap->time_column);
        consume(overlap->duration_column);
    }
    for (std::size_t i = 0; i < side.size(); ++i)
        if (!consumed.contains(i)) out.push_back(side[i].name);
    return out;
}

dstd::Result<bool> Applier::cached(std::size_t i) const {
    if (ctx_.sides->stored[i]) return true;
    const auto& key = ctx_.sides->keys[i];
    if (!key) return false;
    const auto db = trace::index::cache::open_lookup_db(
        key->path, trace::index::cache::CacheStore::Mode::ReadOnly);
    if (!db) return false;
    return trace::index::cache::lookup_exists(*db, key->sig);
}

dstd::Result<dataframe::LazyFrame> Applier::side_plan(std::size_t i,
                                                      bool& memory) const {
    memory =
        std::find(collected_.begin(), collected_.end(), i) != collected_.end();
    if (!memory) {
        const auto held = cached(i);
        if (!held.has_value()) return held.error();
        memory = *held;
    }
    if (!memory)
        return dataframe::detail::tap(
            ctx_.sides->views[i]->lazy(),
            side_tap(main_ ? ctx_.sides : nullptr, ctx_.sides, i));
    dataframe::Schema schema;
    for (const auto& c : ctx_.sides->columns[i])
        schema.fields.push_back(
            dataframe::Field{dstd::String(c.name), c.type, true});
    return side_source(main_ ? ctx_.sides : nullptr, ctx_.sides, i,
                       std::move(schema));
}

Status Applier::stage(const duql::PipelineLookup& l) {
    leave_scan("lookup");
    return join_side(l);
}

void Applier::fill_hidden(
    dstd::Span<const dstd::Pair<dstd::String, dstd::String>> side,
    dstd::Vector<dstd::String>& kept) {
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> fills;
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    for (const auto& [name, value] : side) {
        const dataframe::DataType& theirs = cols_[*index(value)].type;
        for (auto& hidden : hidden_reads(name, cols_)) {
            if (const auto i = index(hidden)) {
                dataframe::DataType& own = next[*i].type;
                if (own != theirs)
                    own = dataframe::scalar(is_number(own.id) &&
                                                    is_number(theirs.id)
                                                ? dataframe::TypeId::Float64
                                                : dataframe::TypeId::Unknown);
            } else {
                next.push_back({hidden, theirs});
                kept.push_back(hidden);
            }
            fills.emplace_back(std::move(hidden), value);
        }
    }
    if (fills.empty()) return;
    map_rows(
        [fills](dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
            const std::int64_t n = f.num_rows();
            for (const auto& [hidden, value] : fills) {
                const auto from =
                    static_cast<std::size_t>(f.column_index(value));
                const std::int64_t at = f.column_index(hidden);
                if (at < 0) {
                    f.names.emplace_back(hidden);
                    f.columns.push_back(f.columns[from].share());
                    continue;
                }
                dataframe::Series& own =
                    f.columns[static_cast<std::size_t>(at)];
                dataframe::DataFrame parts[2];
                parts[0].names.emplace_back("v");
                parts[0].columns.push_back(own.share());
                parts[1].names.emplace_back("v");
                parts[1].columns.push_back(f.columns[from].share());
                const dataframe::DataFrame* both[] = {&parts[0], &parts[1]};
                // As the scan gives one column to the values of one field. A
                // list beside a scalar has no such column.
                const auto all =
                    dataframe::concat(both, dataframe::ConcatHow::Diagonal);
                if (!all) continue;
                dstd::Vector<std::int64_t> pick(static_cast<std::size_t>(n));
                for (std::int64_t r = 0; r < n; ++r)
                    pick[static_cast<std::size_t>(r)] =
                        own.is_null(r) ? n + r : r;
                own = all->columns.front().take(pick);
            }
            return f;
        },
        std::move(next), dstd::fmt<"fill {} read apart">(fills.size()));
}

Status Applier::join_side(const duql::PipelineLookup& l) {
    const dstd::Vector<dstd::String> before = names();
    const auto& side_cols = ctx_.sides->columns[l.side];
    const auto side_index = [&](dstd::StringView name) {
        return side_column(side_cols, name, schema_.args_fallback);
    };
    dstd::Vector<dstd::String> left;
    dstd::Vector<dstd::String> right;
    dstd::String keys_text;
    for (std::size_t k = 0; k < l.keys.size(); ++k) {
        const auto& [item, column] = l.keys[k];
        const auto r = side_index(column);
        if (!r)
            return refuse<"'lookup {}': '{}' has no column '{}'">(
                l.name, l.name, column);
        right.push_back(side_cols[*r].name);
        auto from = source(item, dstd::fmt<"[duql]lk_{}">(k));
        if (!from) return from.error();
        left.push_back(std::move(*from));
        if (!keys_text.empty()) keys_text += ", ";
        keys_text += dstd::fmt<"{} == {}">(item.text, column);
    }
    if (const auto* a = std::get_if<duql::PipelineAsof>(&l.mode))
        return asof_lookup(l, *a, left, right, keys_text, side_index);
    if (const auto* o = std::get_if<duql::PipelineOverlap>(&l.mode))
        return overlap_lookup(l, *o, left, right, keys_text, side_index);
    if (l.kind == duql::syntax::LookupKind::Anti) {
        bool memory = false;
        auto planned = side_plan(l.side, memory);
        if (!planned) return planned.error();
        dataframe::LazyFrame side = std::move(*planned);
        lines.push_back(dstd::fmt<"lookup {} on {} anti{}">(
            l.name, keys_text,
            memory ? " (side from memory)"
                   : " (side joined, sharing the scan)"));
        v_ = v_.with_lazy(v_.lazy().join(std::move(side), std_strs(left),
                                         std_strs(right),
                                         dataframe::JoinHow::Anti));
        if (names() != before) return keep(before);
        return {};
    }
    const bool inner = l.kind == duql::syntax::LookupKind::Inner;
    const auto* into = std::get_if<duql::PipelineNest>(&l.mode);
    const bool nest = into != nullptr;
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    dstd::Vector<dstd::String> added;
    dstd::Vector<dstd::Pair<dstd::String, dstd::String>> values;
    if (nest) {
        if (index(into->name))
            return refuse<
                "'lookup {} into {}' names a column the rows have; pick "
                "another name">(l.name, into->name);
        dstd::Vector<dataframe::Field> fields;
        for (const auto& c : side_cols)
            fields.push_back(dataframe::Field{std_str(c.name), c.type, true});
        next.push_back(
            {dstd::String(into->name),
             dataframe::list_of(dataframe::struct_of(std::move(fields)))});
        added.push_back(dstd::String(into->name));
    } else {
        for (const auto& c : side_cols) {
            if (std::find(right.begin(), right.end(), c.name) != right.end())
                continue;
            const auto at = index(c.name);
            // A record field the rows lack stays null there, and the
            // join fills it; any other clash is the query's error.
            if (at && !cols_[*at].record)
                return refuse<
                    "'lookup {}' adds '{}', which the rows already have; "
                    "rename one with 'rename' or read the matches with "
                    "'into'">(l.name, c.name);
            if (at) {
                next[*at] = {c.name, c.type};
            } else {
                next.push_back({c.name, c.type});
                added.push_back(c.name);
            }
            if (!hidden_reads(c.name, cols_).empty())
                values.emplace_back(c.name, "[duql]hv_" + c.name);
        }
    }
    bool memory = false;
    auto planned = side_plan(l.side, memory);
    if (!planned) return planned.error();
    dataframe::LazyFrame side = std::move(*planned);
    dstd::Vector<dstd::String> right_on = right;
    if (!nest) {
        // The key columns name the row set in the join's errors.
        // dstd::Vector<dstd::String>
        if (auto loaded = dataframe::load_schema(side); !loaded)
            return loaded.error();
        dstd::Vector<dstd::String> renamed = side.schema();
        for (auto& n : renamed)
            if (std::find(right.begin(), right.end(), dstd::StringView(n)) !=
                right.end()) {
                dstd::String prefixed(l.name);
                prefixed += '.';
                prefixed += n;
                n = std::move(prefixed);
            }
        side = side.rename(std::move(renamed));
        // The join merges the two values of an arg; a hidden column takes only
        // the side's.
        for (const auto& [name, value] : values) {
            const auto c = side_index(name);
            side = side.with_column(
                std_str(value),
                dataframe::expr_col(static_cast<std::int32_t>(*c)));
            next.push_back({value, side_cols[*c].type});
        }
        for (auto& k : right_on) k = dstd::fmt<"{}.{}">(l.name, k);
        if (inner) {
            side = side.with_column(dstd::String(HIT_COLUMN),
                                    dataframe::expr_lit_bool(true));
            next.push_back(
                {HIT_COLUMN, dataframe::scalar(dataframe::TypeId::Bool)});
        }
    }
    lines.push_back(dstd::fmt<"lookup {} on {}{}{}{}">(
        l.name, keys_text, inner ? " inner" : "",
        nest ? dstd::fmt<" into {}">(into->name) : dstd::String(),
        memory ? " (side from memory)" : " (side joined, sharing the scan)"));
    v_ = v_.with_lazy(v_.lazy().join(
        std::move(side), std_strs(left), std_strs(right_on),
        nest ? dataframe::JoinHow::Nest : dataframe::JoinHow::Lookup,
        nest ? std_str(into->name) : dstd::String()));
    cols_ = std::move(next);
    if (inner) {
        if (nest)
            v_ = v_.with_lazy(v_.lazy().filter(
                dataframe::expr_list_size(col(into->name)) > std::int64_t{0}));
        else
            v_ = v_.with_lazy(v_.lazy().filter(
                dataframe::expr_not(dataframe::expr_is_null(col(HIT_COLUMN)))));
    }
    dstd::Vector<dstd::String> keep_names = before;
    for (const auto& n : added) keep_names.push_back(n);
    fill_hidden(values, keep_names);
    if (names() != keep_names) return keep(std::move(keep_names));
    return {};
}

dstd::Result<dataframe::DataType> Applier::asof_type(
    dstd::StringView what, dstd::StringView side,
    const dataframe::DataType& rows, const dataframe::DataType& other) const {
    if (rows.id == dataframe::TypeId::Unknown &&
        other.id == dataframe::TypeId::Unknown && !ctx_.only_explains)
        return refuse<
            "'lookup {} ... asof': {} has no known type; convert it with "
            "int(), float() or string()">(side, what);
    if (rows == other) return rows;
    const auto open = dataframe::scalar(dataframe::TypeId::Unknown);
    if (rows.id == dataframe::TypeId::Unknown ||
        other.id == dataframe::TypeId::Unknown)
        return open;
    if (is_integer(rows.id) && is_integer(other.id)) return open;
    // A column of JSON has the numbers of a field that also holds other values.
    const auto has_numbers = [](const dataframe::DataType& t) {
        return is_number(t.id) || t.is_json();
    };
    if (has_numbers(rows) && has_numbers(other))
        return dataframe::scalar(dataframe::TypeId::Float64);
    return refuse<"'lookup {} ... asof': {} is {} in the rows and {} in '{}'">(
        side, what, dataframe::type_name(rows.id),
        dataframe::type_name(other.id), side);
}

dstd::Result<Applier::SideValues> Applier::side_values(
    const duql::PipelineLookup& l, dstd::StringView clause,
    dstd::Span<const std::size_t> keys, std::size_t consumed,
    std::size_t consumed2) const {
    const auto& side_cols = ctx_.sides->columns[l.side];
    SideValues out;
    out.names.resize(side_cols.size());
    for (std::size_t c = 0; c < side_cols.size(); ++c) {
        if (c == consumed || c == consumed2 ||
            std::find(keys.begin(), keys.end(), c) != keys.end())
            continue;
        const dstd::String& own_name = side_cols[c].name;
        const auto at = index(own_name);
        if (at && !cols_[*at].record)
            return refuse<
                "'lookup {} ... {}' adds '{}', which the rows already have; "
                "rename one with 'rename'">(l.name, clause, own_name);
        out.names[c] = own_name;
        if (at) {
            const dataframe::DataType& own = cols_[*at].type;
            const dataframe::DataType& theirs = side_cols[c].type;
            if (own.id != dataframe::TypeId::Unknown &&
                theirs.id != dataframe::TypeId::Unknown && own != theirs)
                return refuse<
                    "'lookup {} ... {}': '{}' is {} in the rows and "
                    "{} in '{}'">(l.name, clause, own_name,
                                  dataframe::type_name(own.id),
                                  dataframe::type_name(theirs.id), l.name);
            out.names[c] = "[duql]av_" + own_name;
            out.fills.emplace_back(own_name, out.names[c]);
        } else {
            out.added.push_back(own_name);
        }
        out.columns.push_back({out.names[c], side_cols[c].type});
        out.values.emplace_back(own_name, out.names[c]);
    }
    return out;
}

namespace {

// `e` as `to`, the type that asof_type gives; as it is when that one is open,
// as the asof op compares integers of two types, and columns of a type that
// only the rows tell, by value.
dataframe::Expr as_shared(dataframe::TypeId to, dataframe::Expr e) {
    return to == dataframe::TypeId::Unknown ? e : dataframe::expr_cast(to, e);
}

}  // namespace

Status Applier::asof_lookup(
    const duql::PipelineLookup& l, const duql::PipelineAsof& a,
    dstd::Span<const dstd::String> left, dstd::Span<const dstd::String> right,
    dstd::StringView keys_text,
    const dstd::Function<dstd::Optional<std::size_t>(dstd::StringView)>&
        side_index) {
    const auto& side_cols = ctx_.sides->columns[l.side];
    const auto t = side_index(a.column);
    if (!t)
        return refuse<"'lookup {} ... asof': '{}' has no column '{}'">(
            l.name, l.name, a.column);
    const dstd::Vector<dstd::String> before = names();
    dstd::Vector<std::size_t> side_key;
    for (const auto& r : right) side_key.push_back(*side_index(r));
    if (std::find(side_key.begin(), side_key.end(), *t) != side_key.end())
        return refuse<"'lookup {} ... asof': '{}' is both a key and the time">(
            l.name, a.column);

    dstd::Vector<dstd::String> equi;
    dstd::Vector<dstd::String> side_names;
    for (const auto& c : side_cols) side_names.push_back(c.name);
    bool memory = false;
    auto planned = side_plan(l.side, memory);
    if (!planned) return planned.error();
    dataframe::LazyFrame side = std::move(*planned);
    for (std::size_t k = 0; k < left.size(); ++k) {
        const dataframe::DataType lt = cols_[*index(left[k])].type;
        // The type of a key of only nulls is a guess.
        const bool is_guess = side_cols[side_key[k]].no_value &&
                              lt.id != dataframe::TypeId::Unknown;
        const dataframe::DataType st =
            is_guess ? lt : side_cols[side_key[k]].type;
        const auto shared = asof_type(dstd::fmt<"key '{}'">(l.keys[k].second),
                                      dstd::String(l.name), lt, st);
        if (!shared) return shared.error();
        const dataframe::DataType to = *shared;
        const dstd::String from = dstd::fmt<"[duql]lk_{}">(k);
        if (auto done = with_column(from, as_shared(to.id, col(left[k])),
                                    dstd::String(l.keys[k].first.text));
            !done)
            return done;
        side = side.with_column(
            std_str(side_names[side_key[k]]),
            as_shared(to.id, dataframe::expr_col(
                                 static_cast<std::int32_t>(side_key[k]))));
        equi.push_back(from);
    }
    auto time_column = source(a.time, "[duql]at");
    if (!time_column) return time_column.error();
    const dstd::String time_src = std::move(*time_column);
    const auto time_shared =
        asof_type(dstd::fmt<"time '{}'">(a.column), dstd::String(l.name),
                  cols_[*index(time_src)].type, side_cols[*t].type);
    if (!time_shared) return time_shared.error();
    const dataframe::DataType time_type = *time_shared;
    if (time_type.id != dataframe::TypeId::Unknown && !is_number(time_type.id))
        return refuse<"'lookup {} ... asof': time '{}' is {}, not a number">(
            l.name, a.time.text, dataframe::type_name(time_type.id));
    const dstd::String time = "[duql]at";
    if (auto done = with_column(time, as_shared(time_type.id, col(time_src)),
                                dstd::String(a.time.text));
        !done)
        return done;
    side = side.with_column(
        std_str(side_names[*t]),
        as_shared(time_type.id,
                  dataframe::expr_col(static_cast<std::int32_t>(*t))));

    auto gathered = side_values(l, "asof", side_key, *t);
    if (!gathered) return gathered.error();
    SideValues values = std::move(*gathered);
    // A null key has no key: the op would pair null with null.
    for (const auto k : side_key)
        side = side.filter(dataframe::expr_is_null(
            dataframe::expr_col(static_cast<std::int32_t>(k)), false));
    dstd::Vector<dstd::String> renamed = side_names;
    renamed[*t] = time;
    for (std::size_t k = 0; k < side_key.size(); ++k)
        renamed[side_key[k]] = equi[k];
    for (std::size_t c = 0; c < renamed.size(); ++c)
        if (!values.names[c].empty()) renamed[c] = values.names[c];
    side = side.rename(std_strs(renamed));

    const dstd::String pos = "[duql]pos";
    row_index(pos);
    dstd::Vector<dstd::String> out = names();
    for (const auto& n : values.names)
        if (!n.empty()) out.push_back(n);
    dstd::Vector<const char*> by;
    for (const auto& e : equi) by.push_back(e.c_str());
    dataframe::OpArgs args;
    args.str(2, time.c_str())
        .strlist(3, by)
        .i32(4, static_cast<std::int32_t>(a.direction))
        .f64(5, a.tolerance.value_or(-1));
    static constexpr const char* DIRECTIONS[] = {"backward", "forward",
                                                 "nearest"};
    static_assert(static_cast<int>(duql::syntax::AsofDirection::Forward) ==
                  DFTU_ASOF_FORWARD);
    static_assert(static_cast<int>(duql::syntax::AsofDirection::Nearest) ==
                  DFTU_ASOF_NEAREST);
    lines.push_back(dstd::fmt<"lookup {} on {} asof {} {}{} (op "
                              "dftu.frame.asof)">(
        l.name, keys_text, a.time.text,
        DIRECTIONS[static_cast<std::size_t>(a.direction)],
        a.tolerance ? dstd::fmt<" within {}">(duql::number_text(*a.tolerance))
                    : dstd::String()));
    v_ = v_.with_lazy(v_.lazy().frame_op("dftu.frame.asof", args,
                                         {std::move(side)}, std_strs(out)));
    for (auto& c : values.columns) cols_.push_back(std::move(c));
    for (const auto& [name, tmp] : values.fills) {
        const dataframe::Expr parts[] = {col(name), col(tmp)};
        if (auto done = with_column(name, dataframe::expr_coalesce(parts),
                                    dstd::fmt<"{} ?? {}">(name, tmp));
            !done)
            return done;
    }
    lines.push_back(dstd::fmt<"sort_by {}">(pos));
    v_ = v_.with_lazy(v_.lazy().sort_by(std_str(pos)));
    dstd::Vector<dstd::String> keep_names = before;
    fill_hidden(values.values, keep_names);
    for (const auto& n : values.added) keep_names.push_back(n);
    return keep(std::move(keep_names));
}

Status Applier::overlap_lookup(
    const duql::PipelineLookup& l, const duql::PipelineOverlap& o,
    dstd::Span<const dstd::String> left, dstd::Span<const dstd::String> right,
    dstd::StringView keys_text,
    const dstd::Function<dstd::Optional<std::size_t>(dstd::StringView)>&
        side_index) {
    const auto& side_cols = ctx_.sides->columns[l.side];
    const auto t = side_index(o.time_column);
    const auto d = side_index(o.duration_column);
    if (!t || !d)
        return refuse<
            "'lookup {} ... overlap': '{}' needs the columns '{}' and '{}', "
            "the record schema's time and duration">(
            l.name, l.name, o.time_column, o.duration_column);
    const dstd::Vector<dstd::String> before = names();
    dstd::Vector<std::size_t> side_key;
    for (const auto& r : right) side_key.push_back(*side_index(r));
    auto time_column = source(o.time, "[duql]ot");
    if (!time_column) return time_column.error();
    const dstd::String time = std::move(*time_column);
    auto duration_column = source(o.duration, "[duql]od");
    if (!duration_column) return duration_column.error();
    const dstd::String duration = std::move(*duration_column);

    const bool nest = !o.into.empty();
    SideValues values;
    dstd::Vector<dataframe::query::VectorColumn> next = cols_;
    if (nest) {
        if (index(o.into))
            return refuse<
                "'lookup {} overlap into {}' names a column the rows have; "
                "pick another name">(l.name, o.into);
        dstd::Vector<dataframe::Field> fields;
        for (const auto& c : side_cols)
            fields.push_back(dataframe::Field{std_str(c.name), c.type, true});
        next.push_back(
            {dstd::String(o.into),
             dataframe::list_of(dataframe::struct_of(std::move(fields)))});
        values.added.push_back(dstd::String(o.into));
    } else {
        auto gathered = side_values(l, "overlap", side_key, *t, *d);
        if (!gathered) return gathered.error();
        values = std::move(*gathered);
        for (const auto& c : values.columns) next.push_back(c);
    }

    dataframe::Schema schema;
    for (const auto& c : next)
        schema.fields.push_back(
            dataframe::Field{dstd::String(c.name), c.type, true});
    dstd::Vector<dataframe::Field> made(
        schema.fields.begin() + static_cast<std::ptrdiff_t>(cols_.size()),
        schema.fields.end());
    const dstd::Vector<dstd::String> side_names = [&] {
        dstd::Vector<dstd::String> out;
        for (const auto& c : side_cols) out.push_back(c.name);
        return out;
    }();
    const std::size_t side_id = l.side;
    const dstd::String into = dstd::String(o.into);
    const double scale = o.scale;
    const dstd::Vector<std::size_t> consumed = [&] {
        dstd::Vector<std::size_t> out = side_key;
        out.push_back(*t);
        out.push_back(*d);
        return out;
    }();
    const dstd::Vector<dstd::String> value_names = values.names;
    const dstd::Vector<dstd::String> left_names(left.begin(), left.end());
    dstd::Vector<dstd::Pair<dstd::String, dataframe::TypeId>> in;
    for (const auto& c : cols_) in.emplace_back(c.name, c.type.id);
    dstd::SharedPtr<Sides> strong = main_ ? ctx_.sides : nullptr;
    dstd::WeakPtr<Sides> weak = ctx_.sides;
    finish(
        [=](dataframe::DataFrame rows) -> dstd::Result<dataframe::DataFrame> {
            dstd::SharedPtr<Sides> sides = strong;
            if (!sides) {
                auto owned = owner(weak);
                if (!owned) return owned.error();
                sides = std::move(*owned);
            }
            const auto held = sides->frame(side_id);
            if (!held) return held.error();
            dataframe::DataFrame side;
            side.names = (*held)->names;
            for (const auto& c : (*held)->columns)
                side.columns.push_back(c.share());
            DFTRACER_UTILS_TRY(side,
                               dataframe::query::flat_frame(std::move(side)));
            DFTRACER_UTILS_TRY(rows, aligned(std::move(rows), in));
            DFTRACER_UTILS_TRY(rows,
                               dataframe::query::flat_frame(std::move(rows)));
            auto find = [](const dataframe::DataFrame& f,
                           dstd::StringView n) -> const dataframe::Series* {
                for (std::size_t i = 0; i < f.names.size(); ++i)
                    if (dstd::StringView(f.names[i]) == n) return &f.columns[i];
                return nullptr;
            };
            auto take =
                [&](const dataframe::DataFrame& f,
                    dstd::StringView n) -> dstd::Result<dataframe::Series> {
                const dataframe::Series* s = find(f, n);
                if (!s)
                    return common::make_error<"overlap: no column {}">(
                        common::ErrorCode::InvalidArgument, n);
                return s->share();
            };
            dataframe::query::OverlapColumns mine;
            dataframe::query::OverlapColumns theirs;
            for (const auto& n : left_names) {
                auto s = take(rows, n);
                if (!s) return s.error();
                mine.keys.push_back(std::move(*s));
            }
            auto start = take(rows, time);
            if (!start) return start.error();
            mine.start = std::move(*start);
            auto length = take(rows, duration);
            if (!length) return length.error();
            mine.duration = std::move(*length);
            mine.scale = scale;
            for (const auto k : side_key) {
                auto s = take(side, side_names[k]);
                if (!s) return s.error();
                theirs.keys.push_back(std::move(*s));
            }
            auto their_start = take(side, side_names[*t]);
            if (!their_start) return their_start.error();
            theirs.start = std::move(*their_start);
            auto their_length = take(side, side_names[*d]);
            if (!their_length) return their_length.error();
            theirs.duration = std::move(*their_length);
            theirs.scale = scale;
            auto matched = dataframe::query::overlap_matches(mine, theirs);
            if (!matched) return matched.error();
            const dataframe::query::OverlapMatches& m = *matched;

            dataframe::DataFrame out;
            out.names = rows.names;
            if (!into.empty()) {
                for (const auto& c : rows.columns)
                    out.columns.push_back(c.share());
                DFTRACER_UTILS_TRY(
                    dataframe::BufferView offsets,
                    dataframe::try_make_buffer(m.offsets.size() *
                                               sizeof(std::int32_t)));
                std::transform(m.offsets.begin(), m.offsets.end(),
                               reinterpret_cast<std::int32_t*>(
                                   dataframe::writable(offsets)),
                               [](std::int64_t x) {
                                   return static_cast<std::int32_t>(x);
                               });
                DFTRACER_UTILS_TRY(
                    dstd::Vector<dataframe::Series> parts,
                    dataframe::try_take_all(
                        side.columns, m.rows.data(),
                        static_cast<std::int64_t>(m.rows.size())));
                out.names.emplace_back(into);
                out.columns.push_back(dataframe::list_over(
                    std::move(offsets),
                    dataframe::Series::structs(dstd::to_strings(side.names),
                                               std::move(parts)),
                    static_cast<std::int64_t>(m.offsets.size()) - 1));
                return out;
            }
            dataframe::RowVector from_rows;
            dataframe::RowVector from_side;
            const std::size_t most = m.rows.size() + m.offsets.size();
            DFTRACER_UTILS_TRY_VOID(from_rows.try_reserve(most));
            DFTRACER_UTILS_TRY_VOID(from_side.try_reserve(most));
            for (std::size_t i = 0; i + 1 < m.offsets.size(); ++i) {
                if (m.offsets[i] == m.offsets[i + 1]) {
                    from_rows.push_back(static_cast<std::int64_t>(i));
                    from_side.push_back(-1);
                }
                for (auto k = m.offsets[i]; k < m.offsets[i + 1]; ++k) {
                    from_rows.push_back(static_cast<std::int64_t>(i));
                    from_side.push_back(m.rows[static_cast<std::size_t>(k)]);
                }
            }
            DFTRACER_UTILS_TRY(
                out.columns, dataframe::try_take_all(
                                 rows.columns, from_rows.data(),
                                 static_cast<std::int64_t>(from_rows.size())));
            for (std::size_t c = 0; c < value_names.size(); ++c) {
                if (value_names[c].empty()) continue;
                DFTRACER_UTILS_TRY(
                    dataframe::Series column,
                    dataframe::try_take(*side.columns[c].handle(), from_side));
                out.names.emplace_back(value_names[c]);
                out.columns.push_back(std::move(column));
            }
            return out;
        },
        dstd::fmt<"lookup {} on {} overlap{} (sweep over {})">(
            l.name, keys_text,
            nest ? dstd::fmt<" into {}">(o.into) : dstd::String(), l.name),
        std::move(schema), typed_columns(std::move(made)));
    cols_ = std::move(next);
    for (const auto& [name, tmp] : values.fills) {
        const dataframe::Expr parts[] = {col(name), col(tmp)};
        if (auto done = with_column(name, dataframe::expr_coalesce(parts),
                                    dstd::fmt<"{} ?? {}">(name, tmp));
            !done)
            return done;
    }
    dstd::Vector<dstd::String> keep_names = before;
    fill_hidden(values.values, keep_names);
    for (const auto& n : values.added) keep_names.push_back(n);
    return keep(std::move(keep_names));
}

dstd::Result<dataframe::DataType> Applier::unify(dstd::StringView name,
                                                 const dataframe::DataType& a,
                                                 const dataframe::DataType& b) {
    using dataframe::TypeId;
    // The values of both sides tell the type of an open column.
    if (a.id == TypeId::Unknown) return dataframe::is_nested(b.id) ? b : a;
    if (b.id == TypeId::Unknown) return dataframe::is_nested(a.id) ? a : b;
    if (a == b) return a;
    if (is_number(a.id) && is_number(b.id)) {
        const TypeId both[] = {a.id, b.id};
        return dataframe::scalar(shared_number(both));
    }
    return refuse<
        "'union' gives column '{}' as {} and {}; convert one with int(), "
        "float() or string()">(name, dataframe::type_name(a.id),
                               dataframe::type_name(b.id));
}

namespace {

// `c` as a column that meets others in one of `type`, a list or object of
// another type as null.
dstd::Result<dataframe::Series> as_type(const dataframe::Series& c,
                                        const dataframe::DataType& type) {
    const dataframe::TypeId to = meeting_type(c.type(), type.id);
    if (to == c.type() &&
        (type.id == dataframe::TypeId::Unknown || c.data_type() == type))
        return c.share();
    if (dataframe::is_nested(c.type()) || dataframe::is_nested(to))
        return dataframe::try_null_column_like(null_cell(type), c.length());
    const dataframe::Expr in = dataframe::expr_col(0);
    const dataframe::Series* inputs[] = {&c};
    return dataframe::eval(
        to == dataframe::TypeId::String
            ? dataframe::expr_convert(dataframe::ConvertOp::String, in)
            : dataframe::expr_cast(to, in),
        inputs);
}

bool has_null_literal(dataframe::TypeId t) {
    using dataframe::TypeId;
    return is_number(t) || t == TypeId::Bool || t == TypeId::String ||
           t == TypeId::Binary;
}

}  // namespace

View Applier::align(View v, dstd::Vector<dataframe::query::VectorColumn> cols,
                    dstd::Span<const dataframe::query::VectorColumn> want) {
    // The columns only a batch can give: those of a type that the plan does not
    // know, and lists and objects.
    dstd::Vector<dstd::Pair<dstd::String, dataframe::DataType>> by_batch;
    dstd::Vector<dstd::String> order;
    for (const auto& w : want) {
        order.push_back(w.name);
        const auto it = std::find_if(cols.begin(), cols.end(),
                                     [&](auto& c) { return c.name == w.name; });
        const bool is_there = it != cols.end();
        const bool is_open = w.type.id == dataframe::TypeId::Unknown;
        if (is_there && !is_open && it->type == w.type) continue;
        if (is_open || dataframe::is_nested(w.type.id) ||
            (is_there && (it->type.id == dataframe::TypeId::Unknown ||
                          dataframe::is_nested(it->type.id)))) {
            by_batch.emplace_back(w.name, w.type);
            if (is_there)
                it->type = w.type;
            else
                cols.push_back({w.name, w.type});
            continue;
        }
        if (!is_there) {
            v = v.with_column(std_str(w.name),
                              dataframe::expr_lit_null(w.type.id));
            cols.push_back({w.name, w.type});
            continue;
        }
        const dataframe::Expr c =
            dataframe::expr_col(static_cast<std::int32_t>(it - cols.begin()));
        v = v.with_column(
            std_str(w.name),
            w.type.id == dataframe::TypeId::String
                ? dataframe::expr_convert(dataframe::ConvertOp::String, c)
                : dataframe::expr_cast(w.type.id, c));
        it->type = w.type;
    }
    const auto names = std_strs(order);
    if (by_batch.empty()) return v.with_lazy(v.lazy().select(names));
    dataframe::Schema schema;
    for (const auto& w : want)
        schema.fields.push_back(dataframe::Field{w.name, w.type, true});
    // A map can give more columns than its schema, and the select ends that.
    return v.with_lazy(
        map_source(
            v.lazy(), std::move(schema),
            [by_batch = std::move(by_batch), order = std::move(order)](
                dataframe::DataFrame f) -> dstd::Result<dataframe::DataFrame> {
                const std::int64_t n = f.num_rows();
                dataframe::DataFrame out;
                for (const dstd::String& name : order) {
                    const std::int64_t at = f.column_index(name);
                    const auto typed = std::find_if(
                        by_batch.begin(), by_batch.end(),
                        [&](const auto& b) { return b.first == name; });
                    out.names.emplace_back(name);
                    if (typed == by_batch.end() && at >= 0) {
                        out.columns.push_back(
                            f.columns[static_cast<std::size_t>(at)].share());
                        continue;
                    }
                    const dataframe::DataType type =
                        typed == by_batch.end()
                            ? dataframe::scalar(dataframe::TypeId::Unknown)
                            : typed->second;
                    if (at < 0) {
                        DFTRACER_UTILS_TRY(
                            dataframe::Series none,
                            type.id == dataframe::TypeId::Unknown
                                ? dataframe::try_untyped_nulls(n)
                                : dataframe::try_null_column_like(
                                      null_cell(type), n));
                        out.columns.push_back(std::move(none));
                        continue;
                    }
                    auto column =
                        as_type(f.columns[static_cast<std::size_t>(at)], type);
                    if (!column) return column.error();
                    out.columns.push_back(std::move(*column));
                }
                return out;
            })
            .select(names));
}

void Applier::show_named(
    View& v, dstd::Vector<dataframe::query::VectorColumn>& cols,
    dstd::Span<const dataframe::query::VectorColumn> others) const {
    const auto has = [](dstd::Span<const dataframe::query::VectorColumn> in,
                        dstd::StringView n) {
        return std::any_of(in.begin(), in.end(),
                           [&](const auto& c) { return c.name == n; });
    };
    bool is_new = false;
    dstd::Vector<dstd::String> names;
    for (auto& c : cols) {
        const dstd::String field(detail::window_inner(c.name));
        if (c.name == detail::own_token(field) &&
            (!schema_.args_fallback || common::has_args_prefix(field)) &&
            has(others, field) && !has(cols, field)) {
            c.name = field;
            is_new = true;
        }
        names.push_back(c.name);
    }
    if (is_new) v = v.with_lazy(v.lazy().rename(std_strs(names)));
}

void Applier::add_hidden(
    View& v, dstd::Vector<dataframe::query::VectorColumn>& cols,
    dstd::Span<const dataframe::query::VectorColumn> others) const {
    const auto has = [&](dstd::StringView n) {
        return std::any_of(cols.begin(), cols.end(),
                           [&](const auto& c) { return c.name == n; });
    };
    const std::size_t n_shown = cols.size();
    for (std::size_t i = 0; i < n_shown; ++i) {
        const dstd::StringView name = cols[i].name;
        dstd::Vector<dstd::String> reads = hidden_reads(name, others);
        const dstd::StringView path = detail::select_source_field(name);
        if (detail::is_own_token(name) && schema_.args_fallback &&
            detail::member_object(name).empty() &&
            common::has_args_prefix(path)) {
            dstd::String bare(name.substr(0, name.size() - path.size()));
            bare += common::strip_args_prefix(path);
            if (std::any_of(others.begin(), others.end(),
                            [&](const auto& c) { return c.name == bare; }))
                reads.push_back(std::move(bare));
            else if (!detail::is_mark(name))
                reads = hidden_reads(path, others);
        }
        for (dstd::String& hidden : reads) {
            if (has(hidden) || has(detail::window_inner(hidden))) continue;
            v = v.with_column(
                std_str(hidden),
                dataframe::expr_col(static_cast<std::int32_t>(i)));
            cols.push_back({std::move(hidden), cols[i].type});
        }
    }
    if (!schema_.args_fallback) return;
    for (const auto& other : others) {
        const dstd::String name(detail::select_source_field(other.name));
        if (has(other.name) || other.name != detail::item_mark_token(name))
            continue;
        dstd::Vector<dataframe::Expr> marks;
        detail::each_list_parent(
            dstd::fmt<"args.{}">(name), [&](dstd::StringView parent) {
                const dstd::String mark = detail::list_mark_token(parent);
                for (std::size_t i = 0; i < cols.size(); ++i)
                    if (cols[i].name == mark)
                        marks.push_back(
                            dataframe::expr_col(static_cast<std::int32_t>(i)));
            });
        if (marks.empty()) continue;
        v = v.with_column(std_str(other.name), dataframe::expr_coalesce(marks));
        cols.push_back({other.name, other.type});
    }
}

dstd::Result<UnionRows> Applier::build_union(const duql::PipelineUnion& u) {
    if (const auto it = unions_.find(&u); it != unions_.end()) {
        UnionRows out = std::move(it->second);
        unions_.erase(it);
        return out;
    }
    // A stage before the union can ask for its columns.
    dstd::Span<const duql::PipelineStage> after = later_;
    for (std::size_t i = 0; i < later_.size(); ++i)
        if (std::get_if<duql::PipelineUnion>(&later_[i]) == &u)
            after = later_.subspan(i + 1);
    Joined joined{readers_after(after), joined_.traces};
    joined.traces.push_back(detail::scan_plan_of(v_));
    dstd::Vector<dstd::String> text;
    auto built = build(ctx_, *u.other, text, main_, false, &joined);
    if (!built) return built.error();
    return UnionRows{std::move(*built), std::move(text)};
}

dstd::Vector<dstd::String> Applier::union_columns(
    const duql::PipelineUnion& u) {
    dstd::Vector<dstd::String> out;
    auto built = build_union(u);
    if (!built) return out;
    for (const auto& c : built->rows.cols)
        if (!detail::is_own_token(c.name)) out.push_back(c.name);
    unions_.emplace(&u, std::move(*built));
    return out;
}

Status Applier::stage(const duql::PipelineUnion& u) {
    if (auto done = end_scan("union"); !done) return done;
    auto built = build_union(u);
    if (!built) return built.error();
    Built other = std::move(built->rows);
    lines.push_back(dstd::fmt<"union from {}:">(
        input_text(u.other->input, ctx_.sides->program)));
    for (const auto& line : built->lines) lines.push_back("  " + line);
    show_named(other.view, other.cols, cols_);
    show_named(v_, cols_, other.cols);
    add_hidden(other.view, other.cols, cols_);
    add_hidden(v_, cols_, other.cols);
    dstd::Vector<dataframe::query::VectorColumn> want;
    // A name the scan read for the stages is a name of the other rows too:
    // their column of it, else their arg. As a column of theirs it is visible.
    const auto theirs_at = [&](dstd::StringView n) {
        return std::find_if(other.cols.begin(), other.cols.end(),
                            [&](const auto& c) { return c.name == n; });
    };
    for (const auto& c : cols_)
        if (!detail::is_own_token(c.name) ||
            theirs_at(detail::window_inner(c.name)) == other.cols.end())
            want.push_back(c);
    for (const auto& c : other.cols) {
        auto it = std::find_if(want.begin(), want.end(),
                               [&](const auto& w) { return w.name == c.name; });
        if (it == want.end()) {
            want.push_back(c);
        } else {
            it->json = it->json || c.json;
            it->record = it->record && c.record;
            it->phase = it->phase && c.phase;
            auto shared = unify(c.name, it->type, c.type);
            // The plain type of an arg can be that of a root value only.
            const bool by_root = is_typed_by_root(c.name);
            if (!shared && !by_root && !detail::is_own_token(c.name))
                return shared.error();
            // A hidden column refuses no union: beside plain values a list
            // reads null, and values of two types read as text.
            const bool is_list = dataframe::is_nested(it->type.id);
            if (shared)
                it->type = std::move(*shared);
            else if (!is_list && !dataframe::is_nested(c.type.id))
                it->type = dataframe::scalar(dataframe::TypeId::String);
            else if (is_list != by_root)
                it->type = c.type;
        }
    }
    // The rows that have the column give a type that no null literal has.
    for (auto& w : want)
        if (!has_null_literal(w.type.id) && !dataframe::is_nested(w.type.id) &&
            (!index(w.name) || theirs_at(w.name) == other.cols.end()))
            w.type = dataframe::scalar(dataframe::TypeId::Unknown);
    View mine = align(v_, cols_, want);
    View theirs = align(other.view, other.cols, want);
    v_ = v_.with_lazy(
        dataframe::detail::concat_by_values(mine.lazy(), theirs.lazy()));
    cols_ = std::move(want);
    return {};
}

}  // namespace dftracer::utils::trace::views::duql_detail
