// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_EVENT_SOURCE_H
#define DFTRACER_UTILS_TRACE_VIEWS_EVENT_SOURCE_H

#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/views/fold_event.h>
#include <simdjson.h>

#include <cstdint>
#include <variant>

// The aggregation fold reads an event through an EventSource:
//   phase() -> RecordPhase
//   number(field) -> optional<double>       top-level then args, raw
//   append_value(out, field) / value(field) top-level then args, as text
//   for_each_numeric_arg(fn)                 fn(key, number)
// number and append_value use no intermediate string, so the fold stays
// zero-copy.
namespace dftracer::utils::trace::views::detail {

/// EventSource over an owned interned FoldEvent. Resolves interned ids through
/// the same table the event was built with, so a field read reproduces the
/// bytes the DOM path would have produced. Only the fields the POD captured are
/// visible; a query naming an uncaptured top-level field is the planner's job
/// to keep off this path.
class PodSource {
   public:
    PodSource(const FoldEvent& ev,
              const dftracer::utils::dstd::StringIntern& intern)
        : ev_(ev), intern_(intern) {}

    RecordPhase phase() const { return ev_.phase; }

    dstd::Optional<double> number(dstd::StringView field) const {
        if (const auto b = builtin(field); b != duql::BuiltinField::None) {
            const auto n = builtin_number(ev_, b);
            return n ? dstd::Optional<double>(static_cast<double>(*n))
                     : dstd::nullopt;
        }
        return as_double(find_other(field));
    }

    dstd::Optional<dftracer::utils::dataframe::FieldNum> number_typed(
        dstd::StringView field) const {
        using dftracer::utils::dataframe::FieldNum;
        if (const auto b = builtin(field); b != duql::BuiltinField::None) {
            const auto n = builtin_number(ev_, b);
            if (!n) return dstd::nullopt;
            return b == duql::BuiltinField::Ph
                       ? FieldNum::of(static_cast<std::int64_t>(*n))
                       : FieldNum::of(*n);
        }
        return typed_number(find_other(field));
    }

    /// Appends the text of `field`; false when the event lacks it.
    bool append_value(dstd::String& out, dstd::StringView field) const {
        if (const auto b = builtin(field); b != duql::BuiltinField::None) {
            if (const auto n = builtin_number(ev_, b))
                return append_u64(out, *n);
            return append_id(out, builtin_text(ev_, b));
        }
        return append_found(out, find_other(field));
    }

    /// Appends the text of arg `key`; false when the event lacks it.
    bool append_arg(dstd::String& out, dstd::StringView key) const {
        if (ev_.by_path) return append_found(out, find_arg_by(key));
        if (append_found(out, find_arg_only(key))) return true;
        // An event holds a hash of its args as a field of its own.
        const dstd::StringView bare = common::strip_args_prefix(key);
        if (is_loose(ev_.loose, LooseAxis::Hash)) return false;
        return (bare == "fhash" && append_id(out, ev_.fhash_id)) ||
               (bare == "hhash" && append_id(out, ev_.hhash_id));
    }

    /// The number of arg `key`, never a root value of that name.
    dstd::Optional<double> arg_number(dstd::StringView key) const {
        return as_double(find_arg_only(key));
    }

    dstd::String value(dstd::StringView field) const {
        dstd::String s;
        append_value(s, field);
        return s;
    }

    /// Whether the event holds `field`, found the way append_value finds it.
    bool has(dstd::StringView field) const {
        constexpr auto NO_ID = dftracer::utils::dstd::StringIntern::NO_ID;
        if (const auto b = builtin(field); b != duql::BuiltinField::None)
            return builtin_number(ev_, b) || builtin_text(ev_, b) != NO_ID;
        return find_other(field) != nullptr;
    }

    /// Whether the record names the built-in `field` that the event reads as
    /// null, among its args or, when captured, at its root.
    bool names_null(dstd::StringView field) const {
        const std::uint32_t id = intern_lookup(field);
        const auto held = [&](FoldEvent::Side side) {
            return holds_flat_key(ev_, id, side);
        };
        return held(FoldEvent::Side::Root) || held(FoldEvent::Side::Args) ||
               held(FoldEvent::Side::ArgCapture);
    }

    /// The text of a phase nobody knows, when the scan captured `ph`.
    dstd::Optional<dstd::String> unknown_phase() const {
        if (!has_mark(ev_, FieldMark::UnknownPhase)) return dstd::nullopt;
        dstd::String out;
        if (!append_found(out, find_top("ph"))) return dstd::nullopt;
        return out;
    }

    /// The built-in field that `field` names in a dftracer event.
    duql::BuiltinField builtin(dstd::StringView field) const {
        return ev_.by_path ? duql::BuiltinField::None
                           : duql::builtin_field(field);
    }

    /// The null, bool or empty container the event holds at `field`, found the
    /// way append_value finds a field. A nested value captured alone gives
    /// none: container_text reads it.
    const FoldEvent::Special* special(dstd::StringView field) const {
        using Side = FoldEvent::Side;
        if (ev_.specials.empty()) return nullptr;
        if (ev_.by_path || common::has_args_prefix(field))
            return arg_special(field);
        if (builtin(field) != duql::BuiltinField::None) return nullptr;
        const std::uint32_t id = intern_lookup(field);
        if (const auto* v = find_special(ev_, id, Side::Root))
            return is_nested(*v) ? nullptr : v;
        if (is_schema_field(field) || find_value(ev_.top_fields, id))
            return nullptr;
        return arg_special(field);
    }

    /// special() of arg `key`, never a root value of that name.
    const FoldEvent::Special* arg_special(dstd::StringView key) const {
        using Side = FoldEvent::Side;
        if (ev_.specials.empty()) return nullptr;
        const std::uint32_t id = intern_lookup(below_args(key));
        if (const auto* v = find_special(ev_, id, Side::Args)) return v;
        const auto* v = find_special(ev_, id, Side::ArgCapture);
        return v && is_nested(*v) ? nullptr : v;
    }

    /// The flattened path `field` without the "args." of one that names an arg.
    dstd::StringView below_args(dstd::StringView field) const {
        return ev_.by_path ? field : common::strip_args_prefix(field);
    }

    /// The lists of the event that can hold the items of a container at
    /// `field`: the root's when it holds a value there and `field` names no
    /// arg, else those of the args.
    dstd::Span<const FoldEvent::Side> sides(dstd::StringView field) const {
        using Side = FoldEvent::Side;
        static constexpr Side ALL[] = {Side::Root, Side::Args,
                                       Side::ArgCapture};
        const bool is_root =
            !ev_.by_path && !common::has_args_prefix(field) &&
            holds_flat_key(ev_, intern_lookup(field), Side::Root);
        return is_root ? dstd::Span<const Side>(ALL, 1)
                       : dstd::Span<const Side>(ALL + 1, 2);
    }

    /// Whether the array at `field` is on `side`. The number keys of an object
    /// are no list items.
    bool is_list(dstd::StringView field, FoldEvent::Side side) const {
        return !ev_.specials.empty() &&
               holds_list(ev_, intern_lookup(below_args(field)), side);
    }

    template <class F>
    void for_each_numeric_arg(F&& fn) const {
        for (const auto& [key_id, v] : ev_.args) {
            if (const auto* d = std::get_if<double>(&v))
                fn(intern_.resolve(key_id), *d);
            else if (const auto* i = std::get_if<std::int64_t>(&v))
                fn(intern_.resolve(key_id), static_cast<double>(*i));
            else if (const auto* u = std::get_if<std::uint64_t>(&v))
                fn(intern_.resolve(key_id), static_cast<double>(*u));
        }
    }

   private:
    static dstd::Optional<dftracer::utils::dataframe::FieldNum> typed_number(
        const FoldEvent::ArgValue* v) {
        using dftracer::utils::dataframe::FieldNum;
        if (v) {
            if (const auto* d = std::get_if<double>(v)) return FieldNum::of(*d);
            if (const auto* i = std::get_if<std::int64_t>(v))
                return FieldNum::of(*i);
            if (const auto* u = std::get_if<std::uint64_t>(v))
                return FieldNum::of(*u);
        }
        return dstd::nullopt;
    }

    static dstd::Optional<double> as_double(const FoldEvent::ArgValue* v) {
        if (v) {
            if (const auto* d = std::get_if<double>(v)) return *d;
            if (const auto* i = std::get_if<std::int64_t>(v))
                return static_cast<double>(*i);
            if (const auto* u = std::get_if<std::uint64_t>(v))
                return static_cast<double>(*u);
        }
        return dstd::nullopt;
    }

    // The value of a field that is no built-in. `id` and `type` are the root's
    // alone.
    const FoldEvent::ArgValue* find_other(dstd::StringView field) const {
        if (ev_.by_path) return find_arg_by(field);
        return is_schema_field(field) ? find_top(field) : find_arg(field);
    }

    // The value of `field`: of the arg when it names one, else the root's
    // before the arg's.
    const FoldEvent::ArgValue* find_arg(dstd::StringView field) const {
        if (common::has_args_prefix(field)) return find_arg_only(field);
        const std::uint32_t id = intern_lookup(field);
        return find_field(ev_, id, id);
    }

    const FoldEvent::ArgValue* find_arg_only(dstd::StringView key) const {
        const std::uint32_t id = intern_lookup(below_args(key));
        const auto* v = find_value(ev_.args, id);
        return v ? v : find_value(ev_.arg_captures, id);
    }

    const FoldEvent::ArgValue* find_arg_by(dstd::StringView field) const {
        return find_value(ev_.args, intern_lookup(field));
    }

    static bool is_nested(FoldEvent::Special s) {
        return s == FoldEvent::Special::JsonArray ||
               s == FoldEvent::Special::JsonObject;
    }

    const FoldEvent::ArgValue* find_top(dstd::StringView field) const {
        return find_value(ev_.top_fields, intern_lookup(field));
    }

    void append_arg_value(dstd::String& out,
                          const FoldEvent::ArgValue& v) const {
        if (const auto* id = std::get_if<std::uint32_t>(&v))
            out.append(intern_.resolve(*id));
        else if (const auto* i = std::get_if<std::int64_t>(&v))
            append_i64(out, *i);
        else if (const auto* u = std::get_if<std::uint64_t>(&v))
            append_u64(out, *u);
        else
            append_number(out, std::get<double>(v));
    }

    std::uint32_t intern_lookup(dstd::StringView field) const {
        // The event's arg keys are already interned, so resolving a query field
        // to an id is a lookup, not an insert; an unknown field simply misses.
        return const_cast<dftracer::utils::dstd::StringIntern&>(intern_)
            .get_or_insert(field);
    }

    bool append_found(dstd::String& out, const FoldEvent::ArgValue* v) const {
        if (!v) return false;
        append_arg_value(out, *v);
        return true;
    }

    bool append_id(dstd::String& out, std::uint32_t id) const {
        if (id == dftracer::utils::dstd::StringIntern::NO_ID) return false;
        out.append(intern_.resolve(id));
        return true;
    }

    static bool append_u64(dstd::String& out, std::uint64_t v) {
        char buf[24];
        char* p = dstd::to_chars_u64(buf, buf + sizeof(buf), v);
        out.append(buf, static_cast<std::size_t>(p - buf));
        return true;
    }

    static void append_i64(dstd::String& out, std::int64_t v) {
        char buf[24];
        char* p = dstd::to_chars_i64(buf, buf + sizeof(buf), v);
        out.append(buf, static_cast<std::size_t>(p - buf));
    }

    // Doubles that hold an integer must print as an integer to match the DOM
    // path, which never widened them.
    static void append_number(dstd::String& out, double d) {
        auto i = static_cast<std::int64_t>(d);
        if (static_cast<double>(i) == d) {
            char buf[24];
            char* p = dstd::to_chars_i64(buf, buf + sizeof(buf), i);
            out.append(buf, static_cast<std::size_t>(p - buf));
        } else {
            out.append(dstd::double_text(d));
        }
    }

    const FoldEvent& ev_;
    const dftracer::utils::dstd::StringIntern& intern_;
};

/// The JSON text of the array or object at `path`, found the way
/// @ref PodSource::append_value finds a field and rebuilt from the event's
/// flattened keys (`path.0`, `path.key`), not canonical, or nullopt when none
/// lies under it.
dstd::Optional<dstd::String> container_text(
    const FoldEvent& ev, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView path);

/// container_text as a canonical JSON cell.
dstd::Optional<duql::Cell> container_cell(
    const FoldEvent& ev, const dftracer::utils::dstd::StringIntern& intern,
    dstd::StringView path);

inline duql::Cell special_cell(FoldEvent::Special s) {
    switch (s) {
        case FoldEvent::Special::NullValue:
            return duql::Cell::null();
        case FoldEvent::Special::FalseValue:
            return false;
        case FoldEvent::Special::TrueValue:
            return true;
        case FoldEvent::Special::EmptyArray:
            return duql::Cell::json("[]", true);
        case FoldEvent::Special::EmptyObject:
            return duql::Cell::json("{}", false);
        case FoldEvent::Special::JsonArray:
        case FoldEvent::Special::JsonObject:
        case FoldEvent::Special::List:
            break;
    }
    return duql::Cell::null();
}

/// Evaluate `q` on a parsed event: a field reads as a number when the event
/// holds one, else as its string (an empty string included), and a null, a
/// bool or an array or object as itself; an absent field is left out, so it
/// is missing, as on the JSON path. `scratch` and `keys` are reused across
/// calls.
inline bool pod_matches(const duql::Query& q, const FoldEvent& ev,
                        const dftracer::utils::dstd::StringIntern& intern,
                        duql::ValueMap& scratch, dstd::String& keys) {
    using dftracer::utils::dataframe::FieldStatDomain;
    PodSource src(ev, intern);
    scratch.clear();
    dstd::String& decoded = keys;
    for (dstd::StringView f : q.fields()) {
        // Fields are column names; the event holds the flattened keys.
        const dstd::StringView key = common::flat_key_view(f, decoded);
        if (src.builtin(key) != duql::BuiltinField::None && !src.has(key)) {
            if (auto phase = src.unknown_phase(); phase && key == "ph")
                scratch[f] = duql::Cell::phase(std::move(*phase));
            else if (src.names_null(key))
                scratch[f] = duql::Cell::null();
            continue;
        }
        if (const auto* sp = src.special(key)) {
            if (*sp == FoldEvent::Special::JsonArray ||
                *sp == FoldEvent::Special::JsonObject)
                scratch[f] = duql::Cell::json(
                    src.value(key), *sp == FoldEvent::Special::JsonArray);
            else
                scratch[f] = special_cell(*sp);
            continue;
        }
        if (!src.has(key)) {
            if (q.has_expressions())
                if (auto c = container_cell(ev, intern, key))
                    scratch[f] = std::move(*c);
            continue;
        }
        if (src.builtin(key) == duql::BuiltinField::Ph) {
            scratch[f] = duql::Cell::phase(
                static_cast<std::int64_t>(phase_to_int(ev.phase)));
        } else if (const auto n = src.number_typed(key)) {
            switch (n->domain) {
                case FieldStatDomain::I64:
                    scratch[f] = n->i;
                    break;
                case FieldStatDomain::U64:
                    scratch[f] = n->u;
                    break;
                case FieldStatDomain::F64:
                    scratch[f] = n->d;
                    break;
            }
        } else {
            scratch[f] = src.value(key);
        }
    }
    // An any() field reads the flattened positions `<path>.<k>`, of the root
    // when it holds a value there and `path` names no arg.
    dstd::String position;
    for (const dstd::String& name : q.any_paths()) {
        const dstd::StringView path = common::flat_key_view(name, decoded);
        const dstd::StringView bare = src.below_args(path);
        // The evaluator reads the positions under the column name.
        const auto at = [&](dstd::StringView held) -> const dstd::String* {
            if (held.size() <= bare.size() || !held.starts_with(bare) ||
                held[bare.size()] != '.')
                return nullptr;
            position.assign(name);
            position.append(held.substr(bare.size()));
            return &position;
        };
        for (const FoldEvent::Side side : src.sides(path)) {
            if (!src.is_list(path, side)) continue;
            for (const auto& [key, value] : values_of(ev, side)) {
                const dstd::String* slot = at(intern.resolve(key));
                if (!slot) continue;
                scratch[*slot] = std::visit(
                    [&](auto x) -> duql::LiteralValue {
                        if constexpr (std::is_same_v<decltype(x),
                                                     std::uint32_t>)
                            return dstd::String(intern.resolve(x));
                        else
                            return x;
                    },
                    value);
            }
            for (const auto& s : ev.specials) {
                if (s.side != side || s.kind == FoldEvent::Special::JsonArray ||
                    s.kind == FoldEvent::Special::JsonObject ||
                    s.kind == FoldEvent::Special::List)
                    continue;
                if (const dstd::String* slot = at(intern.resolve(s.key)))
                    scratch[*slot] = special_cell(s.kind);
            }
        }
    }
    return q.evaluate(scratch);
}

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_EVENT_SOURCE_H
