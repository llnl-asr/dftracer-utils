// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/viz/request_filter.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/duql/types.h>
#include <dftracer/utils/json/value.h>

#include <cmath>
#include <cstdint>
#include <utility>
#include <variant>

namespace dftracer::utils::domains::server {

using duql::LiteralValue;
using trace::views::ViewDefinition;

namespace {

/// A value of a request: a text, or a JSON number or bool by its token.
struct RequestValue {
    enum class Kind : std::uint8_t { Unusable, Text, Number, Bool };
    Kind kind = Kind::Unusable;
    dstd::String text;
};

/// What the value of a field is compared as.
enum class FieldKind : std::uint8_t {
    Number,
    Text,
    /// A field with no type of its own, whose records can hold either.
    Open
};

FieldKind kind_of(dstd::StringView field, const TraceFields& fields) {
    if (fields.by_path)
        return field == fields.time || field == fields.duration
                   ? FieldKind::Number
                   : FieldKind::Open;
    const auto builtin = duql::builtin_field(field);
    if (builtin == duql::BuiltinField::None) return FieldKind::Open;
    return duql::is_number_field(builtin) ? FieldKind::Number : FieldKind::Text;
}

LiteralValue number_from(double v) {
    if (v == std::floor(v)) {
        if (v >= -0x1p63 && v < 0x1p63) return static_cast<std::int64_t>(v);
        if (v >= 0 && v < 0x1p64) return static_cast<std::uint64_t>(v);
    }
    return v;
}

// The power of ten that changes microseconds to a unit of `unit_us` of them.
int shift_to(double unit_us) {
    return -static_cast<int>(std::lround(std::log10(unit_us)));
}

/// A filter as duql text with each value as a parameter.
class FilterText {
   public:
    explicit FilterText(const TraceFields& fields) : fields_(fields) {}

    void add(dstd::StringView field, dstd::StringView op, LiteralValue value) {
        next();
        compare(field, op, std::move(value));
    }

    /// A value of the request, `shift` as in duql::number_from_text().
    void add_request(dstd::StringView field, dstd::StringView op,
                     RequestValue value, int shift = 0) {
        using Kind = RequestValue::Kind;
        if (field.empty() || op.empty() || value.kind == Kind::Unusable)
            return refuse();
        const FieldKind kind = kind_of(field, fields_);
        if (kind == FieldKind::Text)
            return add(field, op, std::move(value.text));
        if (value.kind == Kind::Bool) {
            if (kind == FieldKind::Number) return refuse();
            return add(field, op, value.text == "true");
        }
        auto number = duql::number_from_text(value.text, shift);
        if (!number) {
            if (kind == FieldKind::Number || value.kind == Kind::Number)
                return refuse();
            return add(field, op, std::move(value.text));
        }
        // The field holds whole numbers, which a rounded one must not equal.
        if (const auto* v = std::get_if<double>(&*number);
            v && kind == FieldKind::Number && op == "==" &&
            *v == std::floor(*v) && std::abs(*v) < 0x1p64)
            return refuse();
        // The viewer shows NO_ID for an event with no pid or tid.
        if (!fields_.by_path && (field == "pid" || field == "tid") &&
            op == "==" &&
            *number == LiteralValue{static_cast<std::int64_t>(NO_ID.bits)}) {
            next();
            dstd::fmt_append<"({} is null or {} is missing)">(text_, field,
                                                              field);
            return;
        }
        if (kind == FieldKind::Number || value.kind == Kind::Number ||
            op != "==")
            return add(field, op, std::move(*number));
        next();
        text_ += '(';
        compare(field, op, std::move(*number));
        text_ += " or ";
        compare(field, op, std::move(value.text));
        text_ += ')';
    }

    /// The process or thread `id` of a request. A path record shows a text
    /// that spells an int64 as that number, and 0 where it has no id.
    void add_id(dstd::StringView field, dstd::StringView id) {
        if (id.empty()) return;
        const auto number = duql::number_from_text(id);
        if (fields_.by_path && field.empty() &&
            number == LiteralValue{std::int64_t{0}})
            return;
        if (!fields_.by_path || field.empty() || !number)
            return add_request(
                field, "==", {RequestValue::Kind::Text, dstd::String(id)});
        // No id is a fraction, and a rounded one must not equal a whole one.
        if (std::holds_alternative<double>(*number))
            return add(field, "==", dstd::String(id));
        const auto* whole = std::get_if<std::int64_t>(&*number);
        // A text past int64 shows as a hash.
        if (!whole) return add(field, "==", *number);
        next();
        text_ += '(';
        compare(field, "==", *number);
        text_ += " or ";
        if (*whole == 0) {
            compare(field, "~", dstd::String("^-?0+\\z"));
            dstd::fmt_append<" or {} is missing">(text_, field);
        } else {
            const dstd::String digits = dstd::to_string(*whole);
            const bool is_negative = *whole < 0;
            compare(field, "~",
                    dstd::fmt<"^{}0*{}\\z">(
                        is_negative ? "-" : "",
                        dstd::StringView(digits).substr(is_negative ? 1 : 0)));
        }
        text_ += ')';
    }

    /// Makes the whole filter match nothing.
    void refuse() { is_refused_ = true; }

    void finish(ViewDefinition& view) const {
        if (!is_refused_ && text_.empty()) return;
        if (!is_refused_) view.with_query(text_, params_);
        if (!view.query) view.with_query("ts is null and ts is not null");
    }

   private:
    void next() {
        if (!text_.empty()) text_ += " and ";
    }

    void compare(dstd::StringView field, dstd::StringView op,
                 LiteralValue value) {
        dstd::String name = dstd::fmt<"v{}">(params_.size());
        dstd::fmt_append<"{} {} ${}">(text_, field, op, name);
        params_.insert_or_assign(std::move(name),
                                 duql::ParamValue{std::move(value)});
    }

    const TraceFields& fields_;
    dstd::String text_;
    duql::Params params_;
    bool is_refused_ = false;
};

/// A lane or a filter of a request. A member that is absent or has the wrong
/// type is empty.
struct Clause {
    dstd::String field;
    dstd::String op;
    RequestValue value;
};

dstd::String text_of(json::Value& v) {
    return dstd::String(v.as_string().value_or(dstd::StringView()));
}

RequestValue value_of(json::Value& v) {
    using Kind = RequestValue::Kind;
    switch (v.type()) {
        case json::Value::Type::String:
            if (const auto text = v.as_string())
                return {Kind::Text, dstd::String(*text)};
            return {};
        case json::Value::Type::Int:
        case json::Value::Type::Double:
            return {Kind::Number, dstd::String(v.raw())};
        case json::Value::Type::Bool:
            return {Kind::Bool, dstd::String(v.raw())};
        default:
            return {};
    }
}

/// Calls `fn` with each clause of `text`, a JSON array of objects or one
/// object. Another text, or one that is no JSON, gives a clause with no field.
template <class Fn>
void for_each_clause(dstd::StringView text, Fn fn) {
    json::Document document;
    auto root = document.parse(text);
    if (!root) return fn(Clause{});
    const auto read = [&](json::Value item) {
        Clause clause;
        if (item.type() == json::Value::Type::Object)
            item.for_each_member([&](dstd::StringView key, json::Value v) {
                if (key == "value") {
                    clause.value = value_of(v);
                } else if (key == "op") {
                    clause.op = text_of(v);
                } else if (key == "field" || key == "fields") {
                    clause.field = text_of(v);
                }
            });
        fn(clause);
    };
    if (root->type() == json::Value::Type::Array)
        root->for_each_element(read);
    else
        read(std::move(*root));
    if (root->is_malformed()) fn(Clause{});
}

dstd::StringView duql_op(dstd::StringView op) {
    if (op == "=") return "==";
    if (op == ">=" || op == "<=" || op == ">" || op == "<") return op;
    return {};
}

}  // namespace

ViewDefinition build_viz_view(const QueryParams& params, double begin,
                              double end, double min_dur,
                              const TraceFields& fields) {
    ViewDefinition view;
    view.name = "viz_query";
    view.description = "Visualization query";

    FilterText filter(fields);
    if (!fields.by_path) {
        filter.add("ts", ">=", number_from(begin));
        filter.add("ts", "<=", number_from(end));
        if (min_dur > 0)
            filter.add("dur", ">=", number_from(std::floor(min_dur)));
    } else if (min_dur > 0 && !fields.duration.empty()) {
        filter.add_request(
            fields.duration,
            ">=", {RequestValue::Kind::Number, dstd::double_text(min_dur)},
            shift_to(fields.duration_us));
    }

    if (const auto lanes = params.get("lanes"); !lanes.empty())
        for_each_clause(lanes, [&](Clause c) {
            filter.add_request(c.field, "==", std::move(c.value));
        });
    if (const auto filters = params.get("filters"); !filters.empty())
        for_each_clause(filters, [&](Clause c) {
            const dstd::StringView op = duql_op(c.op);
            // These names take microseconds.
            if (c.field == "begin" || c.field == "end")
                filter.add_request(fields.time, op, std::move(c.value),
                                   shift_to(fields.time_us));
            else if (c.field == "duration")
                filter.add_request(fields.duration, op, std::move(c.value),
                                   shift_to(fields.duration_us));
            else
                filter.add_request(c.field, op, std::move(c.value));
        });

    filter.add_id(fields.entity, params.get("pid"));
    filter.add_id(fields.lane, params.get("tid"));
    if (const auto cat = params.get("cat"); !cat.empty())
        filter.add_request("cat",
                           "==", {RequestValue::Kind::Text, dstd::String(cat)});

    const auto text = params.get("duql");
    auto query = duql::try_parse(text);
    if (!text.empty() && !query) filter.refuse();
    filter.finish(view);
    if (query)
        view.with_query(view.query ? duql::conjoin(*view.query, *query)
                                   : std::move(*query));
    return view;
}

}  // namespace dftracer::utils::domains::server
