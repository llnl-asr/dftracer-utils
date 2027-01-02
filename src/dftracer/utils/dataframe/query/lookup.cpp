// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/query/keyed_rows.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/decorrelate.h>
#include <dftracer/utils/json/record_parser.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <utility>

namespace dftracer::utils::dataframe::query {

namespace {

dstd::Unexpected<dstd::Error> fail(dstd::StringView why) {
    return common::make_error(common::ErrorCode::InvalidArgument,
                              dstd::fmt<"View::duql {}">(why));
}

dstd::Unexpected<dstd::Error> raise(const duql::DuqlError& error) {
    return common::make_error(common::ErrorCode::InvalidArgument,
                              error.message);
}

bool bit(const dataframe::Series& s, std::int64_t r) {
    const auto* bits = s.data<std::uint8_t>();
    return (bits[r >> 3] >> (r & 7)) & 1;
}

template <class T>
bool int_key(dstd::String& out, const dataframe::Series& s, std::int64_t r) {
    const T v = s.data<T>()[r];
    if constexpr (std::is_signed_v<T>) {
        if (v < 0) {
            duql::append_int_key(
                out, true,
                std::uint64_t{0} -
                    static_cast<std::uint64_t>(static_cast<std::int64_t>(v)));
            return true;
        }
    }
    duql::append_int_key(out, false, static_cast<std::uint64_t>(v));
    return true;
}

// Row `r` of a FLAT column as the row evaluator reads it.
dstd::Optional<duql::LookupCell> cell_of(const dataframe::Series& s,
                                         std::int64_t r) {
    if (s.is_null(r)) return duql::LookupCell{};
    switch (s.type()) {
        case dataframe::TypeId::Int8:
        case dataframe::TypeId::Int16:
        case dataframe::TypeId::Int32:
        case dataframe::TypeId::Int64:
        case dataframe::TypeId::Uint8:
        case dataframe::TypeId::Uint16:
        case dataframe::TypeId::Uint32:
            return duql::LookupCell{static_cast<std::int64_t>(read_u64(s, r))};
        case dataframe::TypeId::Uint64:
            return duql::LookupCell{s.data<std::uint64_t>()[r]};
        case dataframe::TypeId::Float32:
            return duql::LookupCell{static_cast<double>(s.data<float>()[r])};
        case dataframe::TypeId::Float64:
            return duql::LookupCell{s.data<double>()[r]};
        case dataframe::TypeId::Bool:
            return duql::LookupCell{bit(s, r)};
        case dataframe::TypeId::String:
        case dataframe::TypeId::LargeString:
            return duql::LookupCell{s.string_at(r)};
        default:
            return dstd::nullopt;
    }
}

}  // namespace

dstd::Result<void> reserve_key_part(dstd::String& out, std::size_t text_size) {
    constexpr std::size_t MARGIN = 64;
    const std::size_t need = out.size() + text_size + duql::MAX_KEY_PART_BYTES;
    if (need <= out.capacity()) return {};
    return dstd::try_reserve(out, need + MARGIN);
}

namespace {

dstd::Result<bool> try_append_string_key(dstd::String& out,
                                         dstd::StringView text) {
    DFTRACER_UTILS_TRY_VOID(reserve_key_part(out, text.size()));
    duql::append_string_key(out, text);
    return true;
}

}  // namespace

dstd::Result<bool> try_append_json_key(dstd::String& out,
                                       dstd::StringView text) {
    thread_local dftracer::utils::json::RecordParser parser;
    simdjson::dom::element el;
    const auto failure = parser.parse(text.data(), text.size()).get(el);
    if (failure == simdjson::MEMALLOC) return dstd::no_memory(text.size());
    if (failure != simdjson::SUCCESS) return false;
    DFTRACER_UTILS_TRY_VOID(reserve_key_part(out, 0));
    switch (el.type()) {
        case simdjson::dom::element_type::INT64: {
            const std::int64_t v = el.get_int64().value_unsafe();
            duql::append_int_key(
                out, v < 0,
                v < 0 ? std::uint64_t{0} - static_cast<std::uint64_t>(v)
                      : static_cast<std::uint64_t>(v));
            return true;
        }
        case simdjson::dom::element_type::UINT64:
            duql::append_int_key(out, false, el.get_uint64().value_unsafe());
            return true;
        case simdjson::dom::element_type::DOUBLE:
            return duql::append_double_key(out, el.get_double().value_unsafe());
        case simdjson::dom::element_type::STRING:
            return try_append_string_key(out, el.get_string().value_unsafe());
        case simdjson::dom::element_type::BOOL:
            duql::append_bool_key(out, el.get_bool().value_unsafe());
            return true;
        default:
            return false;
    }
}

namespace {

bool append_json_key(dstd::String& out, dstd::StringView text) {
    auto made = try_append_json_key(out, text);
    if (!made.has_value())
        memory::detail::out_of_memory(made.error().message());
    return *made;
}

}  // namespace

dstd::Result<MaybeOrdered> ordered_of(
    const dataframe::Series& s, std::int64_t r,
    dstd::FunctionRef<dstd::Result<dstd::StringView>(dstd::StringView)> keep) {
    if (s.is_null(r)) return MaybeOrdered{};
    auto real = [](double d) {
        return std::isnan(d) ? MaybeOrdered{} : MaybeOrdered{d};
    };
    auto whole = [&](auto v) {
        return MaybeOrdered{static_cast<std::int64_t>(v)};
    };
    switch (s.type()) {
        case dataframe::TypeId::Int8:
            return whole(s.data<std::int8_t>()[r]);
        case dataframe::TypeId::Int16:
            return whole(s.data<std::int16_t>()[r]);
        case dataframe::TypeId::Int32:
            return whole(s.data<std::int32_t>()[r]);
        case dataframe::TypeId::Int64:
            return whole(s.data<std::int64_t>()[r]);
        case dataframe::TypeId::Uint8:
            return whole(s.data<std::uint8_t>()[r]);
        case dataframe::TypeId::Uint16:
            return whole(s.data<std::uint16_t>()[r]);
        case dataframe::TypeId::Uint32:
            return whole(s.data<std::uint32_t>()[r]);
        case dataframe::TypeId::Uint64:
            return MaybeOrdered{s.data<std::uint64_t>()[r]};
        case dataframe::TypeId::Float32:
            return real(static_cast<double>(s.data<float>()[r]));
        case dataframe::TypeId::Float64:
            return real(s.data<double>()[r]);
        case dataframe::TypeId::Bool:
            return MaybeOrdered{bit(s, r)};
        case dataframe::TypeId::String:
        case dataframe::TypeId::LargeString:
            break;
        default:
            return MaybeOrdered{};
    }
    if (!s.is_json()) return MaybeOrdered{s.string_at(r)};
    thread_local dftracer::utils::json::RecordParser parser;
    const dstd::StringView text = s.string_at(r);
    simdjson::dom::element el;
    const auto failure = parser.parse(text.data(), text.size()).get(el);
    if (failure == simdjson::MEMALLOC) return dstd::no_memory(text.size());
    if (failure != simdjson::SUCCESS) return MaybeOrdered{};
    switch (el.type()) {
        case simdjson::dom::element_type::INT64:
            return MaybeOrdered{el.get_int64().value_unsafe()};
        case simdjson::dom::element_type::UINT64:
            return MaybeOrdered{el.get_uint64().value_unsafe()};
        case simdjson::dom::element_type::DOUBLE:
            return real(el.get_double().value_unsafe());
        case simdjson::dom::element_type::STRING: {
            DFTRACER_UTILS_TRY(const dstd::StringView kept,
                               keep(el.get_string().value_unsafe()));
            return MaybeOrdered{kept};
        }
        case simdjson::dom::element_type::BOOL:
            return MaybeOrdered{el.get_bool().value_unsafe()};
        default:
            return MaybeOrdered{};
    }
}

namespace {

bool integral(dataframe::TypeId t) {
    switch (t) {
        case dataframe::TypeId::Int8:
        case dataframe::TypeId::Int16:
        case dataframe::TypeId::Int32:
        case dataframe::TypeId::Int64:
        case dataframe::TypeId::Uint8:
        case dataframe::TypeId::Uint16:
        case dataframe::TypeId::Uint32:
        case dataframe::TypeId::Uint64:
        case dataframe::TypeId::Bool:
            return true;
        default:
            return false;
    }
}

// A float cell as a key: a NaN is one value, as in every join.
bool float_key(dstd::String& out, double v) {
    if (std::isnan(v)) {
        duql::append_nan_key(out);
        return true;
    }
    return duql::append_double_key(out, v);
}

}  // namespace

bool append_cell_key(dstd::String& out, const dataframe::Series& s,
                     std::int64_t r) {
    if (s.is_null(r)) return false;
    switch (s.type()) {
        case dataframe::TypeId::Int8:
            return int_key<std::int8_t>(out, s, r);
        case dataframe::TypeId::Int16:
            return int_key<std::int16_t>(out, s, r);
        case dataframe::TypeId::Int32:
            return int_key<std::int32_t>(out, s, r);
        case dataframe::TypeId::Int64:
            return int_key<std::int64_t>(out, s, r);
        case dataframe::TypeId::Uint8:
            return int_key<std::uint8_t>(out, s, r);
        case dataframe::TypeId::Uint16:
            return int_key<std::uint16_t>(out, s, r);
        case dataframe::TypeId::Uint32:
            return int_key<std::uint32_t>(out, s, r);
        case dataframe::TypeId::Uint64:
            return int_key<std::uint64_t>(out, s, r);
        case dataframe::TypeId::Float16:
            return float_key(out, static_cast<double>(dataframe::half_to_float(
                                      s.data<std::uint16_t>()[r])));
        case dataframe::TypeId::Float32:
            return float_key(out, static_cast<double>(s.data<float>()[r]));
        case dataframe::TypeId::Float64:
            return float_key(out, s.data<double>()[r]);
        case dataframe::TypeId::Bool:
            duql::append_bool_key(out, bit(s, r));
            return true;
        case dataframe::TypeId::String:
        case dataframe::TypeId::LargeString:
            if (s.is_json()) return append_json_key(out, s.string_at(r));
            duql::append_string_key(out, s.string_at(r));
            return true;
        default:
            return false;
    }
}

dstd::Result<bool> try_append_cell_key(dstd::String& out,
                                       const dataframe::Series& s,
                                       std::int64_t r) {
    const bool is_text = s.type() == dataframe::TypeId::String ||
                         s.type() == dataframe::TypeId::LargeString;
    if (s.is_null(r)) return false;
    if (!is_text) {
        DFTRACER_UTILS_TRY_VOID(reserve_key_part(out, 0));
        return append_cell_key(out, s, r);
    }
    return s.is_json() ? try_append_json_key(out, s.string_at(r))
                       : try_append_string_key(out, s.string_at(r));
}

dstd::Result<dataframe::DataFrame> flat_frame(dataframe::DataFrame f) {
    for (auto& c : f.columns) {
        if (c.is_flat()) continue;
        DFTRACER_UTILS_TRY(c, try_materialize(*c.handle()));
    }
    return f;
}

namespace {

std::uint64_t series_bytes(const dataframe::Series& s) {
    const std::int64_t n = s.length();
    std::uint64_t bytes =
        s.null_count() > 0 ? static_cast<std::uint64_t>((n + 7) / 8) : 0;
    switch (s.type()) {
        case dataframe::TypeId::String:
        case dataframe::TypeId::LargeString:
            bytes += static_cast<std::uint64_t>(n + 1) *
                     (s.type() == dataframe::TypeId::String ? 4 : 8);
            for (std::int64_t r = 0; r < n; ++r) bytes += s.string_at(r).size();
            return bytes;
        case dataframe::TypeId::List:
        case dataframe::TypeId::LargeList:
            bytes += static_cast<std::uint64_t>(n + 1) * 4;
            [[fallthrough]];
        case dataframe::TypeId::Struct:
            for (std::int64_t i = 0; i < s.num_children(); ++i)
                bytes += series_bytes(s.child(i));
            return bytes;
        default:
            return bytes + dataframe::buffer_bytes(s.type(), n);
    }
}

}  // namespace

std::uint64_t frame_bytes(const dataframe::DataFrame& f) {
    std::uint64_t bytes = 0;
    for (const auto& c : f.columns) bytes += series_bytes(c);
    return bytes;
}

dstd::Optional<std::size_t> column_of(const dataframe::DataFrame& f,
                                      dstd::StringView name) {
    for (std::size_t i = 0; i < f.names.size(); ++i)
        if (f.names[i] == name) return i;
    for (std::size_t i = 0; i < f.names.size(); ++i)
        if (f.names[i].size() == name.size() + 5 &&
            dstd::StringView(f.names[i]).starts_with("args.") &&
            dstd::StringView(f.names[i]).substr(5) == name)
            return i;
    return dstd::nullopt;
}

namespace {

// What the row `r` of the value column `arg`, whose place is `at`, adds to a
// range lookup of `read`.
template <class Keep>
dstd::Result<duql::RangeIndex::Node> range_leaf(duql::RangeIndex& ix,
                                                duql::RangeRead read,
                                                const dataframe::Series& arg,
                                                std::int64_t r, std::int64_t at,
                                                Keep&& keep) {
    duql::RangeIndex::Node leaf;
    if (arg.is_null(r)) return leaf;
    if (read == duql::RangeRead::CountValues) {
        leaf.count = 1;
        return leaf;
    }
    DFTRACER_UTILS_TRY(const MaybeOrdered value, ordered_of(arg, r, keep));
    switch (read) {
        case duql::RangeRead::CountIf: {
            const auto* yes = value ? std::get_if<bool>(&*value) : nullptr;
            leaf.count = yes && *yes ? 1 : 0;
            break;
        }
        case duql::RangeRead::Sum:
        case duql::RangeRead::Mean:
            leaf.count = 1;
            if (ix.integral)
                leaf.isum = std::visit(
                    [](const auto& x) -> duql::RangeWide {
                        using T = std::decay_t<decltype(x)>;
                        if constexpr (std::is_same_v<T, bool>)
                            return x ? 1 : 0;
                        else if constexpr (std::is_same_v<T, std::int64_t> ||
                                           std::is_same_v<T, std::uint64_t>)
                            return static_cast<duql::RangeWide>(x);
                        else
                            return 0;
                    },
                    *value);
            else
                leaf.fsum = value ? std::get<double>(*value) : std::nan("");
            break;
        case duql::RangeRead::Min:
        case duql::RangeRead::Max:
            ix.args[static_cast<std::size_t>(at)] = value;
            if (value) leaf.best = at;
            break;
        case duql::RangeRead::CountValues:
        case duql::RangeRead::None:
        case duql::RangeRead::Rows:
        case duql::RangeRead::Count:
            break;
    }
    return leaf;
}

// Makes the range index of `t`, whose rows are by key, over the range column
// `range` and the value column `value`, and orders the rows of each key by
// their range value.
dstd::Result<void> index_range(duql::LookupTable& t, duql::RangeRead read,
                               std::size_t range,
                               dstd::Optional<std::size_t> value) {
    auto ix = dstd::make_shared<duql::RangeIndex>();
    const dataframe::DataFrame& f = *t.frame;
    const dataframe::Series& by = f.columns[range];
    const dataframe::Series* arg = value ? &f.columns[*value] : nullptr;
    const bool tree =
        read != duql::RangeRead::Rows && read != duql::RangeRead::Count;
    if ((read == duql::RangeRead::Sum || read == duql::RangeRead::Mean) &&
        arg) {
        const dataframe::TypeId type = arg->type();
        const bool number = integral(type) ||
                            type == dataframe::TypeId::Float32 ||
                            type == dataframe::TypeId::Float64 ||
                            arg->null_count() == arg->length();
        if (!number || arg->is_json())
            return fail(
                dstd::fmt<"'{}' sums a column that is not a typed number; "
                          "cast it with int() or float() in the "
                          "sub-query">(t.name));
        ix->integral = integral(type);
    }
    const auto keep =
        [&ix](dstd::StringView text) -> dstd::Result<dstd::StringView> {
        if (!ix->texts)
            ix->texts.emplace(memory::root_pool(), "range lookup texts");
        auto* const at =
            static_cast<char*>(ix->texts->try_allocate(text.size(), 1));
        if (at == nullptr) return dstd::no_memory(text.size());
        std::copy(text.begin(), text.end(), at);
        return dstd::StringView(at, text.size());
    };
    DFTRACER_UTILS_TRY_VOID(ix->values.try_resize(t.rows.size()));
    if (tree)
        DFTRACER_UTILS_TRY_VOID(ix->tree.try_assign(2 * t.rows.size(), {}));
    if (read == duql::RangeRead::Min || read == duql::RangeRead::Max)
        DFTRACER_UTILS_TRY_VOID(ix->args.try_assign(t.rows.size(), {}));
    struct Row {
        duql::Ordered value;
        std::int64_t row;
    };
    dstd::RawBuffer<Row> sorted;
    for (std::size_t k = 0; k + 1 < t.starts.size(); ++k) {
        const std::int64_t first = t.starts[k];
        const std::int64_t count = t.starts[k + 1] - first;
        sorted.clear();
        for (std::int64_t i = first; i < first + count; ++i) {
            const std::int64_t r = t.rows[static_cast<std::size_t>(i)];
            DFTRACER_UTILS_TRY(const MaybeOrdered v, ordered_of(by, r, keep));
            DFTRACER_UTILS_TRY_VOID(sorted.try_push_back(Row{*v, r}));
        }
        std::sort(sorted.begin(), sorted.end(), [](const Row& a, const Row& b) {
            const int c = duql::compare_ordered(a.value, b.value);
            return c != 0 ? c < 0 : a.row < b.row;
        });
        for (std::int64_t i = 0; i < count; ++i) {
            const Row& s = sorted[static_cast<std::size_t>(i)];
            const std::int64_t at = first + i;
            t.rows[static_cast<std::size_t>(at)] = s.row;
            ix->values[static_cast<std::size_t>(at)] = s.value;
            if (!tree || arg == nullptr) continue;
            DFTRACER_UTILS_TRY(
                ix->tree[static_cast<std::size_t>(first + at + count)],
                range_leaf(*ix, read, *arg, s.row, at, keep));
        }
    }
    if (tree) duql::build_range_tree(*ix, read, t.starts);
    t.range = std::move(ix);
    return {};
}

}  // namespace

dstd::Result<dstd::SharedPtr<const duql::LookupTable>> make_lookup_table(
    const duql::TLookup& l, dstd::SharedPtr<const dataframe::DataFrame> frame) {
    if (joined(l))
        return fail(dstd::fmt<"'{}' reads its rows through a join, not a "
                              "table">(l.name));
    const dataframe::DataFrame& f = *frame;
    dstd::Vector<std::size_t> columns;
    dstd::Optional<std::size_t> range;
    if (l.range != duql::RangeRead::None) {
        range = column_of(f, duql::CORRELATED_RANGE);
        if (!range)
            return fail(dstd::fmt<"'{}' has no column '{}'">(
                l.name, duql::CORRELATED_RANGE));
    }
    switch (l.kind) {
        case duql::LookupKind::In:
            if (!range && f.columns.size() != l.keys.size())
                return fail(
                    dstd::fmt<"'{}' gives {} columns; 'in' compares {}">(
                        l.name, f.columns.size(),
                        l.keys.size() - l.correlated));
            for (std::size_t i = 0; i < f.columns.size(); ++i)
                if (!range || i != *range) columns.push_back(i);
            break;
        case duql::LookupKind::Arrow:
            for (const auto& target : l.target) {
                const auto c = column_of(f, target);
                if (!c)
                    return fail(
                        dstd::fmt<"'{}' has no key column '{}' for '->'">(
                            l.name, target));
                columns.push_back(*c);
            }
            break;
        case duql::LookupKind::Scalar:
            if (!l.keys.empty()) {
                for (const auto& target : l.target) {
                    const auto c = column_of(f, target);
                    if (!c)
                        return fail(dstd::fmt<"'{}' has no key column '{}'">(
                            l.name, target));
                    columns.push_back(*c);
                }
            } else if (f.columns.size() != 1 || f.num_rows() > 1)
                return fail(
                    dstd::fmt<"the sub-query '{}' gives {} rows and {} "
                              "columns; a sub-query in an expression gives "
                              "one row and one column">(l.name, f.num_rows(),
                                                        f.columns.size()));
            break;
    }
    if (std::any_of(frame->columns.begin(), frame->columns.end(),
                    [](const dataframe::Series& c) { return !c.is_flat(); })) {
        dataframe::DataFrame shared;
        shared.names = frame->names;
        for (const dataframe::Series& c : frame->columns)
            shared.columns.push_back(c.share());
        DFTRACER_UTILS_TRY(auto flat, flat_frame(std::move(shared)));
        frame = dstd::make_shared<const dataframe::DataFrame>(std::move(flat));
    }
    auto t = dstd::make_shared<duql::LookupTable>();
    t->name = l.name;
    t->frame = std::move(frame);
    t->key_columns = std::move(columns);
    dstd::Vector<const dataframe::Series*> keys;
    for (const std::size_t c : t->key_columns)
        keys.push_back(&t->frame->columns[c]);
    DFTRACER_UTILS_TRY(
        KeyedRows by_key,
        keyed_rows(keys, static_cast<std::size_t>(t->frame->num_rows()),
                   [&](std::int64_t r) -> dstd::Result<bool> {
                       if (!range) return true;
                       const auto keep = [](dstd::StringView text) {
                           return dstd::Result<dstd::StringView>(text);
                       };
                       DFTRACER_UTILS_TRY(
                           const MaybeOrdered v,
                           ordered_of(t->frame->columns[*range], r, keep));
                       return v.has_value();
                   }));
    t->starts = std::move(by_key.starts);
    t->rows = std::move(by_key.rows);
    t->id_of = [ids = std::move(by_key.ids)](dstd::StringView key) {
        return static_cast<std::int64_t>(
            ids->find(dstd::hash::xxh3_64(key), key));
    };
    if (l.kind == duql::LookupKind::Arrow)
        t->value = column_of(*t->frame, l.column);
    if (l.kind == duql::LookupKind::Scalar && l.keys.empty() &&
        !t->frame->columns.empty())
        t->value = 0;
    if (l.kind == duql::LookupKind::Scalar && !l.keys.empty())
        t->value = column_of(*t->frame, l.column);
    if (range) {
        if (auto ok = index_range(*t, l.range, *range, t->value); !ok)
            return ok.error();
    }
    if (t->value) {
        const dataframe::Series& v = t->frame->columns[*t->value];
        if (v.length() > 0)
            t->cell = [&v](std::int64_t r) { return cell_of(v, r); };
    }
    return t;
}

dstd::String row_key(dstd::Span<const dataframe::Series* const> keys,
                     std::int64_t r) {
    dstd::String key;
    for (const auto* k : keys) append_cell_key(key, *k, r);
    return key;
}

dstd::Result<Matches> match(const duql::LookupTable& table,
                            dstd::Span<const dataframe::Series* const> keys,
                            std::int64_t n) {
    Matches m;
    DFTRACER_UTILS_TRY_VOID(
        m.offsets.try_reserve(static_cast<std::size_t>(n) + 1));
    m.offsets.push_back(0);
    dstd::String key;
    for (std::int64_t r = 0; r < n; ++r) {
        DFTRACER_UTILS_TRY(const bool has_key, set_row_key(key, keys, r));
        if (has_key) {
            const auto hits = table.find(key);
            const std::size_t at = m.rows.size();
            DFTRACER_UTILS_TRY_VOID(m.rows.try_resize(at + hits.size()));
            std::copy(hits.begin(), hits.end(), m.rows.begin() + at);
        }
        m.offsets.push_back(static_cast<std::int64_t>(m.rows.size()));
    }
    return m;
}

dstd::Result<bool> same_cell(const dataframe::Series& x, std::int64_t a,
                             const dataframe::Series& y, std::int64_t b) {
    dstd::String ka;
    dstd::String kb;
    const auto is_same = [&](bool ha, bool hb) {
        return ha && hb ? ka == kb : ha == hb && x.is_null(a) == y.is_null(b);
    };
    // Text is read in any layout, other values only in a FLAT column.
    const auto is_text = [](const dataframe::Series& s) {
        const dataframe::TypeId type = s.type();
        return type == dataframe::TypeId::String ||
               type == dataframe::TypeId::LargeString;
    };
    const bool is_x_text = is_text(x);
    const bool is_y_text = is_text(y);
    const auto is_flat = [](const dataframe::Series& s) {
        return s.encoding() == dataframe::Encoding::Flat;
    };
    // The key of one number is so short that a text holds it with no block.
    if (!is_x_text && !is_y_text && is_flat(x) && is_flat(y))
        return is_same(append_cell_key(ka, x, a), append_cell_key(kb, y, b));
    if (is_x_text && is_y_text && !x.is_json() && !y.is_json() &&
        !x.is_null(a) && !y.is_null(b))
        return x.string_at(a) == y.string_at(b);
    const auto key_of = [&](dstd::String& out, const dataframe::Series& s,
                            std::int64_t r) -> dstd::Result<bool> {
        if (is_flat(s) || is_text(s)) return try_append_cell_key(out, s, r);
        const std::int64_t row[] = {r};
        DFTRACER_UTILS_TRY(const dataframe::Series one,
                           try_take_flat(*s.handle(), row));
        return try_append_cell_key(out, one, 0);
    };
    DFTRACER_UTILS_TRY(const bool ha, key_of(ka, x, a));
    DFTRACER_UTILS_TRY(const bool hb, key_of(kb, y, b));
    return is_same(ha, hb);
}

namespace {

dstd::Result<dataframe::Series> range_column(
    const duql::TLookup& t, const duql::LookupTable& table,
    dstd::Span<const dataframe::Series* const> keys, std::int64_t n) {
    const std::size_t bounds = (t.low ? 1 : 0) + (t.high ? 1 : 0);
    const std::size_t keyed = keys.size() - bounds;
    const std::size_t subject = keys.size() - t.correlated;
    const bool in = t.kind == duql::LookupKind::In;
    const bool picks = !in && (t.range == duql::RangeRead::Rows ||
                               t.range == duql::RangeRead::Min ||
                               t.range == duql::RangeRead::Max);
    const bool reals =
        t.range == duql::RangeRead::Mean ||
        (t.range == duql::RangeRead::Sum && !table.range->integral);
    MarkedBits bits;
    RowVector pick;
    MarkedColumn<std::int64_t> ints;
    MarkedColumn<double> doubles;
    if (in) {
        DFTRACER_UTILS_TRY(bits, MarkedBits::try_make(n));
    } else if (picks) {
        DFTRACER_UTILS_TRY_VOID(
            pick.try_assign(static_cast<std::size_t>(n), -1));
    } else if (reals) {
        DFTRACER_UTILS_TRY(doubles, MarkedColumn<double>::try_make(n, 0));
    } else {
        DFTRACER_UTILS_TRY(ints, MarkedColumn<std::int64_t>::try_make(n, 0));
    }
    dstd::String key;
    dstd::String texts[2];
    const auto bound_of =
        [&](const dataframe::Series& s, std::int64_t r,
            dstd::String& text) -> dstd::Result<MaybeOrdered> {
        return ordered_of(
            s, r, [&](dstd::StringView v) -> dstd::Result<dstd::StringView> {
                DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(text, v.size()));
                text.assign(v);
                return dstd::StringView(text);
            });
    };
    for (std::int64_t r = 0; r < n; ++r) {
        key.clear();
        std::size_t known = 0;
        for (; known < keyed; ++known) {
            DFTRACER_UTILS_TRY(const bool has_key,
                               try_append_cell_key(key, *keys[known], r));
            if (!has_key) break;
        }
        if (in && known < subject) continue;
        MaybeOrdered low;
        MaybeOrdered high;
        std::size_t b = keyed;
        if (t.low) {
            DFTRACER_UTILS_TRY(low, bound_of(*keys[b++], r, texts[0]));
        }
        if (t.high) {
            DFTRACER_UTILS_TRY(high, bound_of(*keys[b], r, texts[1]));
        }
        duql::RangeAnswer a;
        if (known == keyed) {
            a = duql::range_answer(t, table, key, low, high);
        } else if (t.range == duql::RangeRead::Count ||
                   t.range == duql::RangeRead::CountValues ||
                   t.range == duql::RangeRead::CountIf) {
            a.number = duql::Number{std::int64_t{0}};
        }
        if (in)
            bits.set(r, (a.rows > 0) != t.negated);
        else if (picks)
            pick[static_cast<std::size_t>(r)] = a.row;
        else if (a.number && reals)
            doubles.set(r, std::get<double>(*a.number));
        else if (a.number)
            ints.set(r, std::get<std::int64_t>(*a.number));
    }
    if (const auto failure = t.slot->failure.get()) return raise(*failure);
    if (in) return bits.finish();
    if (picks) {
        if (!table.value) return try_nulls(dataframe::TypeId::Bool, n);
        return try_take(*table.frame->columns[*table.value].handle(), pick);
    }
    return reals ? std::move(doubles).finish(dataframe::TypeId::Float64)
                 : std::move(ints).finish(dataframe::TypeId::Int64);
}

// The Bool column of an `in`: whether `is_hit(row)` is not `negated`, null for
// a row with no value in one of the first `subject` columns of `keys`.
template <class IsHit>
dstd::Result<dataframe::Series> hits_column(
    dstd::Span<const dataframe::Series* const> keys, std::size_t subject,
    std::int64_t n, bool negated, IsHit&& is_hit) {
    DFTRACER_UTILS_TRY(MarkedBits out, MarkedBits::try_make(n));
    dstd::String key;
    for (std::int64_t r = 0; r < n; ++r) {
        DFTRACER_UTILS_TRY(const bool has_key,
                           set_row_key(key, keys.first(subject), r));
        if (has_key) out.set(r, is_hit(r) != negated);
    }
    return out.finish();
}

}  // namespace

dstd::Result<dataframe::Series> lookup_column(
    const duql::TLookup& t, dstd::Span<const dataframe::Series* const> keys,
    std::int64_t n) {
    const duql::LookupTable* table = t.slot ? t.slot->table.get() : nullptr;
    if (!table)
        return fail(
            dstd::fmt<"'{}' was read before its rows were bound">(t.name));
    if (t.range != duql::RangeRead::None)
        return range_column(t, *table, keys, n);
    const dataframe::DataFrame& f = *table->frame;
    if (t.kind == duql::LookupKind::Scalar) {
        if (f.num_rows() == 0 || f.columns.empty())
            return try_nulls(dataframe::TypeId::Bool, n);
        RowVector first;
        DFTRACER_UTILS_TRY_VOID(
            first.try_assign(static_cast<std::size_t>(n), 0));
        return try_take(*f.columns[0].handle(), first);
    }
    DFTRACER_UTILS_TRY(const Matches m, match(*table, keys, n));
    if (t.kind == duql::LookupKind::In)
        return hits_column(keys, t.keys.size() - t.correlated, n, t.negated,
                           [&](std::int64_t r) {
                               const auto i = static_cast<std::size_t>(r);
                               return m.offsets[i + 1] > m.offsets[i];
                           });
    if (!table->value) return try_nulls(dataframe::TypeId::Bool, n);
    const dataframe::Series& value = f.columns[*table->value];
    RowVector pick;
    DFTRACER_UTILS_TRY_VOID(pick.try_assign(static_cast<std::size_t>(n), -1));
    for (std::int64_t r = 0; r < n; ++r) {
        const auto i = static_cast<std::size_t>(r);
        const std::int64_t lo = m.offsets[i];
        const std::int64_t hi = m.offsets[i + 1];
        if (lo == hi) continue;
        const std::int64_t first = m.rows[static_cast<std::size_t>(lo)];
        for (std::int64_t h = lo + 1; h < hi; ++h) {
            DFTRACER_UTILS_TRY(const bool is_same,
                               same_cell(value, first, value,
                                         m.rows[static_cast<std::size_t>(h)]));
            if (!is_same)
                return raise(
                    duql::conflict_error(*table, t.column, row_key(keys, r)));
        }
        pick[i] = first;
    }
    return try_take(*value.handle(), pick);
}

dstd::Result<dataframe::Series> in_column(
    dstd::Span<const dataframe::Series* const> keys, std::size_t subject,
    const dataframe::Series& matched, bool negated) {
    return hits_column(keys, subject, matched.length(), negated,
                       [&](std::int64_t r) { return !matched.is_null(r); });
}

dstd::Result<dataframe::Series> scalar_column(
    dstd::StringView name, dstd::Span<const dataframe::Series* const> keys,
    const dataframe::Series& nest, std::size_t field,
    const dataframe::DataFrame* empty) {
    const std::int64_t n = nest.length();
    const std::int32_t* off = nest.offsets();
    dataframe::DataFrame values;
    values.names.push_back(dstd::SharedString{duql::CORRELATED_VALUE});
    values.columns.push_back(
        nest.child(0).child(static_cast<std::int64_t>(field)));
    std::int64_t none = -1;
    if (empty) {
        if (empty->num_rows() != 1)
            return fail(dstd::fmt<"'{}' over no rows gives {} rows, not one">(
                name, empty->num_rows()));
        none = values.num_rows();
        const dataframe::DataFrame* const parts[] = {&values, empty};
        dstd::Result<dataframe::DataFrame> merged =
            dataframe::concat(parts, dataframe::ConcatHow::Diagonal);
        if (!merged) return merged.error();
        values = std::move(*merged);
    }
    RowVector pick;
    DFTRACER_UTILS_TRY_VOID(pick.try_assign(static_cast<std::size_t>(n), none));
    for (std::int64_t r = 0; r < n; ++r) {
        const std::int64_t rows = nest.is_null(r) ? 0 : off[r + 1] - off[r];
        if (rows > 1)
            return raise(duql::scalar_conflict_error(
                name, row_key(keys, r), static_cast<std::size_t>(rows)));
        if (rows == 1) pick[static_cast<std::size_t>(r)] = off[r];
    }
    const auto v = column_of(values, duql::CORRELATED_VALUE);
    return try_take(*values.columns[*v].handle(), pick);
}

}  // namespace dftracer::utils::dataframe::query
