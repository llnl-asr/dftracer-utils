// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/prune.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/artifact/value_filter.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/variant.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <utility>
#include <variant>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;
using dataframe::CmpOp;
using dataframe::Expr;
using dataframe::Pushed;
using dataframe::Scalar;
using dataframe::Series;
using dataframe::TypeId;

namespace {

using Parts = dstd::Vector<std::uint8_t>;
using Value =
    dstd::Variant<std::int64_t, std::uint64_t, double, dstd::StringView>;

/// A longer list of values asks for more filter rows than the parts it saves.
constexpr std::size_t MAX_VALUES = 64;

dstd::Optional<Value> value_of(const Scalar& scalar) {
    switch (scalar.tag()) {
        case DFTU_SCALAR_TAG_I64:
            return Value(scalar.i64());
        case DFTU_SCALAR_TAG_U64:
            return Value(scalar.u64());
        case DFTU_SCALAR_TAG_F64:
            if (std::isnan(scalar.f64())) return dstd::nullopt;
            return Value(scalar.f64());
        case DFTU_SCALAR_TAG_STR:
            return Value(scalar.str());
        default:
            return dstd::nullopt;
    }
}

/// The values of an `in`. They point into @p values, which must be FLAT.
dstd::Optional<dstd::Vector<Value>> values_of(const Series& values) {
    if (values.null_count() != 0) return dstd::nullopt;
    const bool is_text =
        values.type() == TypeId::String || values.type() == TypeId::LargeString;
    dstd::Vector<Value> out;
    out.reserve(static_cast<std::size_t>(values.length()));
    for (std::int64_t i = 0; i < values.length(); ++i) {
        if (is_text) {
            out.emplace_back(values.string_at(i));
        } else if (values.type() == TypeId::Int64) {
            out.emplace_back(values.data<std::int64_t>()[i]);
        } else if (values.type() == TypeId::Uint64) {
            out.emplace_back(values.data<std::uint64_t>()[i]);
        } else if (values.type() == TypeId::Float64) {
            const double v = values.data<double>()[i];
            if (std::isnan(v)) return dstd::nullopt;
            out.emplace_back(v);
        } else {
            return dstd::nullopt;
        }
    }
    return out;
}

/// Whether some `v` in [@p low, @p high] can pass `v op value`.
template <class T>
bool may_pass(CmpOp op, T low, T high, T value_low, T value_high) {
    switch (op) {
        case CmpOp::Gt:
            return high > value_low;
        case CmpOp::Ge:
            return high >= value_low;
        case CmpOp::Lt:
            return low < value_high;
        case CmpOp::Le:
            return low <= value_high;
        case CmpOp::Eq:
            return low <= value_high && high >= value_low;
        case CmpOp::Ne:
            return true;
    }
    return true;
}

double as_double(const Value& value) {
    if (const auto* i = std::get_if<std::int64_t>(&value))
        return static_cast<double>(*i);
    if (const auto* u = std::get_if<std::uint64_t>(&value))
        return static_cast<double>(*u);
    return std::get<double>(value);
}

double as_double(StatisticForm form, std::uint64_t bits) {
    switch (form) {
        case StatisticForm::Int64:
            return static_cast<double>(std::bit_cast<std::int64_t>(bits));
        case StatisticForm::Uint64:
            return static_cast<double>(bits);
        case StatisticForm::Float64:
            return std::bit_cast<double>(bits);
    }
    return 0;
}

// An integer as a place in one order of all int64 and uint64 values.
struct Whole {
    bool is_negative = false;
    std::uint64_t bits = 0;

    friend auto operator<=>(const Whole& a, const Whole& b) {
        // A negative int64 keeps its order in two's complement.
        if (a.is_negative != b.is_negative)
            return b.is_negative <=> a.is_negative;
        return a.bits <=> b.bits;
    }
};

Whole whole_of(StatisticForm form, std::uint64_t bits) {
    return {
        form == StatisticForm::Int64 && std::bit_cast<std::int64_t>(bits) < 0,
        bits};
}

Whole whole_of(const Value& value) {
    if (const auto* i = std::get_if<std::int64_t>(&value))
        return {*i < 0, static_cast<std::uint64_t>(*i)};
    return {false, std::get<std::uint64_t>(value)};
}

bool may_pass(CmpOp op, TypeId type, const StatisticRecord& bounds,
              const Value& value) {
    const bool is_float = bounds.form == StatisticForm::Float64;
    if (!is_float && !std::holds_alternative<double>(value)) {
        const Whole v = whole_of(value);
        return may_pass(op, whole_of(bounds.form, bounds.min),
                        whole_of(bounds.form, bounds.max), v, v);
    }
    // The engine can compare in float64, or in the narrower type of the column
    // with the value rounded to it. A range that holds the value in each of
    // them, and no strict compare, is right for all.
    const double v = as_double(value);
    double low = v;
    double high = v;
    const auto widen = [&](double rounded) {
        low = std::min(low, rounded);
        high = std::max(high, rounded);
    };
    if (type == TypeId::Float32 || type == TypeId::Float16)
        widen(static_cast<double>(static_cast<float>(v)));
    if (type == TypeId::Float16)
        widen(static_cast<double>(
            dataframe::half_to_float(dataframe::double_to_half(v))));
    if (op == CmpOp::Gt) op = CmpOp::Ge;
    if (op == CmpOp::Lt) op = CmpOp::Le;
    return may_pass(op, as_double(bounds.form, bounds.min),
                    as_double(bounds.form, bounds.max), low, high);
}

StatisticForm form_of(TypeId type) {
    if (dataframe::is_float_id(type)) return StatisticForm::Float64;
    if (dataframe::is_unsigned_int_id(type)) return StatisticForm::Uint64;
    return StatisticForm::Int64;
}

bool is_text(TypeId type) {
    return type == TypeId::String || type == TypeId::LargeString;
}

bool has_nan(const StatisticRecord& b) {
    return b.form == StatisticForm::Float64 &&
           (std::isnan(std::bit_cast<double>(b.min)) ||
            std::isnan(std::bit_cast<double>(b.max)));
}

/// The number that @p bits are in @p form.
Value value_of(StatisticForm form, std::uint64_t bits) {
    switch (form) {
        case StatisticForm::Int64:
            return std::bit_cast<std::int64_t>(bits);
        case StatisticForm::Uint64:
            return bits;
        case StatisticForm::Float64:
            return std::bit_cast<double>(bits);
    }
    return bits;
}

class Pruner {
   public:
    Pruner(const Directory& directory, const dstd::File& file,
           std::uint64_t base, dstd::Span<const std::uint32_t> columns)
        : directory_(directory), file_(file), base_(base), columns_(columns) {}

    /// Reads the bounds of the columns that @p filters name, and all groups.
    dstd::Result<void> load(dstd::Span<const Expr> filters) {
        dstd::HashSet<std::uint64_t> named;
        for (std::size_t c = 0; c < columns_.size(); ++c)
            if (std::any_of(filters.begin(), filters.end(), [&](const Expr& e) {
                    return dataframe::expr_references(
                        e, static_cast<std::int32_t>(c));
                }))
                named.insert(columns_[c]);
        DFTRACER_UTILS_TRY(const dstd::Vector<StatisticRecord> statistics,
                           directory_.statistics());
        const auto is_named = [&](const StatisticRecord& s) {
            return named.contains(s.piece % directory_.nodes().size());
        };
        const auto count = static_cast<std::size_t>(
            std::count_if(statistics.begin(), statistics.end(), is_named));
        DFTRACER_UTILS_TRY_VOID(room_.need(
            dstd::hash_map_bytes<std::uint64_t, StatisticRecord>(count),
            "the bounds"));
        bounds_.reserve(count);
        for (const StatisticRecord& s : statistics)
            if (is_named(s)) bounds_.emplace(s.piece, s);
        DFTRACER_UTILS_TRY(groups_, directory_.filter_groups());
        return room_.need(groups_.size() * sizeof(FilterGroup),
                          "the filter groups");
    }

    /// Clears the flags of the parts that @p e rules out. False when nothing
    /// in the file answers it.
    dstd::Result<bool> ask(const Expr& e, Parts& parts) {
        dataframe::LogicalOp op{};
        Expr a;
        Expr b;
        if (dataframe::expr_as_logical(e, &op, &a, &b)) {
            if (op == dataframe::LogicalOp::And) {
                DFTRACER_UTILS_TRY(const bool left, ask(a, parts));
                DFTRACER_UTILS_TRY(const bool right, ask(b, parts));
                return left || right;
            }
            Parts other = parts;
            Parts one = parts;
            DFTRACER_UTILS_TRY(const bool left, ask(a, one));
            if (!left) return false;
            DFTRACER_UTILS_TRY(const bool right, ask(b, other));
            if (!right) return false;
            for (std::size_t p = 0; p < parts.size(); ++p)
                parts[p] = one[p] | other[p];
            return true;
        }
        std::int32_t column = -1;
        bool is_null = false;
        if (dataframe::expr_as_col_is_null(e, &column, &is_null)) {
            const auto node = node_of(column);
            if (!node) return false;
            for (std::size_t p = 0; p < parts.size(); ++p) {
                const PieceRecord r = directory_.piece(p, *node);
                if (is_null ? r.nulls == 0 : r.nulls == r.values) parts[p] = 0;
            }
            return true;
        }
        CmpOp cmp{};
        Scalar rhs;
        if (dataframe::expr_as_col_cmp(e, &column, &cmp, &rhs) ||
            (dataframe::expr_as_col_cmp_any(e, &column, &cmp, &rhs) &&
             is_float64(column))) {
            const auto value = value_of(rhs);
            if (!value || cmp == CmpOp::Ne) return false;
            return ask_values(column, cmp, dstd::Span<const Value>(&*value, 1),
                              parts);
        }
        Series in;
        if (dataframe::expr_as_col_is_in(e, &column, &in)) {
            if (!in.is_flat()) in = in.materialize();
            if (!in.valid()) return false;
            const auto values = values_of(in);
            if (!values || values->empty()) return false;
            return ask_values(column, CmpOp::Eq, *values, parts);
        }
        return false;
    }

   private:
    dstd::Optional<std::uint32_t> node_of(std::int32_t column) const {
        if (column < 0 || static_cast<std::size_t>(column) >= columns_.size())
            return dstd::nullopt;
        return columns_[static_cast<std::size_t>(column)];
    }

    /// Whether a compare in float64 is the compare of the column itself.
    bool is_float64(std::int32_t column) const {
        const auto node = node_of(column);
        return node && directory_.nodes()[*node].type.id == TypeId::Float64;
    }

    /// Clears the parts with no cell that can pass @p op with one of
    /// @p values.
    dstd::Result<bool> ask_values(std::int32_t column, CmpOp op,
                                  dstd::Span<const Value> values,
                                  Parts& parts) {
        const auto node = node_of(column);
        if (!node) return false;
        const dataframe::DataType& type = directory_.nodes()[*node].type;
        const bool has_text =
            std::any_of(values.begin(), values.end(), [](const Value& v) {
                return std::holds_alternative<dstd::StringView>(v);
            });
        // JSON text compares by its value and not by its bytes.
        if (is_text(type.id) != has_text || type.is_json()) return false;
        bool is_asked = false;
        if (!has_text) {
            for (std::size_t p = 0; p < parts.size(); ++p) {
                const auto found =
                    bounds_.find(p * directory_.nodes().size() + *node);
                if (found == bounds_.end()) continue;
                const StatisticRecord& b = found->second;
                if (!is_believed(type, b)) continue;
                is_asked = true;
                if (parts[p] != 0 && std::none_of(values.begin(), values.end(),
                                                  [&](const Value& v) {
                                                      return may_pass(
                                                          op, type.id, b, v);
                                                  }))
                    parts[p] = 0;
            }
        }
        if (op != CmpOp::Eq || !asks_filter(type) || values.size() > MAX_VALUES)
            return is_asked;
        dstd::Vector<std::uint64_t> hashes;
        for (const Value& v : values) {
            if (const auto* i = std::get_if<std::int64_t>(&v))
                hashes.push_back(dstd::hash::value_hash_int64(*i));
            else if (const auto* u = std::get_if<std::uint64_t>(&v))
                hashes.push_back(dstd::hash::value_hash_uint64(*u));
            else if (const auto* s = std::get_if<dstd::StringView>(&v))
                hashes.push_back(dstd::hash::value_hash_string(*s));
            else
                return is_asked;
        }
        DFTRACER_UTILS_TRY(const bool has_filter,
                           ask_filters(*node, hashes, parts));
        return is_asked || has_filter;
    }

    dstd::Result<bool> ask_filters(std::uint32_t node,
                                   dstd::Span<const std::uint64_t> hashes,
                                   Parts& parts) {
        dstd::Vector<const FilterGroup*> asked;
        dstd::Vector<ByteRange> rows;
        bool has_filter = false;
        for (const FilterGroup& g : groups_) {
            if (g.node != node ||
                g.hash_version != dstd::hash::VALUE_HASH_VERSION)
                continue;
            has_filter = true;
            bool is_needed = false;
            for (std::uint32_t k = 0; k < g.part_count && !is_needed; ++k)
                is_needed = parts[directory_.group_part(g, k)] != 0;
            if (!is_needed) continue;
            asked.push_back(&g);
            for (const std::uint64_t hash : hashes)
                rows.push_back(row_of(g, hash));
        }
        if (asked.empty()) return has_filter;
        DFTRACER_UTILS_TRY(const RangeReads reads,
                           RangeReads::read(file_, base_, std::move(rows)));
        for (const FilterGroup* g : asked) {
            Parts hits(g->part_count, 0);
            for (const std::uint64_t hash : hashes) {
                const dstd::ByteView row = reads.at(row_of(*g, hash));
                const auto* blocks = row.as<std::uint8_t>();
                if (!is_whole_filter_row(row))
                    return common::make_error<
                        "a filter: the checksum does not match">(
                        ErrorCode::Parse);
                for (std::uint32_t k = 0; k < g->part_count; ++k)
                    if (filter_block_has(blocks + k * FILTER_BLOCK_BYTES, hash))
                        hits[k] = 1;
            }
            for (std::uint32_t k = 0; k < g->part_count; ++k)
                if (hits[k] == 0) parts[directory_.group_part(*g, k)] = 0;
        }
        return true;
    }

    static ByteRange row_of(const FilterGroup& g, std::uint64_t hash) {
        return {g.offset + filter_block_of(hash, g.block_count) * g.row_bytes(),
                g.row_bytes()};
    }

    const Directory& directory_;
    const dstd::File& file_;
    std::uint64_t base_;
    dstd::Span<const std::uint32_t> columns_;
    /// Of the bounds and the groups.
    Room room_;
    dstd::HashMap<std::uint64_t, StatisticRecord> bounds_;
    dstd::Vector<FilterGroup> groups_;
};

}  // namespace

bool is_believed(const dataframe::DataType& type,
                 const StatisticRecord& bounds) {
    // JSON text compares by its value and not by its bytes.
    return !is_text(type.id) && !type.is_json() &&
           bounds.form == form_of(type.id) && !has_nan(bounds);
}

bool holds(TypeId type, const StatisticRecord& bounds, const Bounds& rows) {
    return may_pass(CmpOp::Eq, type, bounds, value_of(rows.form, rows.min)) &&
           may_pass(CmpOp::Eq, type, bounds, value_of(rows.form, rows.max));
}

bool asks_filter(const dataframe::DataType& type) {
    return !type.is_json() &&
           (is_text(type.id) || dataframe::is_signed_int_id(type.id) ||
            dataframe::is_unsigned_int_id(type.id));
}

dstd::Result<dstd::Vector<Pushed>> prune_parts(
    const Directory& directory, const dstd::File& file, std::uint64_t base,
    dstd::Span<const std::uint32_t> columns, dstd::Span<const Expr> filters,
    dstd::Vector<std::uint8_t>& parts) {
    Pruner pruner(directory, file, base, columns);
    dstd::Vector<Pushed> votes;
    if (filters.empty()) return votes;
    DFTRACER_UTILS_TRY_VOID(pruner.load(filters));
    for (const Expr& filter : filters) {
        DFTRACER_UTILS_TRY(const bool is_asked, pruner.ask(filter, parts));
        votes.push_back(is_asked ? Pushed::Inexact : Pushed::No);
    }
    return votes;
}

}  // namespace dftracer::utils::artifact::detail
