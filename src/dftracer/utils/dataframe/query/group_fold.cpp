// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/byte_writer.h>
#include <dftracer/utils/dataframe/internal/lost_digits.h>
#include <dftracer/utils/dataframe/internal/quantile_lerp.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/kernels/cast.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dataframe/query/group_fold.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cmath>
#include <type_traits>
#include <utility>
#include <variant>

namespace dftracer::utils::dataframe::query {

namespace {

using dataframe::TypeId;

constexpr double SKETCH_ACCURACY = 0.01;

bool is_signed(TypeId t) {
    return t == TypeId::Int8 || t == TypeId::Int16 || t == TypeId::Int32 ||
           t == TypeId::Int64 || t == TypeId::Uint8 || t == TypeId::Uint16 ||
           t == TypeId::Uint32;
}

bool is_float(TypeId t) {
    return t == TypeId::Float16 || t == TypeId::Float32 || t == TypeId::Float64;
}

dstd::Result<dataframe::Series> as_type(const dataframe::Series& s,
                                        const dataframe::DataType& type) {
    if (type.id == TypeId::Unknown || type.id == TypeId::List ||
        type.id == TypeId::Struct || s.type() == type.id)
        return s.share();
    return dataframe::try_cast(s, type.id);
}

dstd::Result<dataframe::Series> rows_as_type(
    const dataframe::Series& s, const dataframe::DataType& type,
    dstd::Span<const std::int64_t> rows) {
    DFTRACER_UTILS_TRY(const dataframe::Series cast, as_type(s, type));
    return dataframe::try_take(cast, rows);
}

dataframe::Series empty(const dataframe::DataType& type) {
    if (type.id == TypeId::List) {
        const std::int32_t zero_offset = 0;
        return dataframe::Series::list(
            dstd::Span<const std::int32_t>(&zero_offset, 1),
            empty(type.fields.empty() ? dataframe::scalar(TypeId::String)
                                      : type.fields.front().type));
    }
    return dataframe::Series::nulls(
        type.id == TypeId::Unknown ? TypeId::String : type.id, 0);
}

dstd::Result<dataframe::Series> joined(dstd::Vector<dataframe::Series> parts,
                                       const dataframe::DataType& type) {
    if (parts.empty()) return empty(type);
    if (parts.size() == 1) return std::move(parts.front());
    return join_parts(std::move(parts));
}

dftu_op_arg plugin_arg(const dftu_op_desc& op,
                       dstd::Span<const double> params) {
    dftu_op_arg arg{};
    for (std::uint32_t i = 1; i < DFTU_OP_MAX_ARGS; ++i) {
        const dftu_op_tok tok = DFTU_OP_SIG_ARG(op.sig, i);
        if (tok == DFTU_TOK_NONE) break;
        const double v = i - 1 < params.size() ? params[i - 1] : 0;
        switch (tok) {
            case DFTU_TOK_F64:
                arg.args[i].f64 = v;
                break;
            case DFTU_TOK_SCALAR:
                arg.args[i].scalar.kind = DFTU_SCALAR_TAG_F64;
                arg.args[i].scalar.value.d = v;
                break;
            default:
                arg.args[i].i32 = static_cast<std::int32_t>(v);
                break;
        }
    }
    return arg;
}

}  // namespace

static bool text_column(const dataframe::Series& s) {
    return s.type() == dataframe::TypeId::String ||
           s.type() == dataframe::TypeId::LargeString;
}

struct GroupFold::Arg {
    duql::Cell best = duql::Cell::null();
    std::int64_t at = -1;

    bool update(auto value, int want) {
        using T = decltype(value);
        using Stored = std::conditional_t<std::is_same_v<T, dstd::StringView>,
                                          dstd::String, T>;
        if (best.kind != duql::Cell::Kind::NullValue) {
            if (auto* old = std::get_if<Stored>(&best.value)) {
                if (!(want < 0 ? value < *old : value > *old)) return false;
                *old = value;
                return true;
            }
            const auto prior = std::visit(
                [](const auto& v) -> duql::Ordered { return v; }, best.value);
            // Range keys put bools last. Group extrema put them first.
            constexpr bool b = std::is_same_v<T, bool>;
            const bool was = std::holds_alternative<bool>(prior);
            const int order =
                b != was ? (b ? -1 : 1) : duql::compare_ordered(value, prior);
            if (order != want) return false;
        }
        best.value.emplace<Stored>(value);
        best.kind = duql::Cell::Kind::Value;
        return true;
    }
};

GroupFold::GroupFold(dstd::Vector<dataframe::DataType> key_types,
                     dstd::Vector<FoldAgg> aggs)
    : key_types_(std::move(key_types)),
      aggs_(std::move(aggs)),
      key_parts_(key_types_.size()),
      distinct_(aggs_.size()),
      parts_(aggs_.size()),
      part_rows_(aggs_.size(), 0),
      members_(aggs_.size()),
      args_(aggs_.size()),
      arg_types_(aggs_.size()),
      sketches_(aggs_.size()) {
    dstd::Vector<dataframe::AggSpec> specs;
    for (std::size_t a = 0; a < aggs_.size(); ++a) {
        if (aggs_[a].op != FoldOp::Engine) continue;
        const dstd::String name = dstd::fmt<"[duql]fold_{}">(a);
        dstd::String spec_name(name.data(), name.size());
        specs.push_back({aggs_[a].engine, aggs_[a].in, std::move(spec_name),
                         aggs_[a].param, -1, dataframe::Interpolation::Linear,
                         dataframe::QuantileForm::PandasGroup, aggs_[a].fn,
                         aggs_[a].args});
    }
    if (!specs.empty()) engine_ = dataframe::agg_new(std::move(specs));
}

GroupFold::~GroupFold() = default;

dstd::Result<void> GroupFold::add(dataframe::DataFrame batch) {
    DFTRACER_UTILS_TRY(batch, flat_frame(std::move(batch)));
    const std::int64_t n = batch.num_rows();
    if (n == 0) {
        if (typed_.empty())
            for (const auto& c : batch.columns) {
                DFTRACER_UTILS_TRY(
                    dataframe::Series none,
                    dataframe::try_take(c, dstd::Span<const std::int64_t>{}));
                typed_.push_back(std::move(none));
            }
        return {};
    }
    const std::size_t n_keys = key_types_.size();
    dstd::Vector<std::int64_t> gid(static_cast<std::size_t>(n));
    dstd::Vector<std::int64_t> fresh;
    dstd::String key;
    const bool str_key = n_keys == 1 && text_column(batch.columns[0]);
    for (std::int64_t r = 0; r < n; ++r) {
        if (str_key) {
            const dataframe::Series& c = batch.columns[0];
            std::int64_t id = -1;
            if (c.is_null(r)) {
                if (null_group_ < 0) {
                    null_group_ = group_count_++;
                    fresh.push_back(r);
                }
                id = null_group_;
            } else {
                dstd::StringView sv;
                if (!c.is_json()) {
                    sv = c.string_at(r);
                } else {
                    key.clear();
                    if (!append_cell_key(key, c, r))
                        return common::make_error(
                            common::ErrorCode::InvalidArgument,
                            dstd::fmt<"group: key '{}' holds a list or "
                                      "object; group by a scalar">(
                                batch.names[0]));
                    const auto text = duql::string_key_text(key);
                    if (text) {
                        sv = *text;
                    } else {
                        auto [it, added] =
                            groups_.try_emplace(key, group_count_);
                        if (added) {
                            ++group_count_;
                            fresh.push_back(r);
                        }
                        id = it->second;
                    }
                }
                if (id < 0) {
                    auto it = str_groups_.find(sv);
                    if (it == str_groups_.end()) {
                        it = str_groups_
                                 .emplace(dstd::String(sv), group_count_++)
                                 .first;
                        fresh.push_back(r);
                    }
                    id = it->second;
                }
            }
            gid[static_cast<std::size_t>(r)] = id;
            continue;
        }
        key.clear();
        for (std::size_t k = 0; k < n_keys; ++k) {
            const dataframe::Series& c = batch.columns[k];
            if (append_cell_key(key, c, r)) continue;
            if (c.is_null(r)) {
                key += '\0';
            } else if (is_float(c.type())) {
                key += '\1';
            } else {
                return common::make_error(
                    common::ErrorCode::InvalidArgument,
                    dstd::fmt<"group: key '{}' holds a list or object; "
                              "group by a scalar">(batch.names[k]));
            }
        }
        auto [it, added] = groups_.try_emplace(key, group_count_);
        if (added) {
            ++group_count_;
            fresh.push_back(r);
        }
        gid[static_cast<std::size_t>(r)] = it->second;
    }
    for (std::size_t k = 0; k < n_keys && !fresh.empty(); ++k) {
        DFTRACER_UTILS_TRY(
            dataframe::Series part,
            rows_as_type(batch.columns[k], key_types_[k], fresh));
        key_parts_[k].push_back(std::move(part));
    }
    const auto groups = static_cast<std::size_t>(group_count_);
    if (auto ok = accumulate(batch.columns, gid); !ok) return ok.error();
    for (std::size_t a = 0; a < aggs_.size(); ++a) {
        const FoldAgg& f = aggs_[a];
        if (f.op == FoldOp::Engine) continue;
        const dataframe::Series& in =
            batch.columns[static_cast<std::size_t>(f.in)];
        switch (f.op) {
            case FoldOp::CountDistinct: {
                auto& sets = distinct_[a];
                sets.resize(groups);
                dstd::String v;
                const bool text = text_column(in);
                const bool json = text && in.is_json();
                for (std::int64_t r = 0; r < n; ++r) {
                    Distinct& d = sets[static_cast<std::size_t>(
                        gid[static_cast<std::size_t>(r)])];
                    dstd::StringView sv;
                    if (text && !json) {
                        if (in.is_null(r)) continue;
                        sv = in.string_at(r);
                    } else {
                        v.clear();
                        if (!append_cell_key(v, in, r)) continue;
                        const auto t =
                            text ? duql::string_key_text(v) : dstd::nullopt;
                        if (!t) {
                            d.tagged.insert(v);
                            continue;
                        }
                        sv = *t;
                    }
                    if (d.text.find(sv) == d.text.end())
                        d.text.emplace(dstd::String(sv));
                }
                break;
            }
            case FoldOp::Collect: {
                const auto rows = collect_members(a, in, gid, groups);
                if (rows.empty()) break;
                DFTRACER_UTILS_TRY(
                    dataframe::Series part,
                    rows_as_type(in, f.type.fields.front().type, rows));
                parts_[a].push_back(std::move(part));
                part_rows_[a] += static_cast<std::int64_t>(rows.size());
                break;
            }
            case FoldOp::Plugin: {
                const dataframe::DataType want = dataframe::scalar(
                    parts_[a].empty() ? in.type() : parts_[a].front().type());
                const auto rows = collect_members(a, in, gid, groups);
                if (rows.empty()) break;
                DFTRACER_UTILS_TRY(dataframe::Series part,
                                   rows_as_type(in, want, rows));
                parts_[a].push_back(std::move(part));
                part_rows_[a] += static_cast<std::int64_t>(rows.size());
                break;
            }
            case FoldOp::Argmax:
            case FoldOp::Argmin:
                DFTRACER_UTILS_TRY_VOID(
                    arg(a, in, batch.columns[static_cast<std::size_t>(f.by)],
                        f.lost < 0
                            ? nullptr
                            : &batch.columns[static_cast<std::size_t>(f.lost)],
                        gid));
                break;
            case FoldOp::Sketch:
            case FoldOp::Merge:
            case FoldOp::MergeQuantile:
                DFTRACER_UTILS_TRY_VOID(sketches(a, in, gid));
                break;
            case FoldOp::Engine:
                break;
        }
    }
    rows_ += n;
    return {};
}

dstd::Result<void> GroupFold::accumulate(
    dstd::Span<const dataframe::Series> columns,
    dstd::Span<const std::int64_t> gid) {
    if (!engine_) return {};
    const auto n = static_cast<std::int64_t>(gid.size());
    const dataframe::Series g = dataframe::Series::flat_i64(gid.data(), n);
    dstd::Vector<const dataframe::Series*> values;
    for (const auto& c : columns) values.push_back(&c);
    dataframe::agg_set_row_base(*engine_, rows_);
    const dataframe::Series* const g_ptr = &g;
    const dstd::Span<const dataframe::Series* const> key_ptr(&g_ptr, 1);
    return dataframe::agg_accumulate_exact(
        *engine_, key_ptr, values, dstd::Span<const dataframe::AggDynInput>{},
        n);
}

// Records, per group, the position in the collected column of each non-null
// row of `in`, and returns those rows.
dstd::Vector<std::int64_t> GroupFold::collect_members(
    std::size_t a, const dataframe::Series& in,
    dstd::Span<const std::int64_t> gid, std::size_t groups) {
    auto& members = members_[a];
    members.resize(groups);
    dstd::Vector<std::int64_t> rows;
    for (std::int64_t r = 0; r < in.length(); ++r) {
        if (in.is_null(r)) continue;
        members[static_cast<std::size_t>(gid[static_cast<std::size_t>(r)])]
            .push_back(part_rows_[a] + static_cast<std::int64_t>(rows.size()));
        rows.push_back(r);
    }
    return rows;
}

namespace {

// The values that arg_max and arg_min compare: the rows of `by`, where `lost`
// gives an integer that a double of `by` rounds its digits back.
class OrderReader {
   public:
    OrderReader(const dataframe::Series& by, const dataframe::Series* lost)
        : by_(by),
          lost_(lost && by.type() == TypeId::Float64 &&
                        lost->null_count() != lost->length()
                    ? lost
                    : nullptr) {}

    // `owned` holds the string of a JSON cell until the next one.
    dstd::Result<MaybeOrdered> at(std::int64_t r, dstd::String& owned) const {
        if (lost_ && !lost_->is_null(r) && !by_.is_null(r)) {
            const RestoredInteger v(by_.data<double>()[r],
                                    lost_->data<std::int64_t>()[r]);
            if (v.is_unsigned) return MaybeOrdered{v.bits};
            return MaybeOrdered{static_cast<std::int64_t>(v.bits)};
        }
        return ordered_of(
            by_, r,
            [&](dstd::StringView text) -> dstd::Result<dstd::StringView> {
                DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(owned, text.size()));
                owned.assign(text);
                return dstd::StringView(owned);
            });
    }

   private:
    const dataframe::Series& by_;
    const dataframe::Series* lost_;
};

void append_big_endian(ByteWriter& out, std::uint64_t v, std::size_t bytes) {
    char* const at = out.extend(bytes);
    for (std::size_t i = 0; at && i < bytes; ++i)
        at[i] = static_cast<char>(
            static_cast<std::uint8_t>(v >> (8 * (bytes - 1 - i))));
}

// A tag for the kind, then the value: false, true, numbers and texts, in the
// order of their bytes.
void append_order(ByteWriter& out, const duql::Ordered& value) {
    std::visit(
        [&](auto v) {
            using T = decltype(v);
            if constexpr (std::is_same_v<T, bool>) {
                append_big_endian(out, v ? 1 : 0, 1);
            } else if constexpr (std::is_same_v<T, dstd::StringView>) {
                append_big_endian(out, 3, 1);
                out.append(v.data(), v.size());
            } else {
                std::int64_t lost = 0;
                if constexpr (!std::is_same_v<T, double>)
                    lost = lost_by_double(v);
                append_big_endian(out, 2, 1);
                // Adding 0 makes -0 a 0.
                append_big_endian(
                    out, sortable_key(static_cast<double>(v) + 0.0), 8);
                // A double loses at most 1024 of an integer of 64 bits.
                append_big_endian(out,
                                  static_cast<std::uint64_t>(lost + 0x8000), 2);
            }
        },
        value);
}

}  // namespace

dstd::Result<dataframe::Series> order_column(const dataframe::Series& by,
                                             const dataframe::Series* lost) {
    DFTRACER_UTILS_TRY(const dataframe::Series b,
                       by.type() == TypeId::Float16
                           ? dataframe::try_cast(by, TypeId::Float64)
                           : dataframe::try_materialize(*by.handle()));
    const OrderReader reader(b, lost);
    const auto n = static_cast<std::size_t>(b.length());
    ByteWriter bytes;
    DFTRACER_UTILS_TRY(auto ends, Scratch<std::size_t>::try_make(n));
    DFTRACER_UTILS_TRY(auto valid,
                       Scratch<std::uint8_t>::try_make((n + 7) / 8, 0));
    dstd::String owned;
    for (std::size_t r = 0; r < n; ++r) {
        DFTRACER_UTILS_TRY(const MaybeOrdered value,
                           reader.at(static_cast<std::int64_t>(r), owned));
        if (value) {
            append_order(bytes, *value);
            valid[r >> 3] |= static_cast<std::uint8_t>(1u << (r & 7));
        }
        ends[r] = bytes.size();
    }
    DFTRACER_UTILS_TRY_VOID(bytes.state());
    DFTRACER_UTILS_TRY(auto rows, Scratch<dstd::StringView>::try_make(n));
    for (std::size_t r = 0, at = 0; r < n; at = ends[r++])
        rows[r] = dstd::StringView(bytes.data() + at, ends[r] - at);
    return dataframe::try_text_column<dstd::StringView>(
        TypeId::Binary, {rows.data(), n}, valid.data());
}

dstd::Result<void> GroupFold::arg(std::size_t a, const dataframe::Series& in,
                                  const dataframe::Series& by,
                                  const dataframe::Series* lost,
                                  dstd::Span<const std::int64_t> gid) {
    auto& state = args_[a];
    state.resize(static_cast<std::size_t>(group_count_));
    // A batch with no winning row can still widen an untyped input.
    if (aggs_[a].type.id == TypeId::Unknown)
        DFTRACER_UTILS_TRY_VOID(arg_types_[a].add(in));
    DFTRACER_UTILS_TRY(const dataframe::Series b,
                       by.type() == TypeId::Float16
                           ? dataframe::try_cast(by, TypeId::Float64)
                           : by.share());
    const int want = aggs_[a].op == FoldOp::Argmax ? 1 : -1;
    dstd::Vector<std::int64_t> touched;
    dstd::Vector<std::int64_t> row_of(state.size(), -1);
    auto consider = [&](std::int64_t r, auto value) {
        const auto g =
            static_cast<std::size_t>(gid[static_cast<std::size_t>(r)]);
        if (!state[g].update(value, want)) return;
        if (row_of[g] < 0) touched.push_back(static_cast<std::int64_t>(g));
        row_of[g] = r;
    };
    const auto n = b.length();
    if (text_column(b) && !b.is_json()) {
        for (std::int64_t r = 0; r < n; ++r)
            if (!b.is_null(r)) consider(r, b.string_at(r));
    } else {
        const OrderReader reader(b, lost);
        dstd::String owned;
        for (std::int64_t r = 0; r < n; ++r) {
            DFTRACER_UTILS_TRY(const MaybeOrdered value, reader.at(r, owned));
            if (value) std::visit([&](auto v) { consider(r, v); }, *value);
        }
    }
    if (touched.empty()) return {};
    dstd::Vector<std::int64_t> rows;
    for (const std::int64_t g : touched) {
        state[static_cast<std::size_t>(g)].at =
            part_rows_[a] + static_cast<std::int64_t>(rows.size());
        rows.push_back(row_of[static_cast<std::size_t>(g)]);
    }
    DFTRACER_UTILS_TRY(dataframe::Series part,
                       rows_as_type(in, aggs_[a].type, rows));
    parts_[a].push_back(std::move(part));
    part_rows_[a] += static_cast<std::int64_t>(rows.size());
    return {};
}

dstd::Result<void> GroupFold::sketches(std::size_t a,
                                       const dataframe::Series& in,
                                       dstd::Span<const std::int64_t> gid) {
    auto& state = sketches_[a];
    state.resize(static_cast<std::size_t>(group_count_));
    const std::int64_t n = in.length();
    if (aggs_[a].op == FoldOp::Sketch) {
        const TypeId t = in.type();
        if (!is_signed(t) && !is_float(t) && t != TypeId::Uint64) return {};
        DFTRACER_UTILS_TRY(const dataframe::Series d,
                           dataframe::try_cast(in, TypeId::Float64));
        const double* v = d.data<double>();
        for (std::int64_t r = 0; r < n; ++r) {
            if (d.is_null(r)) continue;
            auto& s = state[static_cast<std::size_t>(
                gid[static_cast<std::size_t>(r)])];
            if (!s) s = dstd::make_unique<Sketch>(SKETCH_ACCURACY);
            s->add(v[r]);
        }
        return {};
    }
    if (in.type() != TypeId::String) return {};
    for (std::int64_t r = 0; r < n; ++r) {
        if (in.is_null(r)) continue;
        const auto bytes = dstd::base64_decode(in.string_at(r));
        if (!bytes) continue;
        Sketch one = Sketch::deserialize(
            reinterpret_cast<const std::uint8_t*>(bytes->data()),
            bytes->size());
        if (one.empty()) continue;
        auto& s =
            state[static_cast<std::size_t>(gid[static_cast<std::size_t>(r)])];
        if (!s) s = dstd::make_unique<Sketch>();
        dataframe::merge_default_accuracy(*s, one);
        if (s->empty()) s.reset();
    }
    return {};
}

// The keys and aggregates of no group, typed by the input when it gave a batch.
dstd::Result<dstd::Vector<dataframe::Series>>
GroupFold::columns_without_rows() {
    dstd::Vector<dataframe::Series> out;
    if (typed_.empty()) {
        for (const auto& t : key_types_) out.push_back(empty(t));
        for (const auto& a : aggs_) out.push_back(empty(a.type));
        return out;
    }
    const auto put =
        [&](dstd::Result<dataframe::Series> column) -> dstd::Result<void> {
        if (!column) return column.error();
        out.push_back(std::move(*column));
        return {};
    };
    for (std::size_t k = 0; k < key_types_.size(); ++k)
        DFTRACER_UTILS_TRY_VOID(put(as_type(typed_[k], key_types_[k])));
    dataframe::DataFrame engine;
    if (engine_) {
        if (auto bound = accumulate(typed_, {}); !bound) return bound.error();
        DFTRACER_UTILS_TRY(engine,
                           dataframe::agg_finalize(*engine_, "__duql_gid"));
    }
    std::size_t next_engine = 1;
    for (const FoldAgg& f : aggs_) {
        const auto in = [&] {
            return typed_[static_cast<std::size_t>(f.in)].share();
        };
        switch (f.op) {
            case FoldOp::Engine:
                out.push_back(engine.columns[next_engine++].share());
                break;
            case FoldOp::Collect: {
                const std::int32_t zero = 0;
                DFTRACER_UTILS_TRY(dataframe::Series items,
                                   as_type(in(), f.type.fields.front().type));
                out.push_back(dataframe::Series::list(
                    dstd::Span<const std::int32_t>(&zero, 1),
                    std::move(items)));
                break;
            }
            case FoldOp::Argmax:
            case FoldOp::Argmin:
                DFTRACER_UTILS_TRY_VOID(put(as_type(in(), f.type)));
                break;
            case FoldOp::CountDistinct:
            case FoldOp::Sketch:
            case FoldOp::Merge:
            case FoldOp::MergeQuantile:
            case FoldOp::Plugin:
                out.push_back(empty(f.type));
                break;
        }
    }
    return out;
}

dstd::Result<dataframe::DataFrame> GroupFold::finish(
    dstd::Vector<dstd::String> names) {
    const auto groups = group_count_;
    const auto count = static_cast<std::size_t>(groups);
    dataframe::DataFrame out;
    out.names = dstd::make_shared_strings(names);
    if (groups == 0) {
        auto columns = columns_without_rows();
        if (!columns) return columns.error();
        out.columns = std::move(*columns);
        return out;
    }
    for (std::size_t k = 0; k < key_types_.size(); ++k) {
        dstd::Result<dataframe::Series> key =
            joined(std::move(key_parts_[k]), key_types_[k]);
        if (!key) return key.error();
        out.columns.push_back(std::move(*key));
    }
    dstd::Optional<dataframe::DataFrame> engine;
    dstd::Vector<std::int64_t> order;
    if (engine_) {
        DFTRACER_UTILS_TRY(engine,
                           dataframe::agg_finalize(*engine_, "[duql]gid"));
        order.assign(count, -1);
        DFTRACER_UTILS_TRY(
            const dataframe::Series g,
            dataframe::try_cast(engine->columns.front(), TypeId::Int64));
        for (std::int64_t r = 0; r < g.length(); ++r)
            order[static_cast<std::size_t>(g.data<std::int64_t>()[r])] = r;
    }
    // The rows `rows` of `all` as the next column.
    const auto put_rows =
        [&](const dataframe::Series& all,
            dstd::Span<const std::int64_t> rows) -> dstd::Result<void> {
        DFTRACER_UTILS_TRY(dataframe::Series column,
                           dataframe::try_take(all, rows));
        out.columns.push_back(std::move(column));
        return {};
    };
    std::size_t next_engine = 1;
    for (std::size_t a = 0; a < aggs_.size(); ++a) {
        const FoldAgg& f = aggs_[a];
        switch (f.op) {
            case FoldOp::Engine:
                DFTRACER_UTILS_TRY_VOID(
                    put_rows(engine->columns[next_engine++], order));
                break;
            case FoldOp::CountDistinct: {
                dstd::Vector<std::int64_t> v(count, 0);
                for (std::size_t g = 0; g < distinct_[a].size(); ++g)
                    v[g] = static_cast<std::int64_t>(
                        distinct_[a][g].text.size() +
                        distinct_[a][g].tagged.size());
                out.columns.push_back(
                    dataframe::Series::flat_i64(v.data(), groups));
                break;
            }
            case FoldOp::Collect: {
                auto& members = members_[a];
                members.resize(count);
                dstd::Vector<std::int32_t> offsets{0};
                dstd::Vector<std::int64_t> rows;
                for (const auto& m : members) {
                    rows.insert(rows.end(), m.begin(), m.end());
                    offsets.push_back(static_cast<std::int32_t>(rows.size()));
                }
                dstd::Result<dataframe::Series> all =
                    joined(std::move(parts_[a]), f.type.fields.front().type);
                if (!all) return all.error();
                DFTRACER_UTILS_TRY(dataframe::Series items,
                                   dataframe::try_take(*all, rows));
                out.columns.push_back(
                    dataframe::Series::list(offsets, std::move(items)));
                break;
            }
            case FoldOp::Plugin: {
                auto found = dataframe::find_op(f.plugin.c_str());
                if (!found)
                    return common::make_error(
                        common::ErrorCode::InvalidArgument,
                        dstd::fmt<"plugin function '{}' is not registered">(
                            f.plugin));
                const dftu_op_desc* op = found->get();
                const dftu_op_arg arg = plugin_arg(*op, f.params);
                auto& members = members_[a];
                members.resize(count);
                dstd::Vector<std::uint8_t> valid(count, 0);
                dstd::Vector<double> d(count, 0);
                dstd::Vector<std::int64_t> i(count, 0);
                const bool real = f.type.id == TypeId::Float64;
                if (!parts_[a].empty()) {
                    dstd::Result<dataframe::Series> joined_all =
                        joined(std::move(parts_[a]), f.type);
                    if (!joined_all) return joined_all.error();
                    const dataframe::Series all = std::move(*joined_all);
                    for (std::size_t g = 0; g < count; ++g) {
                        if (members[g].empty()) continue;
                        DFTRACER_UTILS_TRY(const dataframe::Series part,
                                           dataframe::try_take_flat(
                                               *all.handle(), members[g]));
                        int ok = 0;
                        const dftu_scalar r =
                            dftu_op_run_aggregate(op, part.handle(), &arg, &ok);
                        if (!ok)
                            return common::make_error(
                                common::ErrorCode::InvalidArgument,
                                dstd::fmt<"plugin function '{}' failed on a "
                                          "group; it takes {}">(
                                    f.plugin, dftu_op_signature(op->sig)));
                        if (r.kind == DFTU_SCALAR_TAG_ERR)
                            return dataframe::reduction_result(r).error();
                        valid[g] = true;
                        const bool from_f = r.kind == DFTU_SCALAR_TAG_F64;
                        const bool from_u = r.kind == DFTU_SCALAR_TAG_U64;
                        if (real)
                            d[g] = from_f   ? r.value.d
                                   : from_u ? static_cast<double>(r.value.u)
                                            : static_cast<double>(r.value.i);
                        else
                            i[g] = from_f ? static_cast<std::int64_t>(r.value.d)
                                   : from_u
                                       ? static_cast<std::int64_t>(r.value.u)
                                       : r.value.i;
                    }
                }
                const auto bits = bitmap_of(valid);
                if (real) {
                    out.columns.push_back(dataframe::Series::flat_f64(
                        d.data(), groups, bits.data()));
                } else if (f.type.id == TypeId::Bool) {
                    dstd::Vector<std::uint8_t> truth(count);
                    for (std::size_t g = 0; g < count; ++g)
                        truth[g] = i[g] != 0;
                    const auto packed = bitmap_of(truth);
                    out.columns.push_back(dataframe::Series::flat(
                        TypeId::Bool, packed.data(), groups, bits.data()));
                } else {
                    out.columns.push_back(dataframe::Series::flat_i64(
                        i.data(), groups, bits.data()));
                }
                break;
            }
            case FoldOp::Argmax:
            case FoldOp::Argmin: {
                dstd::Vector<std::int64_t> rows(count, -1);
                for (std::size_t g = 0; g < args_[a].size(); ++g)
                    rows[g] = args_[a][g].at;
                auto& types = arg_types_[a];
                if (types.meets()) {
                    types.set_name(names[key_types_.size() + a]);
                    if (auto valid = types.check(); !valid)
                        return valid.error();
                    for (auto& part : parts_[a]) {
                        auto cells = types.cells(part);
                        if (!cells) return cells.error();
                        part = std::move(*cells);
                    }
                }
                if (parts_[a].empty() && types.like().handle()) {
                    const auto& like = types.like();
                    // An absent field arrives as an all-null string before
                    // indexing. With no value to type it, use the arg default.
                    if (f.in == f.by && like.type() == TypeId::String &&
                        !like.is_json())
                        out.columns.push_back(
                            dataframe::Series::nulls(TypeId::Int64, groups));
                    else
                        DFTRACER_UTILS_TRY_VOID(put_rows(like, rows));
                    break;
                }
                dstd::Result<dataframe::Series> all =
                    joined(std::move(parts_[a]), f.type);
                if (!all) return all.error();
                DFTRACER_UTILS_TRY_VOID(put_rows(*all, rows));
                break;
            }
            case FoldOp::Sketch:
            case FoldOp::Merge:
            case FoldOp::MergeQuantile: {
                auto& state = sketches_[a];
                state.resize(count);
                dstd::Vector<std::uint8_t> valid(count, 0);
                if (f.op == FoldOp::MergeQuantile) {
                    dstd::Vector<double> v(count, 0);
                    for (std::size_t g = 0; g < count; ++g) {
                        if (!state[g]) continue;
                        v[g] = state[g]->quantile(f.param);
                        valid[g] = true;
                    }
                    const auto bits = bitmap_of(valid);
                    out.columns.push_back(dataframe::Series::flat_f64(
                        v.data(), groups, bits.data()));
                    break;
                }
                dstd::Vector<dstd::String> text(count);
                dstd::Vector<std::uint8_t> buf;
                for (std::size_t g = 0; g < count; ++g) {
                    if (!state[g]) continue;
                    buf.clear();
                    state[g]->serialize_into(buf);
                    text[g] = dstd::base64_encode(buf.data(), buf.size());
                    valid[g] = true;
                }
                const dstd::Vector<dstd::StringView> views(text.begin(),
                                                           text.end());
                const auto bits = bitmap_of(valid);
                out.columns.push_back(dataframe::text_column<dstd::StringView>(
                    TypeId::String, views, bits.data()));
                break;
            }
        }
    }
    return out;
}

}  // namespace dftracer::utils::dataframe::query
