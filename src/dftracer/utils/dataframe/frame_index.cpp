// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/errors.h>
#include <dftracer/utils/dataframe/internal/frame_index.h>
#include <dftracer/utils/dataframe/internal/label_cache.h>
#include <dftracer/utils/dataframe/internal/label_index.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::dataframe {

namespace {

using IndexNames = dstd::Vector<dstd::SharedString>;

void set_names(DataFrame& out, IndexNames names, bool is_implicit = false) {
    if (names.empty()) {
        out.row_index.reset();
        return;
    }
    out.row_index =
        dstd::make_unique<RowIndex>(RowIndex::make(std::move(names)));
    out.row_index->is_implicit = is_implicit;
}

// Whether column `at` of `frame` is a label of the row index of `in` that
// `pred` accepts: the first column of the label's name.
template <class Pred>
bool is_index_label(const DataFrame& in, const DataFrame& frame, std::size_t at,
                    Pred pred) {
    const dstd::StringView name = frame.names[at];
    for (const dstd::SharedString& n : in.row_index->names)
        if (dstd::StringView(n) == name && pred(n))
            return frame.column_index(name) == static_cast<std::int64_t>(at);
    return false;
}

bool any_label(const dstd::SharedString&) { return true; }

// The columns of `in` that `drop(i)` does not name, shared.
template <class Drop>
DataFrame columns_unless(const DataFrame& in, Drop drop) {
    DataFrame out;
    for (std::size_t i = 0; i < in.names.size(); ++i) {
        if (drop(i)) continue;
        out.names.push_back(in.names[i]);
        out.columns.push_back(in.columns[i].share());
    }
    return out;
}

}  // namespace

RowIndex RowIndex::make(IndexNames names) {
    RowIndex out;
    out.names = std::move(names);
    out.cache = dstd::make_shared<LabelCache>();
    return out;
}

dstd::Optional<IndexRule> index_rule_of(dstd::StringView op) {
#define DFTU_FRAME_INDEX_RULE(name, rule) \
    if (op == #name) return IndexRule::rule;
#include <dftracer/utils/dataframe/frame_op_index_rules.def>
    return dstd::nullopt;
}

void apply_index_drop(DataFrame& out) { out.row_index.reset(); }

void apply_index_drop(const DataFrame& in, DataFrame& out) {
    if (in.row_index) {
        DataFrame kept;
        for (std::size_t i = 0; i < out.names.size(); ++i) {
            if (is_index_label(in, out, i, any_label)) continue;
            kept.names.push_back(out.names[i]);
            kept.columns.push_back(std::move(out.columns[i]));
        }
        out.names = std::move(kept.names);
        out.columns = std::move(kept.columns);
    }
    out.row_index.reset();
}

DataFrame without_index_columns(const DataFrame& in,
                                dstd::Span<const dstd::String> keep) {
    if (!in.row_index) return in.share();
    return columns_unless(in, [&](std::size_t i) {
        if (!is_index_label(in, in, i, any_label)) return false;
        for (const dstd::String& k : keep)
            if (dstd::StringView(k) == dstd::StringView(in.names[i]))
                return false;
        return true;
    });
}

DataFrame without_columns(const DataFrame& in,
                          dstd::Span<const dstd::String> names) {
    DataFrame out = columns_unless(in, [&](std::size_t i) {
        return std::find(names.begin(), names.end(), in.names[i].view()) !=
               names.end();
    });
    apply_index_keep(in, out);
    return out;
}

bool is_hidden_index_name(dstd::StringView name) {
    constexpr dstd::StringView PREFIX = "__index_level_";
    constexpr dstd::StringView SUFFIX = "__";
    if (name.size() <= PREFIX.size() + SUFFIX.size() ||
        !name.starts_with(PREFIX) || !name.ends_with(SUFFIX))
        return false;
    for (std::size_t i = PREFIX.size(); i + SUFFIX.size() < name.size(); ++i)
        if (name[i] < '0' || name[i] > '9') return false;
    return true;
}

DataFrame without_hidden_index_columns(const DataFrame& in) {
    if (!in.row_index) return in.share();
    return columns_unless(in, [&](std::size_t i) {
        return is_index_label(in, in, i, [](const dstd::SharedString& n) {
            return is_hidden_index_name(n);
        });
    });
}

void apply_index_names(dstd::Span<const dstd::String> names, DataFrame& out) {
    IndexNames kept;
    kept.reserve(names.size());
    for (const dstd::String& n : names)
        if (out.column_index(n) >= 0) kept.emplace_back(dstd::StringView(n));
    set_names(out, std::move(kept));
}

void apply_index_keep(const DataFrame& in, DataFrame& out) {
    if (!in.row_index) {
        out.row_index.reset();
        return;
    }
    IndexNames names;
    names.reserve(in.row_index->names.size());
    for (const dstd::SharedString& n : in.row_index->names)
        if (out.column_index(n) >= 0) names.push_back(n);
    set_names(out, std::move(names), in.row_index->is_implicit);
}

void apply_index_keys(const DataFrame& in, dstd::Span<const dstd::String> keys,
                      DataFrame& out) {
    if (!in.row_index) {
        out.row_index.reset();
        return;
    }
    apply_index_names(keys, out);
    if (out.row_index)
        out.row_index->is_implicit =
            in.row_index->is_implicit ||
            std::ranges::all_of(in.row_index->names,
                                [](const dstd::SharedString& n) {
                                    return is_hidden_index_name(n);
                                });
}

void apply_index_renamed(const DataFrame& in, DataFrame& out) {
    if (!in.row_index) {
        out.row_index.reset();
        return;
    }
    IndexNames names;
    names.reserve(in.row_index->names.size());
    for (const dstd::SharedString& n : in.row_index->names) {
        const std::int64_t i = in.column_index(n);
        if (i >= 0 && static_cast<std::size_t>(i) < out.names.size())
            names.push_back(out.names[static_cast<std::size_t>(i)]);
    }
    set_names(out, std::move(names), in.row_index->is_implicit);
}

void apply_index_joined(const DataFrame& left, const DataFrame& right,
                        dstd::Span<const dstd::String> left_on,
                        dstd::Span<const dstd::String> right_on,
                        DataFrame& out) {
    if (!index_join_keeps(left.index_names(), right.index_names(), left_on,
                          right_on)) {
        out.row_index.reset();
        return;
    }
    apply_index_keys(left, left_on, out);
}

void apply_index_concat(dstd::Span<const DataFrame* const> parts,
                        DataFrame& out) {
    if (parts.empty() || !parts.front()->row_index) {
        out.row_index.reset();
        return;
    }
    const dstd::Span<const dstd::SharedString> shared =
        parts.front()->index_names();
    for (const DataFrame* p : parts) {
        if (!index_same(p->index_names(), shared)) {
            out.row_index.reset();
            return;
        }
    }
    for (const dstd::SharedString& n : shared) {
        if (out.column_index(n) < 0) {
            out.row_index.reset();
            return;
        }
    }
    set_names(out, IndexNames(shared.begin(), shared.end()),
              std::ranges::all_of(parts, [](const DataFrame* p) {
                  return p->row_index->is_implicit;
              }));
}

DataFrame DataFrame::share() const {
    DataFrame out;
    out.names = names;
    out.columns.reserve(columns.size());
    for (const Series& c : columns) out.columns.push_back(c.share());
    if (row_index) out.row_index = dstd::make_unique<RowIndex>(*row_index);
    return out;
}

namespace {

dstd::Vector<Series> index_levels(const DataFrame& frame) {
    dstd::Vector<Series> levels;
    for (const dstd::SharedString& name : frame.index_names())
        levels.push_back(frame.column(name));
    return levels;
}

}  // namespace

dstd::Result<Located> DataFrame::locate(dstd::Span<const Series> keys) const {
    const dstd::Vector<Series> levels = index_levels(*this);
    return named("locate",
                 locate_labels(row_index ? row_index->cache.get() : nullptr,
                               levels, num_rows(), keys));
}

dstd::Result<LabelSpan> DataFrame::locate_range(
    dstd::Span<const Series> start, dstd::Span<const Series> stop) const {
    const dstd::Vector<Series> levels = index_levels(*this);
    return named(
        "locate_range",
        locate_label_range(row_index ? row_index->cache.get() : nullptr, levels,
                           num_rows(), start, stop));
}

DataFrame DataFrame::without_index() const {
    DataFrame out = share();
    out.row_index.reset();
    return out;
}

dstd::Result<DataFrame> DataFrame::with_index(
    dstd::Span<const dstd::StringView> index_cols) const {
    IndexNames kept;
    kept.reserve(index_cols.size());
    for (std::size_t i = 0; i < index_cols.size(); ++i) {
        const dstd::StringView name = index_cols[i];
        const std::int64_t at = column_index(name);
        if (at < 0) return not_found<"with_index: no column named {}">(name);
        for (std::size_t j = 0; j < i; ++j)
            if (index_cols[j] == name)
                return invalid_argument<"with_index: column {} repeats">(name);
        const TypeId type = columns[static_cast<std::size_t>(at)].type();
        if (type == TypeId::List || type == TypeId::Struct)
            return invalid_argument<
                "with_index: column {} has type {}, which has no hash and "
                "equality">(name, type_name(type));
        kept.emplace_back(name);
    }
    DataFrame out = share();
    set_names(out, std::move(kept));
    return out;
}

}  // namespace dftracer::utils::dataframe
