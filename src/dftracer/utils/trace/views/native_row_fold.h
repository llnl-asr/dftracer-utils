// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_NATIVE_ROW_FOLD_H
#define DFTRACER_UTILS_TRACE_VIEWS_NATIVE_ROW_FOLD_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/evaluator.h>
#include <dftracer/utils/trace/views/fold.h>
#include <dftracer/utils/trace/views/fold_event.h>

#include <cstdint>
#include <memory>
#include <utility>

namespace dftracer::utils::trace::index::plan {
class GroupResolver;
}  // namespace dftracer::utils::trace::index::plan

namespace dftracer::utils::trace::views::detail {

/// Each internal select token starts with a word in bare brackets. A column
/// name escapes the brackets of a key (@ref column_name_of) and a list step
/// holds digits, so no field of a trace has the name of a token.
///
/// Sentinel select tokens the agg engine uses to ask build_row_frame for a
/// group-key STRING column (PodSource append_arg for an Arg key, append_value
/// for a Field key): null for a missing or JSON-null value, numbers and
/// booleans (0/1) stringified, an empty array or object as [] or {}. Internal
/// to the agg-engine <-> row-fold seam; never a user-facing select.
inline constexpr dstd::StringView AGG_KEY_ARG_PREFIX = "[key_arg]";
inline constexpr dstd::StringView AGG_KEY_FIELD_PREFIX = "[key_field]";
/// A Field key of mixed JSON types: each value's canonical JSON text, so `3`
/// and `"3"` are different keys.
inline constexpr dstd::StringView AGG_KEY_JSON_PREFIX = "[key_json]";

/// Sentinel select token the agg engine uses to ask build_row_frame for a
/// numeric-only Float64 VALUE column for one auto-discovered numeric arg (the
/// auto_numeric_metrics / numeric_arg_aggs dyn path). The column carries the
/// arg's numeric value where the event holds it as a number and null otherwise,
/// matching the engine agg path's per-arg FieldStat (fold_numeric_args_t, which
/// feeds only PodSource::for_each_numeric_arg values). The special name "size"
/// resolves to the io-cat-derived byte size (derived_size_t), falling back to a
/// literal numeric "size" arg. Internal to the agg-engine <-> row-fold seam.
inline constexpr dstd::StringView AGG_NUM_ARG_PREFIX = "[num_arg]";

/// Sentinel select token the agg engine uses to ask build_row_frame for a
/// fold-DERIVED typed VALUE column: "size" is the io-cat-derived byte size,
/// "te" is ts+dur. Built with the U64 domain agg_field_typed_t assigns, so a
/// Sum/Min/Max over it matches the engine agg path column-for-column. Internal
/// to the agg-engine <-> row-fold seam; never a user-facing select.
inline constexpr dstd::StringView AGG_DERIVED_PREFIX = "[derived]";

/// Select tokens for an aggregation over the window [lo, hi) of raw ts.
/// window_token(lo, hi, sel) is `sel`'s column, null for events that do not
/// start in the window; an empty `sel` gives an Int64 column of 1.
/// clip_token(lo, hi, "ts" or "dur") is the event's [ts, ts + dur) clamped to
/// the window, as a Uint64 start or length. Internal to the agg-engine <->
/// row-fold seam.
dstd::String window_token(std::uint64_t lo, std::uint64_t hi,
                          dstd::StringView sel);
dstd::String clip_token(std::uint64_t lo, std::uint64_t hi,
                        dstd::StringView part);
/// The record field a select token reads (an agg-engine token's field, a
/// window token's inner field), or `sel` itself; empty for a clip token.
dstd::StringView select_source_field(dstd::StringView sel);

/// A select token for the array at `path` as a List column named as `path`
/// is: `spec` is the element type, `i` (Int64), `f` (Float64), `s`
/// (String), `b` (Bool), `u` (Uint64), `j` (String of each element's JSON
/// text), `a` (the type the batch's elements share, else `j`), or
/// `{name=t,...}` (a struct of those fields of object elements, each typed by
/// its letter). A missing, null or non-array value is a null row; an element of
/// another type is a null element. With `VALUE_OR_LIST` the column is that of
/// the values at `path`, and the one of `a` for a batch that holds none.
inline constexpr dstd::StringView VALUE_OR_LIST = "?";
dstd::String list_token(dstd::StringView spec, dstd::StringView path);
bool is_value_or_list(dstd::StringView sel);
/// `sel`, a name or an own_token of one, read as `VALUE_OR_LIST` when it is an
/// arg; any other token as it is.
dstd::String value_or_list_token(dstd::StringView sel, bool by_path);

/// A select token that reads `field`, a name or a list_token, into a column of
/// its own, which no name a query can write reaches: a bare name reads the root
/// value first there, while `args.<field>` stays the arg's column. The column
/// has the name of the token of its path.
dstd::String own_token(dstd::StringView field);

/// An own token that reads the field `path` as a member of the bare `object`:
/// an event whose root holds `object` in any form gives the root's value or
/// null, any other gives the arg's.
dstd::String member_token(dstd::StringView object, dstd::StringView path);

/// An own token of an Int64 column that is 1 where the record holds an array at
/// `path` and null elsewhere.
dstd::String list_mark_token(dstd::StringView path);

/// An own token of an Int64 column that is 1 where the value a bare or `args.`
/// name reads at `path` is an item of an array, at any depth, and null
/// elsewhere. The root and the args may hold an array and an object there.
dstd::String item_mark_token(dstd::StringView path);

/// An own token of an Int64 column that is null where the column `path` holds
/// no integer or one that a double equals, and elsewhere the integer less the
/// double that it converts to.
dstd::String lost_token(dstd::StringView path);

/// Whether `name` is a column that the scan makes from other fields (io_cat,
/// acc_pat), which no record holds.
bool is_made_field(dstd::StringView name);

/// Whether `sel` is a list_mark_token, an item_mark_token or a lost_token.
bool is_mark(dstd::StringView sel);

/// Calls `fn` with each path above `path` that holds it as an item, if that is
/// a list.
template <class Fn>
void each_list_parent(dstd::StringView path, Fn&& fn) {
    for (std::size_t dot = path.find('.'); dot != dstd::StringView::npos;) {
        const std::size_t next = path.find('.', dot + 1);
        const dstd::StringView parent = path.substr(0, dot);
        if (duql::is_position_of(path.substr(0, next), parent)) fn(parent);
        dot = next;
    }
}

/// Whether `sel` is an own_token or a member_token.
bool is_own_token(dstd::StringView sel);

/// The object of the member_token `sel`, empty for any other `sel`.
dstd::StringView member_object(dstd::StringView sel);

/// The `sel` a window_token or an own token wraps, or `sel` itself.
dstd::StringView window_inner(dstd::StringView sel);
bool is_clip_token(dstd::StringView sel);

/// A String column whose row r holds intern string `ids[r]` (NO_ID is null):
/// a dictionary over a view child when at most a quarter as many distinct
/// values as rows, else a view column. Values are views into intern chunks
/// the column keeps alive, so it may outlive `intern`.
dataframe::Series interned_column(
    dstd::Span<const std::uint32_t> ids,
    const dftracer::utils::dstd::StringIntern& intern);

/// What the catalog tells of a column that one batch of its values does not.
enum class CatalogForm : std::uint8_t {
    None,
    JsonText,  ///< text that is already JSON (a declared json field)
    Json,      ///< JSON that its values convert to (a field of mixed types)
    Unsigned,  ///< integers, some of them past INT64_MAX
    Int,
    Float,
    Text,
    Number,  ///< numbers of which each batch has the type of its own
    Lost,    ///< read as @ref lost_token says, not as the values
};
/// The columns of a plan with a form, by name.
using CatalogForms = dstd::HashMap<dstd::String, CatalogForm>;
inline CatalogForm form_of(const CatalogForms* forms, dstd::StringView name) {
    if (forms == nullptr) return CatalogForm::None;
    const auto it = forms->find(name);
    return it == forms->end() ? CatalogForm::None : it->second;
}
/// A JSON column of group winners in their common scalar type, if any.
dataframe::Series typed_winners(const dataframe::Series& column);

/// Build one native DataFrame from `events`: top-level columns plus every arg
/// (empty `select`) or a projected subset. Arg columns infer their type per key
/// and null-fill absent rows. `fhash`/`hhash` resolve from their dedicated
/// fields. With `by_path` (path-decoded records) every column is a field
/// named by its exact path, with no fixed columns. `forms` gives columns their
/// form. Shared by the materialized collect and the streaming chunk
/// builder. When a double column rounds an integer, `cuts` gets rows, in no
/// order, where the events must be cut so that no part of them does, or none
/// when the parts would be too many and small.
dataframe::DataFrame build_row_frame(
    EventRows events, const dftracer::utils::dstd::StringIntern& intern,
    dstd::Span<const dstd::String> select, double time_scale = 1.0,
    bool by_path = false, const CatalogForms* forms = nullptr,
    dstd::Vector<std::size_t>* cuts = nullptr);

/// The first rows of the parts that `cuts` of build_row_frame make of `rows`
/// rows, then `rows`.
dstd::Vector<std::size_t> part_bounds(dstd::Vector<std::size_t> cuts,
                                      std::size_t rows);

/// The per-batch auto-numeric dyn value columns for `events`: one Float64
/// column per discovered numeric arg (fold_numeric_args_t's rule - the
/// io-cat-derived "size" plus every non-reserved, non-preagg numeric arg),
/// each named `AGG_NUM_ARG_PREFIX + arg`. The set varies batch to batch; the
/// streaming aggregation carries these out of band (Morsel::dyn_*) so the fixed
/// column layout is unchanged. Empty when the batch holds no numeric arg.
/// With a window or clip token in `select`, only the events that start in its
/// window contribute.
dstd::Vector<dstd::Pair<dstd::String, dataframe::Series>>
build_dyn_numeric_columns(EventRows events,
                          const dftracer::utils::dstd::StringIntern& intern,
                          dstd::Span<const dstd::String> select);

/// The non-scalar fields a `select` needs the scan to capture: nested paths and
/// non-POD top-level fields the scan does not carry by default (args, nested
/// ones flattened, come from needs_args, POD scalars are inherent). An agg
/// group-key sentinel is mapped to its underlying real field. A row fold
/// returns this from extra_captures() so build_row_frame's select branch can
/// resolve those fields.
dstd::Vector<dstd::String> row_fold_extra_captures(
    dstd::Span<const dstd::String> select);

/// True when every column of a non-empty `select` comes from the event's own
/// scalar fields (name, cat, pid, tid, ts, dur, ph, fhash, hhash, io_cat,
/// acc_pat), so the scan can skip decoding args. An empty `select` emits
/// every arg column and is never arg free.
bool row_select_is_arg_free(dstd::Span<const dstd::String> select);

/// True when a query field `f` reads only the event's own scalar fields (name,
/// cat, pid, tid, ts, dur, ph, fhash, hhash). Any other name is read from args.
bool query_field_is_arg_free(dstd::StringView f);

/// The output column name build_row_frame's select branch gives `sel`: a
/// top-level field or resolved column keeps its own name;
/// fhash/hhash keep their bare name; anything else is an arg, flat or a nested
/// dotted path such as "dur.p99", and is canonicalized to "args.<key>"
/// (accepting `sel` bare or "args."-prefixed).
/// ViewSource::names() uses this so a streamed morsel's schema always matches
/// what build_row_frame actually emits for the same select.
dstd::String canonical_row_column_name(dstd::StringView sel,
                                       bool by_path = false);

/// The column name a scan gives the arg key `key`: "args." and the key with
/// each NUL and bracket escaped, so a select by that name reads the key.
dstd::String arg_column_name(dstd::StringView key);

/// The name in the column list of a dftracer trace of the arg at `path`,
/// "args.<key>": the key, or the whole path when a top-level field that each
/// event has takes the key.
dstd::StringView listed_arg_name(dstd::StringView path);

/// The @ref arg_column_name of the arg that the column list names `listed`.
dstd::String listed_column_name(dstd::StringView listed);

/// @ref arg_column_name without the "args." prefix, for a path-decoded scan.
dstd::String column_name_of(dstd::StringView key);

/// The flattened arg key a column name without "args." reads, with the
/// escapes @ref arg_column_name writes read back.
dstd::String arg_key_of(dstd::StringView name);

/// The exact inverse of @ref column_name_of: like @ref arg_key_of, but a bare
/// bracket stays in the key, so a column a user named `args.a[0]` keeps it.
dstd::String column_key(dstd::StringView name);

/// The statically known type of the column `canonical_row_column_name(sel)`
/// names, or TypeId::Unknown when it is data-dependent (a flattened args.*
/// value, whose type build_row_frame infers per batch). Uses the same field
/// classification as canonical_row_column_name/build_row_frame, so it cannot
/// drift from what the scan actually emits.
dataframe::TypeId row_column_type(dstd::StringView sel, bool by_path = false);

/// How build_row_frame's select branch reads the value of `sel` from a
/// FoldEvent, so a caller can key rows on exactly what the frame holds. REFUSED
/// is a column computed from more than one field or from nothing the event
/// stores (io_cat, acc_pat, a window/clip/list/agg-engine token); an ARG reads
/// `arg_full` and `arg_bare` (empty for none) as @ref find_field does.
struct RowKeySource {
    enum class Kind : std::uint8_t {
        Refused,
        Name,
        Cat,
        Fhash,
        Hhash,
        Pid,
        Tid,
        Ts,
        Dur,
        Ph,
        Arg,
    };
    Kind kind = Kind::Refused;
    dstd::String arg_full;
    dstd::String arg_bare;
};
RowKeySource row_key_source(dstd::StringView sel, bool by_path = false);

/// Collect matching raw events straight into a native DataFrame. The
/// row-query terminal (collect() / stream() with no group_by/agg) folds every
/// event's top-level fields plus its args into columns, a nested object or
/// array arg as one column per scalar leaf ("args.dur.p99", "args.hosts.1");
/// `select` projects a subset (top-level names or arg keys, bare or
/// "args."-prefixed), and an empty
/// `select` emits every column (the union of all args seen, null-filled where
/// an event lacks a key). ph=4 metadata is skipped unless `keep_metadata` is
/// set (phase("metadata")), which emits the records as rows with their args
/// flattened like any event's.
///
/// build() materializes one frame over every accumulated event, in the order
/// of the scan's units whichever worker read them, so the column
/// union is exact and no cross-slot schema reconciliation is needed. Types are
/// inferred per arg column: int64 unless a real forces Float64, or a string
/// value forces String (numbers stringified).
class NativeRowFold : public UnitlessFold {
   public:
    NativeRowFold(const dftracer::utils::dstd::StringIntern& intern,
                  dstd::Vector<dstd::String> select, double time_scale = 1.0,
                  bool keep_metadata = false, bool by_path = false)
        : intern_(&intern),
          select_(std::move(select)),
          time_scale_(time_scale),
          keep_metadata_(keep_metadata),
          by_path_(by_path) {}

    bool accepts(const ScanShape&) const override { return true; }
    bool needs_args() const override {
        return keep_metadata_ || by_path_ || !row_select_is_arg_free(select_);
    }
    bool wants_metadata() const override { return keep_metadata_; }

    dstd::Vector<dstd::String> extra_captures() const override {
        return row_fold_extra_captures(select_);
    }

    dstd::UniquePtr<Fold> slice() const override {
        return dstd::make_unique<NativeRowFold>(*intern_, select_, time_scale_,
                                                keep_metadata_, by_path_);
    }

    dstd::Result<void> step(const FoldBatch& batch) override {
        for (const FoldEvent& ev : batch.events) {
            if (leaves_out(ev.phase, keep_metadata_)) continue;
            if (units_.empty() || units_.back().seq != batch.unit.seq)
                units_.push_back({batch.unit.seq, {}});
            units_.back().events.push_back(ev);
        }
        return {};
    }

    dstd::Result<void> merge(Fold& other) override {
        auto& o = static_cast<NativeRowFold&>(other);
        units_.insert(units_.end(), std::make_move_iterator(o.units_.begin()),
                      std::make_move_iterator(o.units_.end()));
        o.units_.clear();
        return {};
    }

    coro::CoroTask<dstd::Result<bool>> finalize(const CoverageSet&) override {
        co_return true;
    }

    /// Build the accumulated events into one native DataFrame. Drains the fold.
    dataframe::DataFrame build();

   private:
    // The kept events of one scan unit, which one worker reads whole.
    struct UnitEvents {
        std::size_t seq;
        dstd::Vector<FoldEvent> events;
    };

    const dftracer::utils::dstd::StringIntern* intern_;
    dstd::Vector<dstd::String> select_;  // empty = every column
    double time_scale_;                  // ts/dur multiplier (1.0 = none)
    bool keep_metadata_;                 // phase("metadata"): keep ph=4 records
    bool by_path_;
    dstd::Vector<UnitEvents> units_;
};

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_NATIVE_ROW_FOLD_H
