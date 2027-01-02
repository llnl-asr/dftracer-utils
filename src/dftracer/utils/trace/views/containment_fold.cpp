// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/column_name.h>
#include <dftracer/utils/dataframe/containment.h>
#include <dftracer/utils/dataframe/flame_arena.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/tuple.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/containment_fold.h>
#include <dftracer/utils/trace/views/event_source.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <utility>

namespace dftracer::utils::trace::views::detail {

using dataframe::Series;

namespace {

constexpr std::uint64_t SIGN_BIT = std::uint64_t{1} << 63;

FieldRef classify(dftracer::utils::dstd::StringIntern& intern,
                  dstd::StringView f, bool& needs_args,
                  dstd::Vector<dstd::String>& nested,
                  const dftracer::utils::trace::index::Roles* roles) {
    // A role's slot name reads the role; an undeclared one reads the field.
    if (roles) {
        auto role = [&](dstd::StringView path, dstd::StringView slot) {
            return !path.empty() && (f == path || f == slot);
        };
        if (role(roles->entity, "pid")) return {FieldRef::Kind::Pid};
        if (role(roles->lane, "tid")) return {FieldRef::Kind::Tid};
        if (role(roles->time, "ts")) return {FieldRef::Kind::Ts};
        if (role(roles->duration, "dur")) return {FieldRef::Kind::Dur};
        if (role(roles->name, "name")) return {FieldRef::Kind::Name};
    } else {
        if (f == "pid") return {FieldRef::Kind::Pid};
        if (f == "tid") return {FieldRef::Kind::Tid};
        if (f == "ts") return {FieldRef::Kind::Ts};
        if (f == "dur") return {FieldRef::Kind::Dur};
        if (f == "name") return {FieldRef::Kind::Name};
        if (f == "cat") return {FieldRef::Kind::Cat};
    }
    // The root may hold any name, so each is captured. An escaped or nested
    // name reads the capture alone.
    nested.emplace_back(f);
    if (!is_nested_path(f) && f.find('\\') == dstd::StringView::npos)
        needs_args = true;
    // A capture is stored under the flattened key its column name spells.
    dstd::String flat;
    const dstd::StringView key = common::flat_key_view(f, flat);
    return {FieldRef::Kind::Captured, intern.get_or_insert(key),
            intern.get_or_insert(roles ? key : common::strip_args_prefix(key))};
}

// Whether `f` is a fixed field that `ev` has no value for.
bool is_null(const FoldEvent& ev, const FieldRef& f) {
    using dftracer::utils::dstd::StringIntern;
    switch (f.kind) {
        case FieldRef::Kind::Pid:
            return has_mark(ev, FieldMark::NullPid);
        case FieldRef::Kind::Tid:
            return has_mark(ev, FieldMark::NullTid);
        case FieldRef::Kind::Ts:
            return has_mark(ev, FieldMark::NullTs);
        case FieldRef::Kind::Dur:
            return !ev.has_dur;
        case FieldRef::Kind::Name:
            return ev.name_id == StringIntern::NO_ID;
        case FieldRef::Kind::Cat:
            return ev.cat_id == StringIntern::NO_ID;
        case FieldRef::Kind::Captured:
            return false;
    }
    return false;
}

// The value of a fixed field, and of a captured one the bits of its int64: a
// fraction is cut off and a value out of range is the nearest one.
std::uint64_t field_u64(const FoldEvent& ev, const FieldRef& f) {
    constexpr std::int64_t HIGHEST = std::numeric_limits<std::int64_t>::max();
    switch (f.kind) {
        case FieldRef::Kind::Pid:
            return ev.pid;
        case FieldRef::Kind::Tid:
            return ev.tid;
        case FieldRef::Kind::Ts:
            return ev.ts;
        case FieldRef::Kind::Dur:
            return ev.dur;
        case FieldRef::Kind::Name:
            return ev.name_id;
        case FieldRef::Kind::Cat:
            return ev.cat_id;
        case FieldRef::Kind::Captured: {
            const FoldEvent::ArgValue* v = find_field(ev, f.key_id, f.bare_id);
            if (!v) return 0;
            if (const double* d = std::get_if<double>(v)) {
                if (*d >= 0x1p63) return HIGHEST;
                if (!(*d >= -0x1p63)) return SIGN_BIT;
                return static_cast<std::uint64_t>(
                    static_cast<std::int64_t>(*d));
            }
            if (const std::int64_t* i = std::get_if<std::int64_t>(v))
                return static_cast<std::uint64_t>(*i);
            if (std::holds_alternative<std::uint64_t>(*v)) return HIGHEST;
            return std::get<std::uint32_t>(*v);
        }
    }
    return 0;
}

std::uint32_t field_str_id(const FoldEvent& ev, const FieldRef& f) {
    if (f.kind == FieldRef::Kind::Name) return ev.name_id;
    if (f.kind == FieldRef::Kind::Cat) return ev.cat_id;
    if (f.kind == FieldRef::Kind::Captured) {
        const FoldEvent::ArgValue* v = find_field(ev, f.key_id, f.bare_id);
        if (v)
            if (const std::uint32_t* s = std::get_if<std::uint32_t>(v))
                return *s;
    }
    return 0xFFFFFFFFu;
}

// Appends the value of `f` to a lane key, so that two values that differ, or
// that differ in type, never give one key.
void append_lane_value(dstd::String& out, const FoldEvent& ev,
                       const FieldRef& f,
                       const dftracer::utils::dstd::StringIntern& intern) {
    using Special = FoldEvent::Special;
    const auto text = [&](dstd::StringView v) {
        dstd::fmt_append<"s{}:{}">(out, v.size(), v);
    };
    if (is_null(ev, f)) {
        out.push_back('n');
        return;
    }
    if (f.kind != FieldRef::Kind::Captured) {
        const std::uint32_t id = field_str_id(ev, f);
        if (id != 0xFFFFFFFFu)
            text(intern.resolve(id));
        else
            dstd::fmt_append<"i{};">(out, field_u64(ev, f));
        return;
    }
    const PodSource source(ev, intern);
    const dstd::StringView name = intern.resolve(f.key_id);
    if (const Special* s = source.special(name)) {
        out.push_back(*s == Special::TrueValue     ? 't'
                      : *s == Special::FalseValue  ? 'f'
                      : *s == Special::EmptyArray  ? '['
                      : *s == Special::EmptyObject ? '{'
                                                   : 'n');
        return;
    }
    if (const std::uint32_t id = field_str_id(ev, f); id != 0xFFFFFFFFu) {
        text(intern.resolve(id));
        return;
    }
    const FoldEvent::ArgValue* v = find_field(ev, f.key_id, f.bare_id);
    if (!v) {
        const auto container = container_text(ev, intern, name);
        if (container)
            dstd::fmt_append<"c{}:{}">(out, container->size(), *container);
        else
            out.push_back('n');
        return;
    }
    out.push_back('i');
    source.append_value(out, name);
    out.push_back(';');
}

// The interned combined group value for this event ("<v0> / <v1> / ..."), or
// 0xFFFFFFFF when the spec has no group. A null field gives nothing and an arg
// that the event lacks 0.
std::uint32_t group_id_of(const FoldEvent& ev, const ContainmentSpec& spec,
                          dftracer::utils::dstd::StringIntern& intern) {
    if (spec.group_fields.empty()) return 0xFFFFFFFFu;
    dstd::String key;
    dstd::fmt_append_join<" / ">(
        key, spec.group_fields, [&](dstd::String& o, const FieldRef& f) {
            if (is_null(ev, f)) return;
            const std::uint32_t sid = field_str_id(ev, f);
            if (sid != 0xFFFFFFFFu)
                o.append(intern.resolve(sid));
            else if (f.kind != FieldRef::Kind::Captured)
                o.append(dstd::to_string(field_u64(ev, f)));
            else if (!PodSource(ev, intern)
                          .append_value(o, intern.resolve(f.key_id)))
                o.push_back('0');
        });
    return intern.get_or_insert(key);
}

// The start and the end of the row at an index. An end can lie past the 64 bits
// of a start.
struct RowStart {
    dstd::Span<const ContainmentRow> rows;
    auto operator()(std::int64_t i) const {
        return rows[static_cast<std::size_t>(i)].start;
    }
};

struct RowEnd {
    dstd::Span<const ContainmentRow> rows;
    std::uint64_t dur_bias;
    RowEnd(dstd::Span<const ContainmentRow> of, const TimeOut& out)
        : rows(of), dur_bias(out.has_signed_dur ? SIGN_BIT : 0) {}
    dstd::int128_t operator()(std::int64_t i) const {
        const ContainmentRow& r = rows[static_cast<std::size_t>(i)];
        return dstd::int128_t{r.start} + r.dur - dur_bias;
    }
};

// What the rows of one lane share.
struct LaneKey {
    std::uint64_t pid = 0;
    std::uint64_t tid = 0;
    std::uint32_t lane_id;
    bool has_pid;
    bool has_tid;

    explicit LaneKey(const ContainmentRow& r)
        : lane_id(r.lane_id),
          has_pid(r.is_pid_lane && r.has_pid),
          has_tid(r.is_tid_lane && r.has_tid) {
        if (has_pid) pid = r.pid;
        if (has_tid) tid = r.tid;
    }
    bool operator==(const LaneKey&) const = default;
};

struct LaneKeyHash {
    using is_avalanching = void;
    std::size_t operator()(const LaneKey& k) const noexcept {
        using dftracer::utils::dstd::hash::splitmix64;
        const std::uint64_t rest = std::uint64_t{k.lane_id} << 2 |
                                   std::uint64_t{k.has_pid} << 1 |
                                   std::uint64_t{k.has_tid};
        return static_cast<std::size_t>(
            splitmix64(splitmix64(splitmix64(k.pid) ^ k.tid) ^ rest));
    }
};

}  // namespace

dstd::Vector<dstd::Vector<std::int64_t>> sorted_lanes(
    dstd::Span<const ContainmentRow> rows, const TimeOut& out) {
    const RowStart start{rows};
    const RowEnd end(rows, out);
    dstd::HashMap<LaneKey, dstd::Vector<std::int64_t>, LaneKeyHash> lane_map;
    const std::int64_t n = static_cast<std::int64_t>(rows.size());
    for (std::int64_t i = 0; i < n; ++i)
        lane_map[LaneKey(rows[static_cast<std::size_t>(i)])].push_back(i);
    dstd::Vector<dstd::Vector<std::int64_t>> lanes;
    lanes.reserve(lane_map.size());
    for (auto& entry : lane_map) {
        lanes.push_back(std::move(entry.second));
    }
    dataframe::parallel_for(
        static_cast<std::int64_t>(lanes.size()), 1,
        [&](std::int64_t lb, std::int64_t le) {
            for (std::int64_t li = lb; li < le; ++li)
                dstd::stable_sort(lanes[static_cast<std::size_t>(li)].begin(),
                                  lanes[static_cast<std::size_t>(li)].end(),
                                  [&](std::int64_t a, std::int64_t c) {
                                      if (start(a) != start(c))
                                          return start(a) < start(c);
                                      return end(a) > end(c);
                                  });
        });
    return lanes;
}

ContainmentSpec make_containment_spec(
    dftracer::utils::dstd::StringIntern& intern,
    dstd::Span<const dstd::String> partition, dstd::StringView start_field,
    dstd::StringView dur_field, dstd::StringView name_field,
    dstd::Span<const dstd::String> group,
    const dftracer::utils::trace::index::RecordSchema* path_schema,
    double time_scale) {
    ContainmentSpec s;
    const trace::index::Roles* roles =
        path_schema ? &path_schema->roles : nullptr;
    for (const dstd::String& f : partition) {
        const FieldRef ref =
            classify(intern, f, s.needs_args, s.nested_captures, roles);
        if (ref.kind == FieldRef::Kind::Pid)
            s.is_pid_lane = true;
        else if (ref.kind == FieldRef::Kind::Tid)
            s.is_tid_lane = true;
        else
            s.lane_fields.push_back(ref);
    }
    for (const dstd::String& f : group)
        s.group_fields.push_back(
            classify(intern, f, s.needs_args, s.nested_captures, roles));
    s.start_ref =
        classify(intern, start_field, s.needs_args, s.nested_captures, roles);
    s.dur_ref =
        classify(intern, dur_field, s.needs_args, s.nested_captures, roles);
    s.name_ref =
        classify(intern, name_field, s.needs_args, s.nested_captures, roles);
    // The ts and dur slots hold microseconds; write them in the role units.
    s.out = {time_scale,
             time_scale,
             false,
             roles != nullptr,
             s.start_ref.kind == FieldRef::Kind::Captured,
             s.dur_ref.kind == FieldRef::Kind::Captured};
    if (roles) {
        if (s.start_ref.kind == FieldRef::Kind::Ts)
            s.out.ts /= trace::index::micros_per(roles->time_unit);
        if (s.dur_ref.kind == FieldRef::Kind::Dur)
            s.out.dur /= trace::index::micros_per(roles->duration_unit);
        s.out.floating = roles->time_unit != trace::index::TimeUnit::Us ||
                         roles->duration_unit != trace::index::TimeUnit::Us;
    }
    return s;
}

bool containment_row(const FoldEvent& ev, const ContainmentSpec& spec,
                     dftracer::utils::dstd::StringIntern& intern,
                     ContainmentRow& out) {
    if (leaves_out(ev, false) || is_null(ev, spec.start_ref) ||
        is_null(ev, spec.dur_ref))
        return false;
    std::uint32_t lane_id = 0xFFFFFFFFu;
    if (!spec.lane_fields.empty()) {
        dstd::String lane;
        for (const FieldRef& f : spec.lane_fields)
            append_lane_value(lane, ev, f, intern);
        lane_id = intern.get_or_insert(lane);
    }
    const std::uint64_t start =
        field_u64(ev, spec.start_ref) + (spec.out.has_signed_ts ? SIGN_BIT : 0);
    const std::uint64_t dur =
        field_u64(ev, spec.dur_ref) + (spec.out.has_signed_dur ? SIGN_BIT : 0);
    out = ContainmentRow{ev.pid,
                         ev.tid,
                         start,
                         dur,
                         field_str_id(ev, spec.name_ref),
                         group_id_of(ev, spec, intern),
                         lane_id,
                         !has_mark(ev, FieldMark::NullPid),
                         !has_mark(ev, FieldMark::NullTid),
                         spec.is_pid_lane,
                         spec.is_tid_lane};
    return true;
}

ContainmentFold::ContainmentFold(
    dftracer::utils::dstd::StringIntern& intern,
    dstd::Vector<dstd::String> partition, dstd::String start_field,
    dstd::String dur_field, dstd::String name_field, double time_scale,
    dstd::Vector<dstd::String> group,
    const dftracer::utils::trace::index::RecordSchema* path_schema)
    : intern_(&intern),
      spec_(make_containment_spec(intern, partition, start_field, dur_field,
                                  name_field, group, path_schema, time_scale)) {
}

dstd::UniquePtr<Fold> ContainmentFold::slice() const {
    auto s = dstd::make_unique<ContainmentFold>(*this);
    s->rows_.clear();
    return s;
}

dstd::Result<void> ContainmentFold::step(const FoldBatch& batch) {
    ContainmentRow r;
    for (const FoldEvent& ev : batch.events)
        if (containment_row(ev, spec_, *intern_, r)) rows_.push_back(r);
    return {};
}

dstd::Result<void> ContainmentFold::merge(Fold& other) {
    auto& o = static_cast<ContainmentFold&>(other);
    rows_.insert(rows_.end(), std::make_move_iterator(o.rows_.begin()),
                 std::make_move_iterator(o.rows_.end()));
    o.rows_.clear();
    return {};
}

dataframe::Schema call_tree_schema(const TimeOut& out) {
    using T = dataframe::TypeId;
    const auto whole = [](bool is_signed) {
        return is_signed ? T::Int64 : T::Uint64;
    };
    const T id = whole(out.has_signed_ids);
    const T ts = out.floating ? T::Float64 : whole(out.has_signed_ts);
    const T dur = out.floating ? T::Float64 : whole(out.has_signed_dur);
    dataframe::Schema s;
    for (const auto& [name, type] : {dstd::Pair<const char*, T>{"pid", id},
                                     {"tid", id},
                                     {"ts", ts},
                                     {"dur", dur},
                                     {"name", T::String},
                                     {"level", T::Int64},
                                     {"parent_id", T::Int64}})
        s.fields.push_back(
            dataframe::Field{name, dataframe::scalar(type), true});
    return s;
}

dataframe::DataFrame build_call_tree(
    dstd::Span<const ContainmentRow> rows,
    dstd::Span<const dstd::Vector<std::int64_t>> lanes,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    const std::int64_t n = static_cast<std::int64_t>(rows.size());
    const std::int64_t nlanes = static_cast<std::int64_t>(lanes.size());
    const RowStart start{rows};
    const RowEnd end(rows, time_out);

    // Rows arrive in worker order; emit them lane by lane in start order so
    // the rows, and the parent row numbers, do not depend on the workers.
    dstd::Vector<std::size_t> lane_order(lanes.size());
    for (std::size_t i = 0; i < lanes.size(); ++i) lane_order[i] = i;
    std::sort(lane_order.begin(), lane_order.end(),
              [&](std::size_t a, std::size_t b) {
                  const ContainmentRow& x =
                      rows[static_cast<std::size_t>(lanes[a].front())];
                  const ContainmentRow& y =
                      rows[static_cast<std::size_t>(lanes[b].front())];
                  const auto id = [&](std::uint64_t v) {
                      return time_out.has_signed_ids ? v ^ SIGN_BIT : v;
                  };
                  const auto text = [&](const ContainmentRow& r) {
                      return r.lane_id == 0xFFFFFFFFu
                                 ? dstd::StringView{}
                                 : intern.resolve(r.lane_id);
                  };
                  const auto key = [&](const ContainmentRow& r) {
                      return dstd::make_tuple(id(r.pid), r.has_pid, id(r.tid),
                                              r.has_tid, text(r));
                  };
                  return key(x) < key(y);
              });
    dstd::Vector<std::int64_t> offset(lanes.size() + 1, 0);
    for (std::size_t p = 0; p < lanes.size(); ++p)
        offset[p + 1] =
            offset[p] + static_cast<std::int64_t>(lanes[lane_order[p]].size());

    dstd::Vector<std::uint64_t> pid(static_cast<std::size_t>(n));
    dstd::Vector<std::uint64_t> tid(static_cast<std::size_t>(n));
    // Bytes, as lanes are filled at once.
    dstd::Vector<std::uint8_t> has_pid(static_cast<std::size_t>(n));
    dstd::Vector<std::uint8_t> has_tid(static_cast<std::size_t>(n));
    dstd::Vector<std::uint8_t> has_name(static_cast<std::size_t>(n));
    dstd::Vector<std::uint64_t> ts(static_cast<std::size_t>(n));
    dstd::Vector<std::uint64_t> dur(static_cast<std::size_t>(n));
    const std::uint64_t ts_bias = time_out.has_signed_ts ? SIGN_BIT : 0;
    const std::uint64_t dur_bias = time_out.has_signed_dur ? SIGN_BIT : 0;
    dstd::Vector<dstd::StringView> names(static_cast<std::size_t>(n));
    dstd::Vector<std::int64_t> level(static_cast<std::size_t>(n), 0);
    dstd::Vector<std::int64_t> parent(static_cast<std::size_t>(n), -1);
    dataframe::parallel_for(nlanes, 1, [&](std::int64_t lb, std::int64_t le) {
        dstd::Vector<dstd::Pair<dstd::int128_t, std::int64_t>> stack;
        for (std::int64_t p = lb; p < le; ++p) {
            const dstd::Vector<std::int64_t>& lane =
                lanes[lane_order[static_cast<std::size_t>(p)]];
            const std::int64_t base = offset[static_cast<std::size_t>(p)];
            dataframe::containment_walk_rows(
                lane, start, end, std::int64_t(-1),
                [&](std::int64_t k, std::int64_t lv,
                    std::int64_t par) -> std::int64_t {
                    const auto o = static_cast<std::size_t>(base + k);
                    const ContainmentRow& r =
                        rows[static_cast<std::size_t>(lane[k])];
                    level[o] = lv;
                    parent[o] = par;
                    pid[o] = r.pid;
                    tid[o] = r.tid;
                    has_pid[o] = r.has_pid;
                    has_tid[o] = r.has_tid;
                    has_name[o] = r.name_id != 0xFFFFFFFFu;
                    ts[o] = r.start - ts_bias;
                    dur[o] = r.dur - dur_bias;
                    if (r.name_id != 0xFFFFFFFFu)
                        names[o] = intern.resolve(r.name_id);
                    return base + k;
                },
                stack);
        }
    });

    dataframe::DataFrame out;
    const dataframe::Schema schema = call_tree_schema(time_out);
    for (const dataframe::Field& field : schema.fields)
        out.names.emplace_back(field.name);
    const auto ids = [&](dstd::Span<const std::uint64_t> v,
                         dstd::Span<const std::uint8_t> present) {
        const dstd::Vector<std::uint8_t> valid =
            dataframe::validity_of(present);
        return Series::flat(time_out.has_signed_ids ? dataframe::TypeId::Int64
                                                    : dataframe::TypeId::Uint64,
                            v.data(), n,
                            valid.empty() ? nullptr : valid.data());
    };
    out.columns.push_back(ids(pid, has_pid));
    out.columns.push_back(ids(tid, has_tid));
    const auto times = [&](dstd::Span<std::uint64_t> v, double scale,
                           bool is_signed) {
        const auto scaled = [&](std::uint64_t t) {
            return (is_signed
                        ? static_cast<double>(static_cast<std::int64_t>(t))
                        : static_cast<double>(t)) *
                   scale;
        };
        if (time_out.floating) {
            dstd::Vector<double> values(v.size());
            for (std::size_t i = 0; i < v.size(); ++i) values[i] = scaled(v[i]);
            return Series::flat_f64(values.data(), n);
        }
        // A double holds no whole number past 2^53.
        if (scale != 1.0)
            for (std::uint64_t& t : v) {
                const double to = scaled(t);
                t = to < 0 ? static_cast<std::uint64_t>(
                                 static_cast<std::int64_t>(to))
                    : to >= 0x1p64 ? UINT64_MAX
                                   : static_cast<std::uint64_t>(to);
            }
        return Series::flat(
            is_signed ? dataframe::TypeId::Int64 : dataframe::TypeId::Uint64,
            v.data(), n);
    };
    out.columns.push_back(times(ts, time_out.ts, time_out.has_signed_ts));
    out.columns.push_back(times(dur, time_out.dur, time_out.has_signed_dur));
    const dstd::Vector<std::uint8_t> named = dataframe::validity_of(has_name);
    out.columns.push_back(
        Series::strings(dstd::Span<const dstd::StringView>(names),
                        named.empty() ? nullptr : named.data()));
    out.columns.push_back(Series::flat_i64(level.data(), n));
    out.columns.push_back(Series::flat_i64(parent.data(), n));
    return out;
}

static dstd::Vector<dataframe::FlameNode> fold_flame_arena(
    dstd::Span<const ContainmentRow> rows,
    dstd::Span<const dstd::Vector<std::int64_t>> lanes,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    const std::int64_t nlanes = static_cast<std::int64_t>(lanes.size());
    const RowStart start{rows};
    const RowEnd end(rows, time_out);
    auto name_of = [&](std::uint32_t id) -> dstd::StringView {
        return id == 0xFFFFFFFFu ? dstd::StringView{} : intern.resolve(id);
    };

    dstd::Vector<dstd::Vector<dataframe::FlameNode>> arenas(
        static_cast<std::size_t>(nlanes));
    dataframe::parallel_for(nlanes, 1, [&](std::int64_t lb, std::int64_t le) {
        dstd::Vector<dstd::Pair<dstd::int128_t, std::uint32_t>> stack;
        for (std::int64_t li = lb; li < le; ++li) {
            const dstd::Vector<std::int64_t>& lane =
                lanes[static_cast<std::size_t>(li)];
            dstd::Vector<dataframe::FlameNode>& arena =
                arenas[static_cast<std::size_t>(li)];
            arena.emplace_back();
            arena[0].name = "all";
            dataframe::containment_walk_rows(
                lane, start, end, static_cast<std::uint32_t>(0),
                [&](std::int64_t k, std::int64_t, std::uint32_t par) {
                    const ContainmentRow& r =
                        rows[static_cast<std::size_t>(lane[k])];
                    const double dur =
                        (time_out.has_signed_dur
                             ? static_cast<double>(
                                   static_cast<std::int64_t>(r.dur - SIGN_BIT))
                             : static_cast<double>(r.dur)) *
                        time_out.dur;
                    if (par == 0 && r.group_id != 0xFFFFFFFFu)
                        par = dataframe::fold_flame_node(
                            arena, name_of(r.group_id), dur, 0);
                    return dataframe::fold_flame_node(arena, name_of(r.name_id),
                                                      dur, par);
                },
                stack);
        }
    });

    dstd::Vector<dataframe::FlameNode> merged;
    merged.emplace_back();
    merged[0].name = "all";
    for (const auto& arena : arenas)
        dataframe::merge_flame_arena(merged, 0, arena, 0);
    return merged;
}

// Root rollup (sum top-level totals) + emit the node frame.
static dataframe::DataFrame flame_arena_to_frame(
    dstd::Vector<dataframe::FlameNode> merged) {
    if (merged.empty()) {
        merged.emplace_back();
        merged[0].name = "all";
    }
    for (std::uint32_t c : merged[0].children) {
        merged[0].total += merged[c].total;
        merged[0].count += merged[c].count;
    }

    const std::int64_t nn = static_cast<std::int64_t>(merged.size());
    dstd::Vector<std::int64_t> node_id(static_cast<std::size_t>(nn));
    dstd::Vector<std::int64_t> par(static_cast<std::size_t>(nn), -1);
    dstd::Vector<std::int64_t> level(static_cast<std::size_t>(nn), 0);
    dstd::Vector<std::int64_t> count(static_cast<std::size_t>(nn));
    dstd::Vector<double> total(static_cast<std::size_t>(nn));
    dstd::Vector<double> self(static_cast<std::size_t>(nn));
    dstd::Vector<dstd::String> names(static_cast<std::size_t>(nn));
    for (std::int64_t i = 0; i < nn; ++i) {
        const dataframe::FlameNode& nd = merged[static_cast<std::size_t>(i)];
        node_id[static_cast<std::size_t>(i)] = i;
        names[static_cast<std::size_t>(i)] = nd.name;
        total[static_cast<std::size_t>(i)] = nd.total;
        self[static_cast<std::size_t>(i)] = nd.self < 0 ? 0.0 : nd.self;
        count[static_cast<std::size_t>(i)] =
            static_cast<std::int64_t>(nd.count);
        for (std::uint32_t c : nd.children) {
            par[c] = i;
            level[c] = level[static_cast<std::size_t>(i)] + 1;
        }
    }
    dataframe::DataFrame out;
    for (const char* column :
         {"node_id", "parent", "name", "level", "total", "self", "count"})
        out.names.emplace_back(column);
    out.columns.push_back(Series::flat_i64(node_id.data(), nn));
    out.columns.push_back(Series::flat_i64(par.data(), nn));
    out.columns.push_back(Series::strings(names));
    out.columns.push_back(Series::flat_i64(level.data(), nn));
    out.columns.push_back(Series::flat_f64(total.data(), nn));
    out.columns.push_back(Series::flat_f64(self.data(), nn));
    out.columns.push_back(Series::flat_i64(count.data(), nn));
    return out;
}

dataframe::DataFrame build_flamegraph(
    dstd::Span<const ContainmentRow> rows,
    dstd::Span<const dstd::Vector<std::int64_t>> lanes,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    return flame_arena_to_frame(
        fold_flame_arena(rows, lanes, intern, time_out));
}

dstd::String flamegraph_partial(
    dstd::Span<const ContainmentRow> rows,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    dstd::Vector<std::uint8_t> b = dataframe::serialize_flame_arena(
        fold_flame_arena(rows, sorted_lanes(rows, time_out), intern, time_out));
    return dstd::String(b.begin(), b.end());
}

dataframe::DataFrame merge_flamegraph_partials(
    dstd::Span<const dstd::StringView> partials) {
    dstd::Vector<dataframe::FlameNode> merged;
    merged.emplace_back();
    merged[0].name = "all";
    for (dstd::StringView p : partials) {
        dstd::Vector<dataframe::FlameNode> a =
            dataframe::deserialize_flame_arena(
                reinterpret_cast<const std::uint8_t*>(p.data()), p.size());
        if (!a.empty()) dataframe::merge_flame_arena(merged, 0, a, 0);
    }
    return flame_arena_to_frame(std::move(merged));
}

dstd::Pair<dataframe::DataFrame, dataframe::DataFrame> build_containment_both(
    dstd::Span<const ContainmentRow> rows,
    const dftracer::utils::dstd::StringIntern& intern,
    const TimeOut& time_out) {
    dstd::Vector<dstd::Vector<std::int64_t>> lanes =
        sorted_lanes(rows, time_out);
    return {build_call_tree(rows, lanes, intern, time_out),
            build_flamegraph(rows, lanes, intern, time_out)};
}

}  // namespace dftracer::utils::trace::views::detail
