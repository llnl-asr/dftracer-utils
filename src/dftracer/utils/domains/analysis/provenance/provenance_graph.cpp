// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/analysis/provenance/constant_query.h>
#include <dftracer/utils/domains/analysis/provenance/provenance_graph.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/json/dom_form.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/json/writer.h>
#include <dftracer/utils/trace/internal/io_call_table.h>
#include <dftracer/utils/trace/views/view.h>
#include <simdjson.h>

#include <algorithm>
#include <initializer_list>
#include <iterator>
#include <tuple>
#include <utility>

namespace dftracer::utils::domains::analysis::provenance {

namespace {

std::int64_t int_field(simdjson::dom::object fields, dstd::StringView key,
                       std::int64_t fallback) {
    const auto v = fields[key];
    return v.error() ? fallback
                     : json::json_integer(v.value_unsafe()).value_or(fallback);
}

constexpr dstd::StringView ENTITY_PREFIX = "prov_entity:";
constexpr dstd::StringView TYPE_PREFIX = "prov_type:";

// dftracer entity API enums (common/entity.h), rendered as names.
template <std::size_t N>
dstd::StringView name_of(const dstd::StringView (&names)[N], std::int64_t code,
                         dstd::StringView other) {
    return code >= 0 && code < static_cast<std::int64_t>(N) ? names[code]
                                                            : other;
}
dstd::String store_name(dstd::StringView v) {
    static constexpr dstd::StringView names[] = {
        "memory",      "gpu_memory",   "local_disk",
        "parallel_fs", "burst_buffer", "object_store",
        "database",    "network",      "other"};
    if (v.empty()) return "memory";
    const auto code = dstd::from_chars<std::int64_t>(v);
    return dstd::String(code ? name_of(names, *code, "other") : v);
}
dstd::String role_name(dstd::StringView v) {
    static constexpr dstd::StringView names[] = {
        "unknown", "input", "output", "intermediate", "parameter", "reference"};
    const auto code = dstd::from_chars<std::int64_t>(v);
    return dstd::String(code ? name_of(names, *code, "unknown") : v);
}
dstd::String relation_name(dstd::StringView v) {
    static constexpr dstd::StringView names[] = {
        "derived_from",      "revision_of",  "contains",  "part_of",
        "specialization_of", "alternate_of", "depends_on"};
    constexpr std::int64_t FIRST_CODE = 16;
    if (const auto code = dstd::from_chars<std::int64_t>(v))
        return dstd::String(name_of(names, *code - FIRST_CODE, "related"));
    const bool known =
        std::find(std::begin(names), std::end(names), v) != std::end(names);
    return dstd::String(known ? v : "related");
}
constexpr dstd::StringView EVENT_RELATIONS[] = {"used", "generated",
                                                "invalidated", "updated"};

// Whether `line` holds the quoted key `key` with a value that starts with
// `open`. JSON allows white space on both sides of the colon.
bool has_key(dstd::StringView line, dstd::StringView key, char open) {
    constexpr dstd::StringView SPACE = " \t\r\n";
    for (auto at = line.find(key); at != dstd::StringView::npos;
         at = line.find(key, at + key.size())) {
        auto next = line.find_first_not_of(SPACE, at + key.size());
        if (next == dstd::StringView::npos || line[next] != ':') continue;
        next = line.find_first_not_of(SPACE, next + 1);
        if (next != dstd::StringView::npos && line[next] == open) return true;
    }
    return false;
}

// Cheap byte-level prefilter: only lines that can hold provenance get parsed.
bool maybe_provenance(dstd::StringView line) {
    for (dstd::StringView key :
         {"\"used\"", "\"generated\"", "\"invalidated\"", "\"updated\""})
        if (has_key(line, key, '[')) return true;
    if (has_key(line, "\"relations\"", '{')) return true;
    for (dstd::StringView text : {"\"EH\"", "\"ET\"", "\"ER\"", "prov_"})
        if (line.find(text) != dstd::StringView::npos) return true;
    return false;
}

// The text of a string or an integer, else "".
dstd::String text_of(simdjson::simdjson_result<simdjson::dom::element> v) {
    if (v.error()) return {};
    if (v.is_string()) return dstd::String(v.get_string().value_unsafe());
    if (v.is_int64()) return dstd::to_string(v.get_int64().value_unsafe());
    if (v.is_uint64()) return dstd::to_string(v.get_uint64().value_unsafe());
    return {};
}

void str_array(simdjson::dom::object o, dstd::StringView k,
               dstd::Vector<dstd::String>& out) {
    simdjson::dom::array arr;
    if (o[k].get(arr) != simdjson::SUCCESS) return;
    for (simdjson::dom::element e : arr) {
        dstd::String text = text_of(std::move(e));
        if (!text.empty()) out.push_back(std::move(text));
    }
}

// Per-slot partial. Slots get the records in any order, so it keeps what
// @ref finish needs for an answer that does not depend on that order.
struct Acc {
    dstd::HashMap<dstd::String, ProvenanceEntity> entities;
    // Events with relation arrays. Each is an activity of its own.
    dstd::Vector<ProvenanceActivity> events;
    // PROV and PROV_CONT events by prov_aid, joined at the end.
    dstd::HashMap<dstd::String, dstd::Vector<ProvenanceActivity>> parts;
    dstd::HashMap<dstd::String, ProvenanceType> types;
    dstd::Vector<ProvenanceEntityRelation> entity_relations;
    ProvenanceStats stats;
};

void split_hashes(dstd::StringView s, dstd::Vector<dstd::String>& out) {
    while (!s.empty()) {
        auto c = s.find(',');
        auto tok = s.substr(0, c);
        if (!tok.empty()) out.emplace_back(tok);
        if (c == dstd::StringView::npos) break;
        s.remove_prefix(c + 1);
    }
}

dstd::StringView str_field(simdjson::dom::object o, dstd::StringView k) {
    auto v = o[k];
    if (v.error() || !v.is_string()) return {};
    return v.get_string().value_unsafe();
}

void add_pid(dstd::Vector<std::int64_t>& v, std::int64_t pid) {
    if (std::find(v.begin(), v.end(), pid) == v.end()) v.push_back(pid);
}

// Processes can declare one thing with different words. The declaration that
// fills more fields wins, then the smaller one.
bool wins(const ProvenanceEntity& x, const ProvenanceEntity& y) {
    const auto rank = [](const ProvenanceEntity& e) {
        return e.uri.empty() + e.type.empty() + e.id.empty();
    };
    const int a = rank(x), b = rank(y);
    if (a != b) return a < b;
    return std::tie(x.type, x.id, x.store, x.uri) <
           std::tie(y.type, y.id, y.store, y.uri);
}
bool wins(const ProvenanceType& x, const ProvenanceType& y) {
    const auto rank = [](const ProvenanceType& t) {
        return t.role.empty() + t.description.empty();
    };
    const int a = rank(x), b = rank(y);
    if (a != b) return a < b;
    return std::tie(x.role, x.description) < std::tie(y.role, y.description);
}

void declare(Acc& a, ProvenanceEntity&& e) {
    auto [it, fresh] = a.entities.try_emplace(e.hash);
    auto& kept = it->second;
    if (!fresh) {
        for (auto pid : kept.pids) add_pid(e.pids, pid);
        if (!wins(e, kept)) {
            kept.pids = std::move(e.pids);
            return;
        }
    }
    kept = std::move(e);
}
void declare(Acc& a, ProvenanceType&& t) {
    auto [it, fresh] = a.types.try_emplace(t.name);
    if (fresh || wins(t, it->second)) it->second = std::move(t);
}

// The next field of `rest`, which ends at the next `|`.
dstd::StringView take_field(dstd::StringView& rest) {
    const auto bar = rest.find('|');
    const dstd::StringView field = rest.substr(0, bar);
    rest = bar == dstd::StringView::npos ? dstd::StringView{}
                                         : rest.substr(bar + 1);
    return field;
}

// Parses `line` into its object and the object under its `args`; false when
// it has no such pair. The result stays valid until the thread's next parse.
bool parse_record(dstd::StringView line, simdjson::dom::object& root,
                  simdjson::dom::object& args) {
    thread_local simdjson::dom::parser parser;
    auto doc = parser.parse(line.data(), line.size());
    if (doc.error()) doc = json::parse_refused(parser, line);
    if (doc.error() || !doc.value_unsafe().is_object()) return false;
    root = doc.value_unsafe().get_object().value_unsafe();
    auto args_r = root["args"];
    if (args_r.error() || !args_r.is_object()) return false;
    args = args_r.get_object().value_unsafe();
    return true;
}

void ingest(Acc& a, dstd::StringView line) {
    simdjson::dom::object root;
    simdjson::dom::object args;
    if (!parse_record(line, root, args)) return;
    std::int64_t pid = int_field(root, "pid", 0);

    auto key = str_field(args, "name");

    // ---- dftracer entity API records (EH / ET / ER) and relation arrays.
    auto rec = str_field(root, "name");
    // Structured fields (current) or name/value with '|' (earlier prototype).
    // The last field of a value keeps its bars.
    auto field_or = [&](dstd::StringView k, int idx,
                        bool last = false) -> dstd::String {
        dstd::String text = text_of(args[k]);
        if (!text.empty() || idx < 0) return text;
        dstd::StringView val = str_field(args, "value");
        for (int i = 0; i < idx; ++i) take_field(val);
        return dstd::String(last ? val : take_field(val));
    };
    if (rec == "EH") {
        ++a.stats.entity_records;
        dstd::String id = field_or("id", -1);
        if (id.empty()) id = key;  // earlier layout: name = id
        if (id.empty()) return;
        ProvenanceEntity e;
        e.hash = id;
        e.id = std::move(id);  // the app key is hashed, never stored
        e.type = field_or("type", 0);
        e.store = store_name(field_or("store", 1));
        e.uri = field_or("uri", 2, true);
        e.pids.push_back(pid);
        declare(a, std::move(e));
        return;
    }
    if (rec == "ET") {
        dstd::String name = field_or("type", -1);
        if (name.empty()) name = key;
        if (name.empty()) return;
        ProvenanceType t;
        t.name = std::move(name);
        t.role = role_name(field_or("role", 0));
        t.description = field_or("description", 1, true);
        declare(a, std::move(t));
        return;
    }
    if (rec == "ER") {
        dstd::String rel = field_or("relation", -1);
        if (rel.empty()) rel = key;
        dstd::String subj = field_or("subject", 0), obj = field_or("object", 1);
        if (!subj.empty() && !obj.empty())
            a.entity_relations.push_back(
                ProvenanceEntityRelation{relation_name(rel), subj, obj});
        return;
    }
    {
        // Relations: args.relations{...} (current) or top-level arrays.
        simdjson::dom::object nested;
        const bool has_nested =
            args["relations"].get(nested) == simdjson::SUCCESS;
        dstd::Vector<dstd::String> rel[4];
        bool any = false;
        for (int i = 0; i < 4; ++i) {
            if (has_nested) str_array(nested, EVENT_RELATIONS[i], rel[i]);
            str_array(args, EVENT_RELATIONS[i], rel[i]);
            any = any || !rel[i].empty();
        }
        if (any) {
            ++a.stats.prov_events;
            auto& act = a.events.emplace_back();
            act.aid = dstd::fmt<"{}:{}:{}">(pid, int_field(root, "id", 0),
                                            int_field(root, "ts", 0));
            act.has_main = true;
            act.name = str_field(root, "name");
            act.cat = str_field(root, "cat");
            auto atype = str_field(args, "activity");
            act.activity = atype.empty() ? act.cat : dstd::String(atype);
            act.pid = pid;
            act.ts = static_cast<std::uint64_t>(int_field(root, "ts", 0));
            act.dur = static_cast<std::uint64_t>(int_field(root, "dur", 0));
            act.used = std::move(rel[0]);
            act.generated = std::move(rel[1]);
            act.invalidated = std::move(rel[2]);
            act.updated = std::move(rel[3]);
            return;
        }
    }

    // ---- legacy dftracer_prov helper records (prov_entity:/prov_type:/PROV).
    // Entity declaration: a metadata record keyed prov_entity:<hash>.
    // Entity type description: prov_type:<type> = "<role>|<description>".
    if (key.size() > TYPE_PREFIX.size() && key.starts_with(TYPE_PREFIX)) {
        ProvenanceType t;
        t.name = key.substr(TYPE_PREFIX.size());
        dstd::StringView val = str_field(args, "value");
        if (val.find('|') != dstd::StringView::npos) t.role = take_field(val);
        t.description = val;
        declare(a, std::move(t));
        return;
    }
    if (key.size() > ENTITY_PREFIX.size() && key.starts_with(ENTITY_PREFIX)) {
        ++a.stats.entity_records;
        ProvenanceEntity e;
        e.hash = key.substr(ENTITY_PREFIX.size());
        dstd::StringView val = str_field(args, "value");
        e.type = take_field(val);
        e.id = take_field(val);
        e.store = take_field(val);
        if (e.store.empty()) e.store = "memory";
        e.uri = val;
        e.pids.push_back(pid);
        declare(a, std::move(e));
        return;
    }

    auto cat = str_field(root, "cat");
    if (cat != "PROV" && cat != "PROV_CONT") return;
    auto aid = str_field(args, "prov_aid");
    if (aid.empty()) return;
    auto& act = a.parts[dstd::String(aid)].emplace_back();
    act.aid = aid;
    act.ts = static_cast<std::uint64_t>(int_field(root, "ts", 0));
    split_hashes(str_field(args, "prov_used"), act.used);
    split_hashes(str_field(args, "prov_generated"), act.generated);
    if (cat == "PROV_CONT") {
        ++a.stats.cont_events;
        return;
    }
    ++a.stats.prov_events;
    act.has_main = true;
    act.name = str_field(root, "name");
    act.cat = cat;
    act.activity = str_field(args, "prov_activity");
    act.pid = pid;
    act.dur = static_cast<std::uint64_t>(int_field(root, "dur", 0));
    act.nused = int_field(args, "prov_nused", -1);
    act.ngen = int_field(args, "prov_ngen", -1);
}

template <class T>
void append(dstd::Vector<T>& to, dstd::Vector<T>&& from) {
    to.insert(to.end(), std::make_move_iterator(from.begin()),
              std::make_move_iterator(from.end()));
}

Acc merge(Acc&& x, Acc&& y) {
    append(x.entity_relations, std::move(y.entity_relations));
    append(x.events, std::move(y.events));
    for (auto& [n, t] : y.types) declare(x, std::move(t));
    for (auto& [h, e] : y.entities) declare(x, std::move(e));
    for (auto& [aid, parts] : y.parts) append(x.parts[aid], std::move(parts));
    x.stats.entity_records += y.stats.entity_records;
    x.stats.prov_events += y.stats.prov_events;
    x.stats.cont_events += y.stats.cont_events;
    return std::move(x);
}

bool comes_before(const ProvenanceActivity& x, const ProvenanceActivity& y) {
    return std::tie(x.ts, x.aid, x.pid, x.name, x.cat, x.activity, x.dur,
                    x.used, x.generated, x.invalidated, x.updated, x.nused,
                    x.ngen) < std::tie(y.ts, y.aid, y.pid, y.name, y.cat,
                                       y.activity, y.dur, y.used, y.generated,
                                       y.invalidated, y.updated, y.nused,
                                       y.ngen);
}

// The activity of one prov_aid: its PROV event, then the chunks in the order
// they were written.
ProvenanceActivity join_parts(dstd::Vector<ProvenanceActivity>&& parts) {
    std::sort(parts.begin(), parts.end(), [](const auto& x, const auto& y) {
        if (x.has_main != y.has_main) return x.has_main;
        return comes_before(x, y);
    });
    ProvenanceActivity act = std::move(parts[0]);
    for (std::size_t i = 1; i < parts.size(); ++i) {
        append(act.used, std::move(parts[i].used));
        append(act.generated, std::move(parts[i].generated));
    }
    return act;
}

// Events that share a process, an id and a time would share an aid too, so each
// after the first gets the next free number. An aid from the trace stays.
void number_events(Acc& a) {
    std::sort(a.events.begin(), a.events.end(), comes_before);
    // The aids in use, each with the last number that went after it. The views
    // stay valid, because only an aid with no view changes.
    dstd::HashMap<dstd::StringView, std::size_t> last;
    for (const auto& [aid, parts] : a.parts) last.emplace(aid, 0);
    for (auto& event : a.events) {
        const auto [it, fresh] = last.emplace(event.aid, 0);
        if (fresh) continue;
        dstd::String aid;
        do {
            aid = dstd::fmt<"{}:{}">(event.aid, ++it->second);
        } while (last.contains(aid));
        event.aid = std::move(aid);
        last.emplace(event.aid, 0);
    }
}

ProvenanceGraph finish(Acc&& a) {
    ProvenanceGraph g;
    g.stats = a.stats;
    for (auto& [n, t] : a.types) g.types.push_back(std::move(t));
    std::sort(g.types.begin(), g.types.end(),
              [](const auto& x, const auto& y) { return x.name < y.name; });

    // Processes repeat the relations they share, and an edge is one edge.
    g.entity_relations = std::move(a.entity_relations);
    const auto edge = [](const ProvenanceEntityRelation& r) {
        return std::tie(r.relation, r.subject, r.object);
    };
    std::sort(g.entity_relations.begin(), g.entity_relations.end(),
              [&](const auto& x, const auto& y) { return edge(x) < edge(y); });
    g.entity_relations.erase(
        std::unique(
            g.entity_relations.begin(), g.entity_relations.end(),
            [&](const auto& x, const auto& y) { return edge(x) == edge(y); }),
        g.entity_relations.end());

    number_events(a);
    g.activities = std::move(a.events);
    for (auto& [aid, parts] : a.parts) {
        const std::size_t part_count = parts.size();
        g.activities.push_back(join_parts(std::move(parts)));
        if (!g.activities.back().has_main) g.stats.orphan_chunks += part_count;
    }
    std::sort(g.activities.begin(), g.activities.end(), comes_before);
    dstd::HashSet<dstd::StringView> referenced;
    for (const auto& r : g.entity_relations) {
        referenced.insert(r.subject);
        referenced.insert(r.object);
    }
    for (const auto& act : g.activities) {
        if ((act.nused >= 0 &&
             static_cast<std::size_t>(act.nused) != act.used.size()) ||
            (act.ngen >= 0 &&
             static_cast<std::size_t>(act.ngen) != act.generated.size()))
            ++g.stats.truncated_activities;
        for (const auto* ids :
             {&act.used, &act.generated, &act.invalidated, &act.updated})
            for (const auto& h : *ids) referenced.insert(h);
    }
    for (const auto& [h, e] : a.entities)
        if (!referenced.count(h)) ++g.stats.isolated_entities;
    for (auto h : referenced)
        if (!a.entities.count(h)) ++g.stats.dangling_hashes;

    g.entities.reserve(a.entities.size());
    for (auto& [h, e] : a.entities) {
        std::sort(e.pids.begin(), e.pids.end());
        g.entities.push_back(std::move(e));
    }
    std::sort(g.entities.begin(), g.entities.end(),
              [](const auto& x, const auto& y) {
                  return std::tie(x.type, x.id, x.hash) <
                         std::tie(y.type, y.id, y.hash);
              });
    return g;
}

void str_array(json::Writer& w, dstd::StringView key,
               dstd::Span<const dstd::String> v) {
    w.key(key);
    w.begin_array();
    for (const auto& s : v) w.value(s);
    w.end_array();
}

void members(json::Writer&) {}

template <class V, class... Rest>
void members(json::Writer& w, dstd::StringView key, const V& v,
             const Rest&... rest) {
    w.member(key, v);
    members(w, rest...);
}

// ---------------------------------------------------------------------------
// I/O attribution: POSIX/STDIO calls -> the provenance activity running in the
// same process at that time.

struct Span {
    std::uint64_t begin = 0, end = 0;
    dstd::String aid;
    // The nearest span before this one that ends later, or NO_SPAN.
    std::size_t outer = 0;
};
constexpr std::size_t NO_SPAN = static_cast<std::size_t>(-1);
using SpanIndex = dstd::HashMap<std::int64_t, dstd::Vector<Span>>;

SpanIndex index_spans(dstd::Span<const ProvenanceActivity> acts) {
    SpanIndex idx;
    for (const auto& a : acts) {
        if (!a.has_main) continue;
        idx[a.pid].push_back(Span{a.ts, a.ts + a.dur, a.aid});
    }
    for (auto& [pid, v] : idx) {
        // Of two that start together, the shorter one is the inner one.
        std::sort(v.begin(), v.end(), [](const Span& x, const Span& y) {
            return std::tie(x.begin, y.end, x.aid) <
                   std::tie(y.begin, x.end, y.aid);
        });
        for (std::size_t i = 0; i < v.size(); ++i) {
            std::size_t before = i == 0 ? NO_SPAN : i - 1;
            while (before != NO_SPAN && v[before].end <= v[i].end)
                before = v[before].outer;
            v[i].outer = before;
        }
    }
    return idx;
}

// Innermost span containing ts: the latest-starting span that still covers it
// (provenance activities nest, e.g. relax inside run_inference).
const Span* find_span(const SpanIndex& idx, std::int64_t pid,
                      std::uint64_t ts) {
    auto it = idx.find(pid);
    if (it == idx.end()) return nullptr;
    const auto& v = it->second;
    const auto ub = std::upper_bound(
        v.begin(), v.end(), ts,
        [](std::uint64_t t, const Span& s) { return t < s.begin; });
    std::size_t at = ub == v.begin()
                         ? NO_SPAN
                         : static_cast<std::size_t>(ub - v.begin()) - 1;
    // Every span between one that ended and its outer one ended too.
    while (at != NO_SPAN && v[at].end < ts) at = v[at].outer;
    return at == NO_SPAN ? nullptr : &v[at];
}

struct IoAgg {
    std::uint64_t calls = 0, bytes = 0;
};

struct FileText {
    dstd::String text;
    // A relative text ("." or "out/x") names a file per process, so this keeps
    // the processes that recorded it.
    dstd::Vector<std::int64_t> pids;
};

struct StartRecord {
    std::int64_t ts = 0;
    dstd::String cwd_hash;
    bool operator<(const StartRecord& o) const {
        return std::tie(ts, cwd_hash) < std::tie(o.ts, o.cwd_hash);
    }
};

struct IoAcc {
    // key: aid \x1f fhash \x1f op
    dstd::HashMap<dstd::String, IoAgg> agg;
    dstd::HashMap<dstd::String, FileText> fh;         // file hash -> path
    dstd::HashMap<dstd::String, dstd::String> sh;     // string hash -> text
    dstd::HashMap<std::int64_t, StartRecord> starts;  // pid -> first start
    std::uint64_t events = 0, attributed = 0;
};

void add_start(IoAcc& a, std::int64_t pid, StartRecord&& start) {
    auto [it, fresh] = a.starts.try_emplace(pid);
    if (fresh || start < it->second) it->second = std::move(start);
}

void add_io(IoAcc& a, dstd::StringView aid, dstd::StringView fhash,
            dstd::StringView op, std::uint64_t bytes) {
    dstd::String key;
    key.reserve(aid.size() + fhash.size() + op.size() + 2);
    key.append(aid).push_back('\x1f');
    key.append(fhash).push_back('\x1f');
    key.append(op);
    auto& g = a.agg[key];
    ++g.calls;
    g.bytes += bytes;
}

void ingest_io(IoAcc& a, const SpanIndex& spans, dstd::StringView line) {
    simdjson::dom::object root;
    simdjson::dom::object args;
    if (!parse_record(line, root, args)) return;
    auto name = str_field(root, "name");
    // FH (file) and SH (string) hash records: args.name = text, .value = hash.
    if (name == "FH" || name == "SH") {
        auto text = str_field(args, "name");
        auto hash = str_field(args, "value");
        if (text.empty() || hash.empty()) return;
        if (name == "SH") {
            a.sh.emplace(dstd::String(hash), dstd::String(text));
            return;
        }
        auto& file = a.fh[dstd::String(hash)];
        file.text = text;
        if (text.front() != '/') add_pid(file.pids, int_field(root, "pid", 0));
        return;
    }
    if (name == "start") {  // process start record: args.cwd is a hash
        auto cwd = str_field(args, "cwd");
        if (!cwd.empty())
            add_start(a, int_field(root, "pid", 0),
                      {int_field(root, "ts", 0), dstd::String(cwd)});
        return;
    }
    auto cat = str_field(root, "cat");
    if (cat != "POSIX" && cat != "STDIO") return;
    ++a.events;
    auto fhash = str_field(args, "fhash");
    if (fhash.empty()) return;
    const Span* sp =
        find_span(spans, int_field(root, "pid", 0),
                  static_cast<std::uint64_t>(int_field(root, "ts", 0)));
    if (sp == nullptr) return;
    ++a.attributed;
    if (name == "rename" || name == "renameat" || name == "renameat2") {
        add_io(a, sp->aid, fhash, "delete", 0);
        auto np = str_field(args, "newpath_hash");
        if (!np.empty()) add_io(a, sp->aid, np, "write", 0);
        return;
    }
    const auto number = [&](dstd::StringView key) {
        const auto v = args[key];
        return v.error() ? dstd::nullopt : json::json_integer(v.value_unsafe());
    };
    using trace::internal::IoCall;
    const IoCall call =
        trace::internal::io_call_of(name).value_or(IoCall{"meta"});
    add_io(a, sp->aid, fhash, call.op,
           call.bytes_moved({.ret = number("ret"),
                             .size = number("size"),
                             .ret_len = number("ret_len"),
                             .str_len = number("str_len")}));
}

IoAcc merge_io(IoAcc&& x, IoAcc&& y) {
    for (auto& [k, g] : y.agg) {
        auto& t = x.agg[k];
        t.calls += g.calls;
        t.bytes += g.bytes;
    }
    for (auto& [h, f] : y.fh) {
        auto [it, fresh] = x.fh.try_emplace(h);
        if (fresh) {
            it->second = std::move(f);
        } else {
            for (auto pid : f.pids) add_pid(it->second.pids, pid);
        }
    }
    for (auto& [h, p] : y.sh) x.sh.emplace(h, std::move(p));
    for (auto& [pid, s] : y.starts) add_start(x, pid, std::move(s));
    x.events += y.events;
    x.attributed += y.attributed;
    return std::move(x);
}

// Interpreter/system noise that is never a science entity.
bool excluded(dstd::StringView p) {
    if (p.empty() || p.front() != '/')
        return true;  // relative ("."), unresolved
    for (auto suf : {".py", ".pyc", ".pyi", ".so", ".pth", ".typed"})
        if (p.ends_with(suf)) return true;
    // Runtime caches and JIT scratch: ROCm comgr kernel compiles, Triton/DaCe
    // build dirs, XDG/OpenMM caches.
    for (auto sub : {"/site-packages/", "/dist-packages/", "/__pycache__/",
                     ".so.", "/lib/python", "/.cache/", "/comgr-", "/cache/",
                     "/triton/", "/dace/", "openmm.cache", "/cppattn_cache"})
        if (p.find(sub) != dstd::StringView::npos) return true;
    if (p.starts_with("/dev/shm/")) return false;
    for (auto pre :
         {"/proc/", "/sys/", "/dev/", "/etc/", "/usr/lib", "/usr/share/",
          "/lib/", "/lib64/", "/opt/rocm", "/opt/cray/", "/collab/usr/"})
        if (p.starts_with(pre)) return true;
    return p == "/dev/null" || p.empty();
}

// The absolute path that a uri names, "" for a uri of another kind.
dstd::StringView uri_path(dstd::StringView uri) {
    constexpr dstd::StringView FILE_SCHEME = "file://";
    if (uri.starts_with(FILE_SCHEME)) {
        const auto path = uri.find('/', FILE_SCHEME.size());
        return path == dstd::StringView::npos ? dstd::StringView{}
                                              : uri.substr(path);
    }
    return uri.starts_with('/') ? uri : dstd::StringView{};
}

dstd::Vector<ProvenanceMount> host_mount_table(
    dstd::Span<const dstd::String> extra) {
    dstd::Vector<ProvenanceMount> t;
    for (const auto& m : extra) {
        dstd::String p = m;
        while (p.size() > 1 && p.back() == '/') p.pop_back();
        if (!p.empty()) t.push_back({p, "user"});
    }
    static const dstd::HashSet<dstd::String> pseudo = {
        "proc",        "sysfs",      "cgroup",    "cgroup2",  "devpts",
        "securityfs",  "debugfs",    "tracefs",   "configfs", "pstore",
        "bpf",         "mqueue",     "hugetlbfs", "autofs",   "fusectl",
        "binfmt_misc", "rpc_pipefs", "devtmpfs",  "efivarfs", "rootfs"};
    const auto mounts = dstd::fs::read_file("/proc/self/mounts");
    if (!mounts) return t;
    dstd::StringView rest = *mounts;
    while (!rest.empty()) {
        const std::size_t eol = rest.find('\n');
        dstd::StringView line = rest.substr(0, eol);
        rest = eol == dstd::StringView::npos ? dstd::StringView{}
                                             : rest.substr(eol + 1);
        dstd::StringView fields[3];
        std::size_t nfields = 0;
        while (nfields < 3) {
            const std::size_t start = line.find_first_not_of(" \t");
            if (start == dstd::StringView::npos) break;
            line.remove_prefix(start);
            const std::size_t end = line.find_first_of(" \t");
            fields[nfields++] = line.substr(0, end);
            line = end == dstd::StringView::npos ? dstd::StringView{}
                                                 : line.substr(end);
        }
        if (nfields < 3) continue;
        const dstd::StringView mnt = fields[1];
        const dstd::String fstype(fields[2]);
        if (mnt == "/" || pseudo.count(fstype)) continue;
        dstd::String un;  // /proc/mounts escapes spaces as \040
        for (std::size_t i = 0; i < mnt.size(); ++i) {
            if (mnt[i] == '\\' && i + 3 < mnt.size() &&
                mnt.substr(i + 1, 3).find_first_not_of("01234567") ==
                    dstd::StringView::npos) {
                int code = 0;
                for (std::size_t k = 1; k <= 3; ++k)
                    code = code * 8 + (mnt[i + k] - '0');
                un.push_back(static_cast<char>(code));
                i += 3;
            } else {
                un.push_back(mnt[i]);
            }
        }
        t.push_back({un, fstype});
    }
    return t;
}

// Split `path` into (mount point, path relative to it) using `table`
// (longest prefix wins), then the Rabbit rule (/mnt/nnf/<id>), then the
// first two path components.
dstd::Pair<dstd::String, dstd::String> split_mount(
    dstd::StringView path, dstd::Span<const ProvenanceMount> table) {
    const ProvenanceMount* best = nullptr;
    for (const auto& m : table) {
        if (m.path.size() <= 1) continue;
        if (path == m.path ||
            (path.starts_with(m.path) && path[m.path.size()] == '/')) {
            if (!best || m.path.size() > best->path.size()) best = &m;
        }
    }
    auto rel_of = [&](std::size_t n) {
        return n + 1 >= path.size() ? dstd::String(".")
                                    : dstd::String(path.substr(n + 1));
    };
    if (best) return {best->path, rel_of(best->path.size())};
    // Rabbit (NNF) staging mounts are per-job and absent on the serving host.
    if (path.starts_with("/mnt/nnf/")) {
        auto e = path.find('/', 9);
        dstd::String m(e == dstd::StringView::npos ? path : path.substr(0, e));
        return {m, rel_of(m.size())};
    }
    // Fallback: first two components (/p/lustre5, /usr/WS2, /tmp/x).
    std::size_t n = 0;
    for (int k = 0; k < 2; ++k) {
        auto e = path.find('/', n + 1);
        if (e == dstd::StringView::npos) return {dstd::String(path), "."};
        n = e;
    }
    return {dstd::String(path.substr(0, n)), rel_of(n)};
}

}  // namespace

dstd::String ProvenanceGraph::to_json() const {
    dstd::String out;
    json::Writer w(out);
    w.begin_object();
    const auto section = [&](dstd::StringView key, const auto& items,
                             auto&& write) {
        w.key(key);
        w.begin_array();
        for (const auto& item : items) {
            w.begin_object();
            write(item);
            w.end_object();
        }
        w.end_array();
    };
    section("entities", entities, [&](const auto& e) {
        members(w, "hash", e.hash, "type", e.type, "id", e.id, "store", e.store,
                "uri", e.uri);
        w.key("pids");
        w.begin_array();
        for (const auto pid : e.pids) w.value(pid);
        w.end_array();
    });
    section("entity_relations", entity_relations, [&](const auto& r) {
        members(w, "relation", r.relation, "subject", r.subject, "object",
                r.object);
    });
    section("types", types, [&](const auto& t) {
        members(w, "name", t.name, "role", t.role, "description",
                t.description);
    });
    section("activities", activities, [&](const auto& a) {
        members(w, "aid", a.aid, "name", a.name, "activity", a.activity, "pid",
                a.pid, "ts", a.ts, "dur", a.dur);
        str_array(w, "used", a.used);
        str_array(w, "generated", a.generated);
        str_array(w, "invalidated", a.invalidated);
        str_array(w, "updated", a.updated);
        w.member("cat", a.cat);
    });
    section("files", files, [&](const auto& f) {
        members(w, "fhash", f.fhash, "path", f.path, "mount", f.mount, "rel",
                f.rel);
    });
    section("mounts", mounts, [&](const auto& m) {
        members(w, "path", m.path, "fstype", m.fstype);
    });
    section("accesses", accesses, [&](const auto& x) {
        members(w, "aid", x.aid, "fhash", x.fhash, "path", x.path, "op", x.op,
                "calls", x.calls, "bytes", x.bytes);
    });
    section("entity_files", entity_files, [&](const auto& e) {
        members(w, "entity", e.entity, "fhash", e.fhash, "path", e.path);
    });
    w.key("stats");
    w.begin_object();
    members(w, "entities", entities.size(), "activities", activities.size(),
            "entity_records", stats.entity_records, "prov_events",
            stats.prov_events, "cont_events", stats.cont_events,
            "dangling_hashes", stats.dangling_hashes, "isolated_entities",
            stats.isolated_entities, "truncated_activities",
            stats.truncated_activities, "orphan_chunks", stats.orphan_chunks,
            "files", files.size(), "mounts", mounts.size(), "io_events",
            stats.io_events, "io_attributed", stats.io_attributed,
            "files_excluded", stats.files_excluded);
    w.end_object();
    w.end_object();
    return out;
}

duql::Query constant_query(dstd::StringView text) {
    auto query = duql::Query::from_string(text);
    if (!query)
        dstd::fatal("provenance: a constant query does not parse", text);
    return std::move(*query);
}

coro::CoroTask<dstd::Result<ProvenanceGraph>> extract_provenance_graph(
    const trace::views::View& view, std::size_t slot_count,
    ProvenanceOptions options) {
    if (slot_count == 0) slot_count = 1;
    // Relations may sit on events of any category (the entity API attaches
    // them to whatever event the app relates), so scan everything and let a
    // byte-level prefilter skip lines that cannot hold provenance.
    trace::views::View v = view.phase(trace::views::Phase::Any);
    auto scanned = co_await v.map_batches<Acc>(
        [](Acc& a, dstd::Span<const dstd::StringView> events) {
            for (auto ev : events)
                if (maybe_provenance(ev)) ingest(a, ev);
        },
        [](Acc&& x, Acc&& y) { return merge(std::move(x), std::move(y)); },
        slot_count, 0);
    if (!scanned) co_return scanned.error();
    ProvenanceGraph g = finish(std::move(scanned->value));
    if (!options.include_io || (g.activities.empty() && g.entities.empty()))
        co_return g;

    // Second pass: POSIX/STDIO calls inside provenance activities, and the
    // file records that the entities name.
    const SpanIndex spans = index_spans(g.activities);
    duql::Query io_query = constant_query(
        "cat == \"POSIX\" or cat == \"STDIO\" or name == \"FH\" or "
        "name == \"SH\" or name == \"start\"");
    trace::views::View io =
        view.phase(trace::views::Phase::Any).filter(std::move(io_query));
    auto scanned_io = co_await io.map_batches<IoAcc>(
        [&spans](IoAcc& a, dstd::Span<const dstd::StringView> events) {
            for (auto ev : events) ingest_io(a, spans, ev);
        },
        [](IoAcc&& x, IoAcc&& y) {
            return merge_io(std::move(x), std::move(y));
        },
        slot_count, 0);
    if (!scanned_io) co_return scanned_io.error();
    IoAcc& io_acc = scanned_io->value;
    g.stats.io_events = io_acc.events;
    g.stats.io_attributed = io_acc.attributed;

    auto keep = [&](dstd::StringView path) {
        return options.include_all_files || !excluded(path);
    };
    dstd::HashMap<dstd::String, std::int64_t> pid_of;  // aid -> pid
    for (const auto& a : g.activities) pid_of[a.aid] = a.pid;
    // The absolute path of a file record as `pid` sees it, "" when it cannot be
    // told. A relative one starts at the process cwd.
    auto resolve = [&](const FileText& file, std::int64_t pid) -> dstd::String {
        if (file.text.front() == '/') return file.text;
        auto start = io_acc.starts.find(pid);
        if (start == io_acc.starts.end()) return {};
        const dstd::String& hash = start->second.cwd_hash;
        dstd::StringView cwd;
        if (auto it = io_acc.fh.find(hash); it != io_acc.fh.end())
            cwd = it->second.text;
        else if (auto text = io_acc.sh.find(hash); text != io_acc.sh.end())
            cwd = text->second;
        if (!cwd.starts_with('/')) return {};
        // Traces come from Unix, also when we read them on another system.
        return dstd::String(dstd::normalize(dstd::fmt<"{}/{}">(cwd, file.text),
                                            dstd::PathStyle::Posix)
                                .str());
    };
    dstd::Map<dstd::String, ProvenanceFile> files;  // by abs path
    dstd::HashSet<dstd::String> dropped;
    // A file can have a hash per spelling of its path. The smallest one names
    // it.
    auto add_file = [&](dstd::StringView fhash, dstd::StringView path) -> bool {
        if (path.empty()) return false;
        if (auto it = files.find(path); it != files.end()) {
            if (fhash < it->second.fhash) it->second.fhash = fhash;
            return true;
        }
        if (!keep(path)) {
            dropped.insert(dstd::String(path));
            return false;
        }
        files.emplace(
            dstd::String(path),
            ProvenanceFile{dstd::String(fhash), dstd::String(path), "", ""});
        return true;
    };
    dstd::Map<dstd::String, dstd::String> recorded;  // abs path -> fhash
    const auto add_recorded = [&](dstd::String path, dstd::StringView fhash) {
        if (path.empty()) return;
        auto [it, fresh] = recorded.try_emplace(std::move(path), fhash);
        if (!fresh && fhash < it->second) it->second = fhash;
    };
    for (auto& [key, agg] : io_acc.agg) {
        auto p1 = key.find('\x1f');
        auto p2 = key.find('\x1f', p1 + 1);
        dstd::String aid = key.substr(0, p1);
        dstd::String fhash = key.substr(p1 + 1, p2 - p1 - 1);
        auto record = io_acc.fh.find(fhash);
        if (record == io_acc.fh.end()) continue;
        dstd::String path = resolve(record->second, pid_of[aid]);
        // A process can use the record that another process wrote.
        add_recorded(path, fhash);
        if (!add_file(fhash, path)) continue;
        g.accesses.push_back(
            ProvenanceAccess{std::move(aid), std::move(fhash), std::move(path),
                             key.substr(p2 + 1), agg.calls, agg.bytes});
    }
    // Entity <-> file: the uri names the file, or prefixes it (a DB prefix
    // like pdb70 -> pdb70_a3m.ffdata, or a directory).
    for (const auto& [fhash, file] : io_acc.fh) {
        if (file.pids.empty()) add_recorded(file.text, fhash);
        for (auto pid : file.pids) add_recorded(resolve(file, pid), fhash);
    }
    for (const auto& e : g.entities) {
        const dstd::StringView uri = uri_path(e.uri);
        if (uri.size() < 2) continue;
        for (auto it = recorded.lower_bound(uri);
             it != recorded.end() && it->first.starts_with(uri); ++it) {
            const dstd::String& path = it->first;
            const bool match = path.size() == uri.size() || uri.back() == '/' ||
                               dstd::StringView("/_.").find(path[uri.size()]) !=
                                   dstd::StringView::npos;
            if (match && add_file(it->second, path))
                g.entity_files.push_back(
                    ProvenanceEntityFile{e.hash, it->second, path});
        }
    }
    for (auto& a : g.accesses) a.fhash = files.find(a.path)->second.fhash;
    for (auto& e : g.entity_files) e.fhash = files.find(e.path)->second.fhash;
    g.stats.files_excluded = dropped.size();

    auto table = host_mount_table(options.mounts);
    dstd::HashMap<dstd::String, dstd::String> mount_type;
    for (auto& [fpath, f] : files) {
        auto [m, rel] = split_mount(f.path, table);
        f.mount = m;
        f.rel = rel;
        if (!mount_type.count(m)) {
            dstd::String t = "unknown";
            for (const auto& mt : table)
                if (mt.path == m) t = mt.fstype;
            if (t == "unknown" && m.starts_with("/mnt/nnf/")) t = "rabbit";
            mount_type[m] = t;
        }
        g.files.push_back(std::move(f));
    }
    for (auto& [m, t] : mount_type) g.mounts.push_back(ProvenanceMount{m, t});
    const auto by_path = [](const auto& x, const auto& y) {
        return x.path < y.path;
    };
    std::sort(g.mounts.begin(), g.mounts.end(), by_path);
    // Two hashes of one file are one access.
    const auto access = [](const ProvenanceAccess& a) {
        return std::tie(a.aid, a.path, a.op);
    };
    std::sort(
        g.accesses.begin(), g.accesses.end(),
        [&](const auto& x, const auto& y) { return access(x) < access(y); });
    std::size_t kept = 0;
    for (std::size_t i = 0; i < g.accesses.size(); ++i) {
        if (kept > 0 && access(g.accesses[kept - 1]) == access(g.accesses[i])) {
            g.accesses[kept - 1].calls += g.accesses[i].calls;
            g.accesses[kept - 1].bytes += g.accesses[i].bytes;
        } else {
            if (kept != i) g.accesses[kept] = std::move(g.accesses[i]);
            ++kept;
        }
    }
    g.accesses.resize(kept);
    co_return g;
}

}  // namespace dftracer::utils::domains::analysis::provenance
