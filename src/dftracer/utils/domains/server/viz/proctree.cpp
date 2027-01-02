// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/handlers.h>
#include <dftracer/utils/domains/server/viz/internal.h>
#include <dftracer/utils/domains/server/viz/summary_build.h>
#include <dftracer/utils/trace/schema.h>

namespace dftracer::utils::domains::server {

using namespace dftracer::utils::trace;
using namespace dftracer::utils::trace::views;
using dftracer::utils::json::json_number;

// One process in the proctree response. `host` borrows the hostname table;
// `rank` is null when the trace carries no "PR" metadata for the pid, and
// `label` null unless the pid hashes a path schema's entity value; each key is
// then omitted.
struct ProcNode {
    EventWhole pid;
    EventWhole parent;
    std::uint64_t spawn_ts;
    std::uint64_t first_ts;
    dstd::StringView host;
    std::uint64_t bytes;
    std::uint64_t io_ops;
    double io_busy;
    const dstd::String* rank;
    const dstd::String* label;
};

template <typename BuilderType>
void tag_invoke(simdjson::serialize_tag, BuilderType& b, const ProcNode& n) {
    b.start_object();
    append_members(b, "pid", n.pid, "parent", n.parent, "spawn_ts", n.spawn_ts,
                   "first_ts", n.first_ts, "host", n.host, "bytes", n.bytes,
                   "io_ops", n.io_ops, "io_busy", n.io_busy);
    if (n.rank) {
        b.append_comma();
        b.append_key_value("rank", *n.rank);
    }
    if (n.label) {
        b.append_comma();
        b.append_key_value("label", *n.label);
    }
    b.end_object();
}

// GET /api/viz/proctree: infer the process fork hierarchy. The traces record
// the fork/clone in the parent but not the child pid, so link each process to
// the nearest preceding clone in another process (child start follows the clone
// by microseconds). Respects ?file= for per-node trees on multi-node traces.
// A path schema has one root per entity value, its host and rank from the
// source's `hosts` (name) and `ranks` (rank) row sets keyed by the entity
// field.
coro::CoroTask<HttpResponse> handle_viz_proctree(const HttpRequest& req,
                                                 const QueryParams& params,
                                                 TraceIndex& index) {
    const auto shown = index.shown_range(params);
    const std::uint64_t gmin = shown.min_timestamp_us;
    if (!shown.valid) co_return HttpResponse::ok("{\"nodes\":[]}");

    auto ts_norm_param = params.get("ts_normalize");
    bool normalize = ts_norm_param.empty() || ts_norm_param != "0";
    std::uint64_t base = normalize ? gmin : 0;

    struct Acc {
        dstd::HashMap<EventWhole, std::uint64_t> first_ts;
        // (ts, parent) of the first record with args.ppid.
        dstd::HashMap<EventWhole, dstd::Pair<std::uint64_t, EventWhole>> ppid;
        // (ts, parent_pid, child_pid): child_pid is args.ret when the fork
        // event records it (dftracer POSIX), else -1 to fall back to inference.
        dstd::Vector<dstd::Tuple<std::uint64_t, EventWhole, EventWhole>> forks;
        dstd::HashMap<EventWhole, std::uint64_t> bytes;
        // I/O operation count and busy time (us) per process, over I/O-category
        // (POSIX/STDIO/IO) events only.
        dstd::HashMap<EventWhole, std::uint64_t> io_ops;
        dstd::HashMap<EventWhole, double> io_busy;
        dstd::HashMap<EventWhole, dstd::Vector<dstd::String>> host_hashes;
        // The host of a process, which the summary resolved already.
        dstd::HashMap<EventWhole, dstd::String> host;
        // pid -> rank, from "PR" metadata (args.name == "rank").
        dstd::HashMap<EventWhole, dstd::String> rank;
        // pid -> entity value, for a path schema's text entities.
        dstd::HashMap<EventWhole, dstd::String> label;
        dftracer::utils::dstd::StringViewMap<dstd::String> hh;

        void add_time(EventWhole pid, std::uint64_t ts) {
            auto& first =
                first_ts.try_emplace(pid, VizSummary::NO_TIME).first->second;
            if (VizSummary::starts_before(ts, first)) first = ts;
        }
        // Of two records at one time, the smaller parent counts.
        void add_parent(EventWhole pid, std::uint64_t ts, EventWhole parent) {
            auto& [at, kept] =
                ppid.try_emplace(pid, VizSummary::NO_TIME, parent)
                    .first->second;
            if (VizSummary::starts_before(ts, at) ||
                (ts == at && parent < kept)) {
                at = ts;
                kept = parent;
            }
        }
    };
    std::size_t slots = std::max<std::size_t>(1, index.max_concurrent());
    dstd::Vector<Acc> accs(slots);
    const TraceFields fields(index.record_schema());
    auto on_batch = [&accs, &fields](
                        std::size_t w,
                        dstd::Span<const dstd::StringView> events) {
        Acc& acc = accs[w];
        fields.for_each_event(events, HashUse::Read, [&](const ReadEvent& ev) {
            const auto root = ev.root;
            const EventScalars& s = ev.scalars;
            if (s.phase == RecordPhase::Counter ||
                s.phase == RecordPhase::Aggregated)
                return;
            if (fields.by_path && s.has_pid && !acc.label.contains(s.pid)) {
                const auto v =
                    find_path(root["args"].value_unsafe(), fields.entity);
                if (v && v->is_string())
                    acc.label.emplace(
                        s.pid, dstd::String(v->get_string().value_unsafe()));
            }

            // HH metadata (hhash -> hostname) carries no ts.
            if (s.name == "HH" || s.name == "FH" || s.name == "SH") {
                auto a = root["args"];
                if (!a.error() && a.is_object()) {
                    dstd::String hold;
                    if (const auto hash = hash_of(root, "hhash", hold);
                        s.has_pid && !hash.empty())
                        add_host_hash(acc.host_hashes[s.pid], hash);
                    if (s.name != "HH") return;
                    auto v = a["value"];
                    auto n = a["name"];
                    if (!v.error() && v.is_string() && !n.error() &&
                        n.is_string())
                        acc.hh.emplace(
                            dstd::String(v.get_string().value_unsafe()),
                            dstd::String(n.get_string().value_unsafe()));
                }
                return;
            }
            // Metadata describes the process and is no event of it, so a time
            // in it is not used.
            if (s.name == "CM") return;
            if (s.name == "PR") {
                auto a = root["args"];
                if (!a.error() && a.is_object() && s.has_pid) {
                    auto an = a["name"];
                    auto av = a["value"];
                    if (!an.error() && an.is_string() &&
                        an.get_string().value_unsafe() == "rank" &&
                        !av.error() && av.is_string())
                        keep_least(acc.rank[s.pid],
                                   av.get_string().value_unsafe());
                }
                return;
            }
            if (!s.has_pid || !s.has_ts) return;
            const EventWhole pid = s.pid;
            const auto ts = saturate_u64(s.ts);
            acc.add_time(pid, ts);

            CallResult ret;
            simdjson::dom::object args;
            if (root["args"].get(args) == simdjson::SUCCESS) {
                if (const auto parent = parent_of(args, pid))
                    acc.add_parent(pid, ts, *parent);
                ret = call_result(args);
            }
            dstd::String hold;
            if (const auto hash = hash_of(root, "hhash", hold); !hash.empty())
                add_host_hash(acc.host_hashes[pid], hash);

            if (const IoRecord io = io_of(ev); io.counted) {
                acc.io_ops[pid] += 1;
                acc.bytes[pid] += io.bytes.read + io.bytes.write;
                if (s.has_dur) acc.io_busy[pid] += s.dur;
            }

            if (const auto child = spawned_child(s.name, ret))
                acc.forks.emplace_back(ts, pid, *child);
        });
    };

    // The per-process totals are exact and whole-trace, so the summary answers
    // this identically to a scan; only a single-file view has to scan.
    bool single_file = !params.get("file").empty();
    const VizSummary* summary = nullptr;
    if (!single_file) {
        const auto ensured = co_await ensure_viz_summary(index);
        if (!ensured) co_return HttpResponse::from_error(ensured.error());
        summary = *ensured;
    }
    if (summary != nullptr) {
        Acc& acc = accs[0];
        for (const auto& p : summary->procs) {
            if (p.first_ts != VizSummary::NO_TIME)
                acc.first_ts.emplace(p.pid, p.first_ts);
            if (p.ppid > 0) acc.add_parent(p.pid, 0, p.ppid);
            if (p.bytes != 0) acc.bytes.emplace(p.pid, p.bytes);
            if (p.io_ops != 0) acc.io_ops.emplace(p.pid, p.io_ops);
            if (p.io_busy != 0) acc.io_busy.emplace(p.pid, p.io_busy);
            if (!p.host.empty()) acc.host.emplace(p.pid, p.host);
            if (!p.rank.empty()) acc.rank.emplace(p.pid, p.rank);
            if (!p.label.empty()) acc.label.emplace(p.pid, p.label);
        }
        for (const auto& f : summary->forks)
            acc.forks.emplace_back(f.ts, f.pid, f.child);
    } else {
        auto files = select_viz_target_files(
            index, params, static_cast<double>(gmin),
            static_cast<double>(shown.max_timestamp_us));
        const auto scanned =
            co_await views::View::from_files(to_view_files(files))
                .phase(views::Phase::Any)  // host and rank metadata too
                .cancel_when([&req]() { return req.cancel_token.cancelled(); })
                .for_each_batch(on_batch, slots);
        if (!scanned) co_return HttpResponse::from_error(scanned.error());
    }

    Acc all;
    auto& first_ts = all.first_ts;
    using Fork = dstd::Pair<std::uint64_t, EventWhole>;  // (ts, pid)
    // The forks that returned a pid, by that pid. It can come again.
    dstd::HashMap<EventWhole, dstd::Vector<Fork>> forks_of;
    dstd::Vector<Fork> inf_forks;
    for (auto& a : accs) {
        for (const auto& [pid, ts] : a.first_ts) all.add_time(pid, ts);
        for (const auto& [pid, known] : a.ppid)
            all.add_parent(pid, known.first, known.second);
        // Explicit edges from the fork event's args.ret (child pid + spawn ts).
        for (auto& [ts, ppid, child] : a.forks) {
            // No process makes itself, so such a record tells nothing.
            if (child == ppid) continue;
            auto& to = child > 0 ? forks_of[child] : inf_forks;
            to.emplace_back(ts, ppid);
        }
    }
    std::sort(inf_forks.begin(), inf_forks.end());

    // Merge the hosts and the I/O of each process.
    dftracer::utils::dstd::StringViewMap<dstd::String> hh;
    dstd::HashMap<EventWhole, dstd::Vector<dstd::String>> host_hashes;
    dstd::HashMap<EventWhole, dstd::String> hosts;
    dstd::HashMap<EventWhole, std::uint64_t> bytes;
    dstd::HashMap<EventWhole, std::uint64_t> io_ops;
    dstd::HashMap<EventWhole, double> io_busy;
    dstd::HashMap<EventWhole, dstd::String> rank;
    dstd::HashMap<EventWhole, dstd::String> label;
    for (auto& a : accs) {
        for (auto& kv : a.label) label.emplace(kv.first, kv.second);
        for (auto& kv : a.hh) hh.emplace(kv.first, kv.second);
        for (auto& kv : a.host) hosts.emplace(kv.first, kv.second);
        for (auto& kv : a.host_hashes)
            for (const auto& hash : kv.second)
                add_host_hash(host_hashes[kv.first], hash);
        for (auto& kv : a.bytes) bytes[kv.first] += kv.second;
        for (auto& kv : a.io_ops) io_ops[kv.first] += kv.second;
        for (auto& kv : a.io_busy) io_busy[kv.first] += kv.second;
        for (auto& kv : a.rank) keep_least(rank[kv.first], kv.second);
    }
    for (const auto& [pid, hashes] : host_hashes)
        hosts.emplace(pid, host_of(hashes, hh));

    dstd::Vector<dstd::Pair<std::uint64_t, EventWhole>>
        procs;  // (first_ts, pid)
    procs.reserve(first_ts.size());
    for (auto& kv : first_ts) procs.emplace_back(kv.second, kv.first);
    std::sort(procs.begin(), procs.end());

    // Time-inference fallback (traces without args.ret/ppid): link a process to
    // the nearest preceding clone in another process.
    dstd::Vector<bool> used(inf_forks.size(), false);
    dstd::Vector<ProcNode> nodes;
    nodes.reserve(procs.size());
    dstd::Vector<dstd::String> path_hosts;
    path_hosts.reserve(procs.size());
    auto entity_key = [&label](EventWhole pid) {
        auto it = label.find(pid);
        return it != label.end() ? it->second : pid.text();
    };
    if (fields.by_path && !fields.entity_name.empty())
        for (const auto& [fts, pid] : procs)
            if (auto r = index.resolve("ranks", fields.entity_name, "rank",
                                       entity_key(pid));
                !r.empty())
                rank.insert_or_assign(pid, std::move(r));
    const double proc_dur_us =
        dftracer::utils::trace::time_metric_us_scale(index.time_metric());
    // A time of 0 can precede the first nonzero time.
    const auto rel = [base](std::uint64_t t) {
        return t > base ? t - base : 0;
    };
    for (auto& [fts, pid] : procs) {
        EventWhole parent = NO_ID;
        std::uint64_t spawn_ts = 0;
        // The last fork before the process started made it. A later one made
        // another process with the same pid.
        const Fork* made = nullptr;
        if (auto it = forks_of.find(pid); it != forks_of.end())
            for (const Fork& fork : it->second)
                if (fork.first <= fts && (made == nullptr || *made < fork))
                    made = &fork;
        if (made != nullptr) {
            parent = made->second;
            spawn_ts = rel(made->first);
        } else if (auto known = all.ppid.find(pid); known != all.ppid.end()) {
            parent = known->second.second;
        } else {
            auto hi = std::upper_bound(
                inf_forks.begin(), inf_forks.end(),
                dstd::Pair<std::uint64_t, EventWhole>{
                    fts, std::numeric_limits<std::uint64_t>::max()});
            for (auto it = hi; it != inf_forks.begin();) {
                --it;
                auto idx = static_cast<std::size_t>(it - inf_forks.begin());
                if (!used[idx] && it->second != pid) {
                    used[idx] = true;
                    parent = it->second;
                    spawn_ts = rel(it->first);
                    break;
                }
            }
        }
        dstd::StringView host;
        if (const auto it = hosts.find(pid); it != hosts.end())
            host = it->second;
        auto bp = bytes.find(pid);
        auto op = io_ops.find(pid);
        auto ib = io_busy.find(pid);
        auto lb = label.find(pid);
        if (fields.by_path && !fields.entity_name.empty())
            host = path_hosts.emplace_back(index.resolve(
                "hosts", fields.entity_name, "name", entity_key(pid)));
        auto rk = rank.find(pid);
        nodes.push_back(
            {pid, parent, index.native_to_us(spawn_ts),
             index.native_to_us(rel(fts)), host,
             bp != bytes.end() ? bp->second : 0,
             op != io_ops.end() ? op->second : 0,
             (ib != io_busy.end() ? ib->second : 0.0) * proc_dur_us,
             rk != rank.end() && !rk->second.empty() ? &rk->second : nullptr,
             lb != label.end() ? &lb->second : nullptr});
    }

    auto& sb = scratch_json_builder();
    sb.start_object();
    sb.append_key_value("nodes", nodes);
    sb.end_object();
    co_return HttpResponse::from_body(json_string(sb));
}

}  // namespace dftracer::utils::domains::server
