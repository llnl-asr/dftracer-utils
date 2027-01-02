// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/common/sharded_mutex.h>
#include <dftracer/utils/common/symbolize.h>
#include <dftracer/utils/coro/hooks.h>
#include <dftracer/utils/coro/monitor.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fork.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/dstd/singleton.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <tuple>
#include <utility>

namespace dftracer::utils::coro::detail {

namespace {

enum class Mode { Off, Summary, Tree, Trace, Deep };

using Clock = std::chrono::steady_clock;

constexpr std::size_t CSV_BUFFER_BYTES = 64 * 1024;

// A coroutine that the monitor follows. The frame address can come again, so
// the id tells whether it is still that one.
struct Tracked {
    long long id = -1;
    const void* frame = nullptr;
};

// One turn of a thread between two resumes. A coroutine that ends in another
// one than it began in has waited.
struct Turn {
    const void* thread = nullptr;
    std::uint64_t count = 0;
    bool operator==(const Turn&) const = default;
};

// A coroutine still running, tracked by frame address. Zero strings on the hot
// path: only the resume-function pointer is kept, symbolized later at render.
struct Live {
    long long id;
    Tracked parent;
    const void* resume_fn;
    Clock::time_point start;
    CoroutineOrigin kind;
    int spawn_tid;  // worker that first registered it
    Turn begin;
    // A queue has seen it.
    bool queued;
    // False for a co_await'd task that no queue has seen and that has no
    // reported child. When it ends like that and never waited, only deep mode
    // reports it.
    bool reported;
    // The coroutine whose co_await runs it. Another than the parent can read a
    // generator.
    Tracked awaiter;
    // A co_await runs it, and await_end comes.
    bool awaited;
    // A generator that waited in an earlier read.
    bool waited;
    // It ended, and stays until await_end names its awaiter as current.
    bool ended;
};

// A finished coroutine, kept for the end-of-run report.
struct Done {
    long long id;
    long long parent;
    const void* resume_fn;
    long long wall_us;
    CoroutineOrigin kind;
    int spawn_tid;   // worker that registered it
    int finish_tid;  // worker of the final resume (-1 if not seen to end)
};

// Per-shard state: the live coroutine set plus the finished records collected
// for the end-of-run report. Both live under one shard lock, so a completion
// (erase live + append done) takes a single lock, not two.
using LiveMap = dstd::HashMap<const void*, Live, dstd::PtrHash>;

// The name of each resume function that was looked up.
using NameMap = dstd::HashMap<const void*, dstd::String, dstd::PtrHash>;

// The report frees both parts. The map is made on first use, because an empty
// table already holds a bucket and the registry is never destroyed.
struct ShardData {
    dstd::UniquePtr<LiveMap> live;
    dstd::Vector<Done> done;
    // Set by the report. Workers of a runtime that nothing shut down go on.
    bool closed = false;
};

struct Registry {
    common::ShardedMutex<ShardData, 64> shards;
    std::atomic<long long> next_id{0};
    Mode mode = Mode::Off;
    bool writes_rows = false;  // a line or a CSV row for each coroutine
    std::mutex rows_mutex;     // guards names and what follows for the CSV
    // Null when no rows are written and after the report.
    dstd::UniquePtr<NameMap> names;
    // No FILE, whose buffer and lock a forked child would meet at its exit.
    dstd::File csv;
    dstd::String csv_text;  // rows to write
    // The write that failed, after which none follows.
    dstd::Optional<dstd::Error> csv_error;
    std::uint64_t min_us = 0;  // hide coroutines shorter than this
    // Coroutines in a `done` list whose row a worker has yet to write. Raised
    // under the shard lock, so the report sees each one that it collects.
    std::atomic<std::size_t> rows_due{0};
};

Registry& registry() { return dstd::Singleton<Registry>::get(); }

CoroutineHooks g_hooks;

// This process installed the monitor and writes its report.
std::atomic<bool> g_watches{false};
// The environment was read. A child of a fork before that reads it itself.
std::atomic<bool> g_started{false};

// Held while the monitor starts, while it closes the CSV and by a fork, so no
// child meets one of them half done. Taken before rows_mutex.
std::mutex g_fork_gate;
// The file of the registry, guarded by g_fork_gate.
dstd::NativeHandle g_csv = dstd::INVALID_HANDLE;

DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void lock_for_fork() noexcept {
    g_fork_gate.lock();
}
DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void unlock_after_fork() noexcept {
    g_fork_gate.unlock();
}

// The report belongs to the parent. Threads that the child does not have can
// hold each lock of the registry, so nothing reads it here or later.
DFTRACER_UTILS_NO_THREAD_SAFETY_ANALYSIS void stop_in_child() noexcept {
    if (g_watches.exchange(false, std::memory_order_relaxed) &&
        coroutine_hooks() == &g_hooks)
        set_coroutine_hooks(nullptr);
    (void)dstd::File::from_native_handle(
        std::exchange(g_csv, dstd::INVALID_HANDLE));
    g_fork_gate.unlock();
}

// At load, so no fork meets a half-made registration.
[[maybe_unused]] const bool FORK_HANDLER_REGISTERED =
    (install_monitor_fork_hooks(), true);

std::size_t shard_key(const void* handle) { return dstd::PtrHash{}(handle); }

// The coroutine that runs on this thread, so work it enqueues or awaits
// attributes as a child.
thread_local Tracked t_current;

thread_local std::uint64_t t_turns = 0;  // the last turn that began
thread_local std::uint64_t t_turn = 0;   // the turn that runs

Turn this_turn() { return {&t_turns, t_turn}; }

// What each slice and each co_await that runs on this thread interrupted.
struct Interrupted {
    Tracked current;
    std::uint64_t turn;
};
thread_local dstd::Vector<Interrupted> t_interrupted;

void interrupt() { t_interrupted.push_back({t_current, t_turn}); }

void go_back() {
    // The hooks came while a slice ran.
    if (t_interrupted.empty()) return;
    t_current = t_interrupted.back().current;
    t_turn = t_interrupted.back().turn;
    t_interrupted.pop_back();
}

Mode parse_mode() {
    const auto v = common::Env::get<dstd::StringView>("DFTRACER_UTILS_MONITOR");
    const auto file =
        common::Env::get<dstd::StringView>("DFTRACER_UTILS_MONITOR_FILE");
    if (!v.has_value() && !file.has_value()) return Mode::Off;
    if (v.has_value()) {
        if (*v == "tree") return Mode::Tree;
        if (*v == "deep") return Mode::Deep;
        if (*v == "trace") return Mode::Trace;
        if ((*v == "0" || *v == "false") && !file.has_value()) return Mode::Off;
    }
    return Mode::Summary;
}

// Resolve each resume_fn once; many coroutine instances share one function.
dstd::String label(const void* fn, NameMap& cache) {
    auto it = cache.find(fn);
    if (it != cache.end()) return it->second;
    return cache.emplace(fn, common::symbolize_function(fn)).first->second;
}

const char* kind_str(CoroutineOrigin k) {
    switch (k) {
        case CoroutineOrigin::Task:
            return "task";
        case CoroutineOrigin::Spawn:
            return "spawn";
        case CoroutineOrigin::Io:
            return "io";
        case CoroutineOrigin::Await:
            return "sync";
    }
    return "?";
}

// "@t3" if the coroutine stayed on one worker, "@t3>t7" if it was registered on
// 3 but finished on 7 (work stealing / migration). Empty if no worker known.
dstd::String thread_str(int spawn_tid, int finish_tid) {
    if (spawn_tid < 0 && finish_tid < 0) return "";
    if (spawn_tid >= 0 && finish_tid >= 0 && spawn_tid != finish_tid) {
        return dstd::fmt<" @t{}>t{}">(spawn_tid, finish_tid);
    }
    return dstd::fmt<" @t{}">(finish_tid >= 0 ? finish_tid : spawn_tid);
}

void render_table(dstd::Span<const Done> recs) {
    NameMap cache;
    struct Agg {
        long long count = 0, total = 0, min = 0, max = 0;
    };
    dstd::HashMap<dstd::String, Agg> by;
    for (const Done& d : recs) {
        Agg& a = by[dstd::fmt<"[{}] {}">(kind_str(d.kind),
                                         label(d.resume_fn, cache))];
        if (a.count == 0) {
            a.min = d.wall_us;
            a.max = d.wall_us;
        }
        ++a.count;
        a.total += d.wall_us;
        a.min = std::min(a.min, d.wall_us);
        a.max = std::max(a.max, d.wall_us);
    }
    dstd::Vector<dstd::Pair<dstd::String, Agg>> rows(by.begin(), by.end());
    std::sort(rows.begin(), rows.end(), [](const auto& a, const auto& b) {
        return std::tie(b.second.total, a.first) <
               std::tie(a.second.total, b.first);
    });
    std::fprintf(stderr, "\n=== dftracer-utils monitor summary ===\n");
    std::fprintf(stderr, "%8s %12s %10s %10s %10s  %s\n", "count", "total(ms)",
                 "avg(us)", "min(us)", "max(us)", "coroutine");
    for (const auto& [name, a] : rows) {
        const double avg = a.count ? static_cast<double>(a.total) /
                                         static_cast<double>(a.count)
                                   : 0.0;
        std::fprintf(stderr, "%8lld %12.3f %10.1f %10lld %10lld  %s\n", a.count,
                     static_cast<double>(a.total) / 1000.0, avg, a.min, a.max,
                     name.c_str());
    }
}

void render_tree(dstd::Span<const Done> recs) {
    std::fprintf(stderr, "\n=== dftracer-utils monitor coroutine tree ===\n");
    NameMap cache;
    dstd::HashMap<long long, dstd::Vector<std::size_t>> children;
    dstd::HashMap<long long, std::size_t> id_to_idx;
    for (std::size_t i = 0; i < recs.size(); ++i) {
        children[recs[i].parent].push_back(i);
        id_to_idx[recs[i].id] = i;
    }
    // A task that starts its own successor makes a chain with no bound, so the
    // walk does not recurse and the indent stops.
    constexpr int MAX_INDENT = 32;
    struct Node {
        std::size_t idx;
        int depth;
    };
    dstd::Vector<Node> pending;
    for (std::size_t i = recs.size(); i-- > 0;) {
        const bool is_root = recs[i].parent < 0 ||
                             id_to_idx.find(recs[i].parent) == id_to_idx.end();
        if (is_root) pending.push_back({i, 0});
    }
    while (!pending.empty()) {
        const auto [idx, depth] = pending.back();
        pending.pop_back();
        const Done& d = recs[idx];
        std::fprintf(stderr, "%*s", std::min(depth, MAX_INDENT) * 2, "");
        if (depth > MAX_INDENT) std::fprintf(stderr, "(depth %d) ", depth);
        std::fprintf(stderr, "[%s] %s%s [%.3f ms]\n", kind_str(d.kind),
                     label(d.resume_fn, cache).c_str(),
                     thread_str(d.spawn_tid, d.finish_tid).c_str(),
                     static_cast<double>(d.wall_us) / 1000.0);
        const auto it = children.find(d.id);
        if (it == children.end()) continue;
        for (std::size_t c = it->second.size(); c-- > 0;)
            pending.push_back({it->second[c], depth + 1});
    }
}

// RFC 4180: a field with a comma, a quote or a line break is quoted.
dstd::String csv_field(dstd::String text) {
    if (text.find_first_of(",\"\r\n") == dstd::String::npos) return text;
    dstd::String quoted = "\"";
    for (const char c : text) {
        if (c == '"') quoted += '"';
        quoted += c;
    }
    quoted += '"';
    return quoted;
}

Done done_of(const Live& l, Clock::time_point now, int finish_tid) {
    return {l.id,
            l.parent.id,
            l.resume_fn,
            std::chrono::duration_cast<std::chrono::microseconds>(now - l.start)
                .count(),
            l.kind,
            l.spawn_tid,
            finish_tid};
}

bool long_enough(const Registry& r, const Done& d) {
    return static_cast<std::uint64_t>(d.wall_us) >= r.min_us;
}

// Writes the rows kept so far. The caller holds rows_mutex.
void flush_csv(Registry& r) {
    dstd::StringView text = r.csv_text;
    while (!text.empty() && !r.csv_error) {
        const auto wrote = r.csv.append(text);
        if (!wrote)
            r.csv_error = wrote.error();
        else if (*wrote == 0)
            r.csv_error = dstd::Error(dstd::Condition::Io, "wrote 0 bytes");
        else
            text.remove_prefix(*wrote);
    }
    r.csv_text.clear();
}

// Writes the CSV row of `d`, and its line in trace mode when it `ended`. The
// caller holds no lock, because the write can wait for the disk.
void write_row(Registry& r, const Done& d, bool ended) {
    dstd::String name;
    {
        const std::lock_guard<std::mutex> held(r.rows_mutex);
        if (!r.names) return;
        name = label(d.resume_fn, *r.names);
    }
    // Without the lock of stderr, which a forked child on macOS waits for.
    if (ended && r.mode == Mode::Trace)
        (void)dstd::internal::write_all(
            dstd::internal::STDERR_DESCRIPTOR,
            dstd::fmt<"[monitor] {} [{:.3f} ms]\n">(
                name, static_cast<double>(d.wall_us) / 1000.0));
    name = csv_field(std::move(name));
    const std::lock_guard<std::mutex> held(r.rows_mutex);
    if (!r.csv.is_open()) return;
    dstd::fmt_append<"{},{},{},{},{},{},{}\n">(
        r.csv_text, d.id, d.parent, kind_str(d.kind), name, d.spawn_tid,
        d.finish_tid, d.wall_us);
    if (r.csv_text.size() >= CSV_BUFFER_BYTES) flush_csv(r);
}

void at_exit_render() noexcept {
    if (!g_watches.load(std::memory_order_acquire)) return;
    Registry& r = registry();
    dstd::Vector<Done> all;
    // Drain finished records plus any coroutines still live at exit (e.g. the
    // top-level task, completed outside the worker loop) so parents appear and
    // children nest instead of orphaning into roots.
    dstd::Vector<Done> waiting;
    r.shards.for_each_shard([&](ShardData& s) {
        s.closed = true;
        if (s.live) {
            // Read under the lock, because workers can still add coroutines.
            const auto now = dstd::steady_now();
            // One that waits at exit has suspended, so each mode reports it.
            for (const auto& entry : *s.live) {
                if (entry.second.ended) continue;
                const Done d = done_of(entry.second, now, -1);
                if (long_enough(r, d)) waiting.push_back(d);
            }
            s.live.reset();
        }
        all.insert(all.end(), s.done.begin(), s.done.end());
        s.done = dstd::Vector<Done>();
    });
    // No row is added now, so each one collected is soon written.
    for (auto due = r.rows_due.load(std::memory_order_acquire); due != 0;
         due = r.rows_due.load(std::memory_order_acquire))
        r.rows_due.wait(due, std::memory_order_acquire);
    if (r.writes_rows)
        for (const Done& d : waiting) write_row(r, d, /*ended=*/false);
    all.insert(all.end(), waiting.begin(), waiting.end());
    dstd::Optional<dstd::Error> csv_error;
    {
        const std::lock_guard<std::mutex> no_fork(g_fork_gate);
        const std::lock_guard<std::mutex> held(r.rows_mutex);
        g_csv = dstd::INVALID_HANDLE;
        r.names.reset();
        if (r.csv.is_open()) flush_csv(r);
        r.csv = dstd::File();
        dstd::String().swap(r.csv_text);
        csv_error = std::exchange(r.csv_error, dstd::nullopt);
    }
    if (csv_error)
        std::fprintf(stderr,
                     "DFTRACER_UTILS_MONITOR_FILE: rows are missing: %s\n",
                     csv_error->c_str());
    if (all.empty()) return;
    // Stable ordering by id so the tree/table are deterministic across shards.
    std::sort(all.begin(), all.end(),
              [](const Done& a, const Done& b) { return a.id < b.id; });
    if (r.mode == Mode::Tree || r.mode == Mode::Deep) {
        render_tree(all);
    } else {
        render_table(all);
    }
}

// Adds `handle` as a coroutine that starts now, or gives null after the report.
Live* add_live(Registry& r, ShardData& s, const void* handle,
               CoroutineOrigin kind, bool reported) {
    if (s.closed) return nullptr;
    if (!s.live) s.live = dstd::make_unique<LiveMap>();
    // ABI: the first pointer-sized word of a coroutine frame is its resume fn.
    const void* resume_fn = *reinterpret_cast<const void* const*>(handle);
    Live& live = (*s.live)[handle];
    const bool awaited = kind == CoroutineOrigin::Await;
    live = Live{.id = r.next_id.fetch_add(1, std::memory_order_relaxed),
                .parent = t_current,
                .resume_fn = resume_fn,
                .start = dstd::steady_now(),
                .kind = kind,
                .spawn_tid = current_worker_index(),
                .begin = this_turn(),
                .queued = !awaited,
                .reported = reported,
                .awaiter = t_current,
                .awaited = awaited,
                .waited = false,
                .ended = false};
    return &live;
}

// Reports `at` and the awaiters above it that no queue saw, because a reported
// coroutine names the lowest of them as its parent.
void report_parents(Registry& r, Tracked at) {
    while (at.frame != nullptr) {
        Tracked above;
        r.shards.with_shard(shard_key(at.frame), [&](ShardData& s) {
            if (!s.live) return;
            const auto it = s.live->find(at.frame);
            if (it == s.live->end() || it->second.id != at.id ||
                it->second.reported)
                return;
            it->second.reported = true;
            above = it->second.parent;
        });
        at = above;
    }
}

Tracked monitor_enqueue(const void* handle, CoroutineOrigin kind) {
    Registry& r = registry();
    Tracked self;
    Tracked parent;
    r.shards.with_shard(shard_key(handle), [&](ShardData& s) {
        Live* live = nullptr;
        if (s.live) {
            const auto it = s.live->find(handle);
            if (it != s.live->end() && !it->second.ended) live = &it->second;
        }
        const bool is_new = live == nullptr;
        if (is_new) live = add_live(r, s, handle, kind, true);
        if (live == nullptr) return;
        if (is_new || !live->reported) parent = live->parent;
        live->reported = true;
        if (!live->queued) {
            live->queued = true;
            live->kind = kind;
        }
        self = {live->id, handle};
    });
    if (r.mode != Mode::Deep) report_parents(r, parent);
    return self;
}

void monitor_await_begin(const void* handle) {
    Registry& r = registry();
    interrupt();
    r.shards.with_shard(shard_key(handle), [&](ShardData& s) {
        Live* live = nullptr;
        if (s.live) {
            const auto it = s.live->find(handle);
            // A generator that is read again.
            if (it != s.live->end() && !it->second.ended &&
                it->second.resume_fn ==
                    *reinterpret_cast<const void* const*>(handle)) {
                live = &it->second;
                live->awaiter = t_current;
                live->awaited = true;
                live->begin = this_turn();
            }
        }
        if (live == nullptr)
            live = add_live(r, s, handle, CoroutineOrigin::Await,
                            r.mode == Mode::Deep);
        if (live != nullptr) t_current = {live->id, handle};
    });
}

void monitor_finish(const void* handle) {
    Registry& r = registry();
    dstd::Optional<Done> done;
    r.shards.with_shard(shard_key(handle), [&](ShardData& s) {
        if (!s.live) return;
        const auto it = s.live->find(handle);
        if (it == s.live->end() || it->second.ended) return;
        const Live live = it->second;
        if (live.awaited) {
            it->second.ended = true;
        } else {
            s.live->erase(it);
        }
        if (t_current.id == live.id) t_current = live.awaiter;
        const bool waits = live.awaited && live.begin != this_turn();
        if (!live.reported && !live.waited && !waits) return;
        const Done d =
            done_of(live, dstd::steady_now(), current_worker_index());
        if (!long_enough(r, d)) return;
        s.done.push_back(d);
        done = d;
        if (r.writes_rows) r.rows_due.fetch_add(1, std::memory_order_relaxed);
    });
    if (!done || !r.writes_rows) return;
    write_row(r, *done, /*ended=*/true);
    if (r.rows_due.fetch_sub(1, std::memory_order_acq_rel) == 1)
        r.rows_due.notify_all();
}

// The awaiter of `handle` goes on on this thread.
void monitor_await_end(const void* handle) {
    registry().shards.with_shard(shard_key(handle), [&](ShardData& s) {
        if (!s.live) return;
        const auto it = s.live->find(handle);
        if (it == s.live->end()) return;
        Live& live = it->second;
        t_current = live.awaiter;
        if (live.ended) {
            s.live->erase(it);
            return;
        }
        live.awaited = false;
        if (live.begin != this_turn()) live.waited = true;
    });
}

// What of the environment the monitor could not use.
struct StartFaults {
    dstd::Optional<dstd::Error> file_error;
    bool min_is_wrong = false;
};

StartFaults start_monitor() {
    StartFaults faults;
    const Mode mode = parse_mode();
    if (mode == Mode::Off) return faults;
    Registry& r = registry();
    r.mode = mode;
    const auto file =
        common::Env::get<dstd::StringView>("DFTRACER_UTILS_MONITOR_FILE");
    if (file.has_value()) {
        const std::lock_guard<std::mutex> held(r.rows_mutex);
        auto opened = dstd::File::open(dstd::PathView(*file),
                                       {.access = dstd::Access::Append,
                                        .creation = dstd::Creation::AlwaysNew,
                                        .mode = 0666});
        if (opened) {
            r.csv = std::move(*opened);
            g_csv = r.csv.native_handle();
            r.csv_text =
                "id,parent,kind,coroutine,spawn_tid,finish_tid,micros\n";
        } else {
            faults.file_error = std::move(opened.error());
        }
    }
    const auto min =
        common::Env::get<dstd::StringView>("DFTRACER_UTILS_MONITOR_MIN_US");
    if (min.has_value()) {
        const auto us = dstd::from_chars<std::uint64_t>(*min);
        if (us) {
            r.min_us = *us;
        } else {
            faults.min_is_wrong = true;
        }
    }
    if (r.csv.is_open() || mode == Mode::Trace) {
        r.writes_rows = true;
        r.names = dstd::make_unique<NameMap>();
    }
    dstd::add_shutdown_hook(dstd::ShutdownStage::FreeCaches, at_exit_render);

    CoroutineHooks& hooks = g_hooks;
    hooks.enqueue = [](void*, const void* coroutine, CoroutineOrigin origin) {
        monitor_enqueue(coroutine, origin);
    };
    hooks.resume = [](void*, const void* coroutine) {
        interrupt();
        t_turn = ++t_turns;
        t_current = monitor_enqueue(coroutine, CoroutineOrigin::Spawn);
    };
    hooks.suspend = [](void*, const void*) { go_back(); };
    hooks.finish = [](void*, const void* coroutine) {
        monitor_finish(coroutine);
    };
    // A task that a co_await started names its parent here, because its
    // first enqueue can come from a timer or after its slice.
    hooks.await_begin = [](void*, const void* coroutine) {
        monitor_await_begin(coroutine);
    };
    hooks.await_return = [](void*, const void*) { go_back(); };
    hooks.await_end = [](void*, const void* coroutine) {
        monitor_await_end(coroutine);
    };
    g_watches.store(true, std::memory_order_release);
    set_coroutine_hooks(&hooks);
    return faults;
}

void report(const StartFaults& faults) {
    if (faults.file_error)
        DFTRACER_UTILS_LOG_ERROR("DFTRACER_UTILS_MONITOR_FILE: cannot write {}",
                                 faults.file_error->message());
    if (faults.min_is_wrong)
        DFTRACER_UTILS_LOG_WARN(
            "DFTRACER_UTILS_MONITOR_MIN_US={} is not a whole number of "
            "microseconds; hiding nothing",
            *common::Env::get<dstd::StringView>(
                "DFTRACER_UTILS_MONITOR_MIN_US"));
}

}  // namespace

void install_monitor_fork_hooks() noexcept {
    [[maybe_unused]] static const bool installed = [] {
        dstd::install_shutdown_fork_hooks();
        dstd::internal::on_fork("monitor", lock_for_fork, unlock_after_fork,
                                stop_in_child);
        return true;
    }();
}

void install_monitor_from_env() {
    if (g_started.load(std::memory_order_acquire)) return;
    StartFaults faults;
    {
        const std::lock_guard<std::mutex> no_fork(g_fork_gate);
        if (g_started.load(std::memory_order_relaxed)) return;
        faults = start_monitor();
        g_started.store(true, std::memory_order_release);
    }
    // Outside the gate: a thread that forks can hold the lock of stderr.
    report(faults);
}

}  // namespace dftracer::utils::coro::detail
