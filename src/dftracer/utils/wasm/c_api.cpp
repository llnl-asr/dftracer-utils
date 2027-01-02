// SPDX-License-Identifier: MIT
// The functions that js/src/worker.ts calls. They return at once, and the
// answers go to the functions that js/src/engine.d.ts names.
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/browser_storage.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/pipeline.h>
#include <dftracer/utils/json/value.h>
#include <dftracer/utils/json/writer.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/time_metric.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/wasm/page_files.h>
#include <emscripten/em_js.h>
#include <emscripten/emscripten.h>
#include <emscripten/proxying.h>
#include <emscripten/threading.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <mutex>
#include <utility>

// clang-format off
EM_JS(void, dftu_give_part, (int id, const void* bytes, double size), {
  Module["onPart"](id, HEAPU8.slice(Number(bytes), Number(bytes) + size));
});
EM_JS_DEPS(dftu_give_end, "$UTF8ToString");
EM_JS(void, dftu_give_end, (int id, const void* code, const void* text), {
  Module["onEnd"](id, UTF8ToString(Number(code)), UTF8ToString(Number(text)));
});
// clang-format on

namespace dftracer::utils::wasm {

namespace {

using dataframe::DataFrame;
using trace::index::Indexer;
using trace::index::IndexStatus;
using trace::views::View;

constexpr int START_ID = 0;
/// Parts that the page has not read yet.
constexpr std::uint64_t PARTS_AHEAD = 4;
/// A part waits for more rows until it has this many or is this old. A scan
/// gives frames of some hundred rows, which would flood the page.
constexpr std::int64_t PART_ROWS = 1 << 16;
constexpr std::chrono::milliseconds PART_AGE{50};

/// Why a job failed, with an EngineCode of js/src/engine.d.ts.
struct Failure {
    const char* code;
    dstd::String text;
};
template <class T>
using Answer = dstd::Expected<T, Failure>;

struct Job {
    explicit Job(int number) : id(number) {}

    const int id;
    coro::StopSource stop;
    coro::AsyncSemaphore parts{PARTS_AHEAD};
};

struct Jobs {
    std::mutex mutex;
    dstd::HashMap<int, dstd::SharedPtr<Job>> by_id;
};
Jobs& jobs() {
    static dstd::NoDestructor<Jobs> all;
    return *all;
}
dstd::SharedPtr<Job> find_job(int id) {
    const std::lock_guard lock(jobs().mutex);
    const auto at = jobs().by_id.find(id);
    return at == jobs().by_id.end() ? nullptr : at->second;
}

emscripten::ProxyingQueue& queue() {
    static emscripten::ProxyingQueue one;
    return one;
}
template <class Fn>
void on_page_thread(Fn&& fn) {
    queue().proxySync(emscripten_main_runtime_thread_id(),
                      std::forward<Fn>(fn));
}
void give_end(int id, const char* code, dstd::CStringView text) {
    on_page_thread([&] { dftu_give_end(id, code, text.c_str()); });
}

Failure failure(const dstd::Error& error, bool is_about_files = false) {
    const char* code = "INTERNAL";
    switch (error.condition()) {
        case dstd::Condition::InvalidArgument:
        case dstd::Condition::Unsupported:
            code = is_about_files ? "BAD_FILE" : "BAD_QUERY";
            break;
        case dstd::Condition::Parse:
        case dstd::Condition::Compression:
            code = "BAD_FILE";
            break;
        case dstd::Condition::NotFound:
        case dstd::Condition::Io:
            code = "IO";
            break;
        case dstd::Condition::NoSpace:
            code = "NO_SPACE";
            break;
        case dstd::Condition::OutOfMemory:
            code = "OUT_OF_MEMORY";
            break;
        case dstd::Condition::Cancelled:
            code = "STOPPED";
            break;
        case dstd::Condition::Unknown:
        case dstd::Condition::Internal:
        case dstd::Condition::Timeout:
        case dstd::Condition::ForkedHandle:
            break;
    }
    if (dstd::StringView(code) == "INTERNAL") return {code, error.format()};
    return {code, dstd::String(error.message())};
}
dstd::Unexpected<Failure> failed(const dstd::Error& error,
                                 bool is_about_files = false) {
    return dstd::Unexpected(failure(error, is_about_files));
}

struct Program {
    dstd::String text;
    duql::Params params;
};
struct Request {
    dstd::String kind;
    dstd::Vector<dstd::String> files;
    dstd::Vector<Program> programs;
    /// The fields of a flame graph that start a tree of their own.
    dstd::Vector<dstd::String> group;
};

Answer<Request> parse_request(dstd::StringView text) {
    json::Document document;
    auto root = document.parse(text);
    if (!root) return failed(root.error());
    Request request;
    dstd::Optional<Failure> wrong;
    request.kind = (*root)["kind"].as_string().value_or("");
    (*root)["files"].for_each_element([&](json::Value file) {
        request.files.emplace_back(file.as_string().value_or(""));
    });
    if (const auto fields = (*root)["group"].as_string()) {
        // duql knows how the engine spells the name of a path.
        auto query =
            duql::compile_program(dstd::fmt<"select {}">(*fields), {}, nullptr);
        if (!query)
            wrong.emplace("BAD_QUERY", query.error().format());
        else if (query->main.scan_select.empty() || !query->main.stages.empty())
            wrong.emplace("BAD_QUERY", "a flame graph groups by fields alone");
        else
            request.group = std::move(query->main.scan_select);
    }
    (*root)["programs"].for_each_element([&](json::Value item) {
        Program& program = request.programs.emplace_back();
        program.text = item["text"].as_string().value_or("");
        item["params"].for_each_member(
            [&](dstd::StringView name, json::Value value) {
                auto param = duql::parse_param(value.as_string().value_or(""));
                if (param)
                    program.params.insert_or_assign(dstd::String(name),
                                                    std::move(*param));
                else
                    wrong.emplace("BAD_QUERY", param.error().format());
            });
    });
    if (wrong) return dstd::Unexpected(std::move(*wrong));
    return request;
}

/// One index for all files, so a later viewer finds what an earlier one built.
/// Set before the first job.
const char* g_index_dir = "/index";

/// The view that all but the last `left_out` programs give.
coro::CoroTask<Answer<View>> open_view(const Request& request,
                                       std::size_t left_out = 0) {
    auto opening = View::from_inputs(request.files, dstd::Path(g_index_dir));
    View view = co_await std::move(opening);
    auto ok = view.status();
    if (ok) ok = view.schema_status();
    if (!ok) co_return failed(ok.error(), true);
    for (std::size_t i = 0; i + left_out < request.programs.size(); ++i) {
        const Program& program = request.programs[i];
        view = view.duql(program.text, program.params);
        if (auto fits = view.status(); !fits) co_return failed(fits.error());
    }
    co_return view;
}

/// Waits until the page has room, then gives it the frames as one Arrow stream.
coro::CoroTask<Answer<dstd::String>> give_part(Job& job,
                                               dstd::Vector<DataFrame> frames) {
    auto writer = arrow::Writer::to_buffer();
    for (const DataFrame& frame : frames)
        if (auto wrote = writer.write(frame); !wrote)
            co_return failed(wrote.error());
    if (auto ended = writer.finish(); !ended) co_return failed(ended.error());
    frames.clear();
    const auto bytes = writer.take_bytes();
    auto room = job.parts.acquire(1);
    co_await room;
    if (job.stop.token().stop_requested())
        co_return dstd::Unexpected(Failure{"STOPPED", "the query was stopped"});
    on_page_thread([&] {
        dftu_give_part(job.id, bytes.data(), static_cast<double>(bytes.size()));
    });
    co_return dstd::String();
}

coro::CoroTask<Answer<dstd::String>> collect(Job& job, const Request& request) {
    auto opening = open_view(request);
    const auto view = co_await std::move(opening);
    if (!view) co_return dstd::Unexpected(view.error());
    auto plan = request.kind == "flamegraph"
                    ? view->flamegraph({"pid", "tid"}, "ts", "dur", "name",
                                       request.group)
                    : view->lazy();
    auto collecting = plan.collect();
    auto frame = co_await std::move(collecting);
    if (!frame) co_return failed(frame.error());
    dstd::Vector<DataFrame> frames;
    frames.push_back(std::move(*frame));
    auto giving = give_part(job, std::move(frames));
    co_return co_await std::move(giving);
}

bool have_same_columns(const DataFrame& a, const DataFrame& b) {
    if (a.names.size() != b.names.size()) return false;
    for (std::size_t i = 0; i < a.names.size(); ++i)
        if (a.names[i].view() != b.names[i].view() ||
            a.columns[i].data_type() != b.columns[i].data_type())
            return false;
    return true;
}

coro::CoroTask<Answer<dstd::String>> stream(Job& job, const Request& request) {
    auto opening = open_view(request);
    const auto view = co_await std::move(opening);
    if (!view) co_return dstd::Unexpected(view.error());
    auto rows = view->lazy().stream();
    dstd::Vector<DataFrame> ready;
    std::int64_t row_count = 0;
    // Old at the start, so the first rows go at once.
    auto last = dstd::steady_now() - PART_AGE;
    for (;;) {
        auto next = co_await rows.next();
        if (next && !*next) co_return failed(next->error());
        const bool is_due =
            row_count >= PART_ROWS || dstd::steady_now() - last >= PART_AGE;
        if (!ready.empty() &&
            (!next || is_due || !have_same_columns(ready.back(), **next))) {
            auto giving = give_part(job, std::exchange(ready, {}));
            auto gave = co_await std::move(giving);
            if (!gave) co_return gave;
            row_count = 0;
            last = dstd::steady_now();
        }
        if (!next) co_return dstd::String();
        row_count += (*next)->num_rows();
        ready.push_back(std::move(**next));
    }
}

coro::CoroTask<Answer<dstd::String>> explain(const Request& request) {
    const bool has_program = !request.programs.empty();
    auto opening = open_view(request, has_program ? 1 : 0);
    auto view = co_await std::move(opening);
    if (!view) co_return dstd::Unexpected(view.error());
    dstd::String out;
    if (has_program) {
        const Program& last = request.programs.back();
        auto plan = view->explain_duql(last.text, last.params);
        if (!plan) co_return failed(plan.error());
        out = std::move(*plan);
        *view = view->duql(last.text, last.params);
        if (auto fits = view->status(); !fits) co_return failed(fits.error());
    }
    if (request.kind == "explain") co_return out;
    auto running = view->lazy().explain_analyze();
    auto ran = co_await std::move(running);
    if (!ran) co_return failed(ran.error());
    dstd::fmt_append<"run:\n{}\n">(out, *ran);
    co_return out;
}

coro::CoroTask<Answer<dstd::String>> describe(const Request& request) {
    auto opening = open_view(request);
    const auto view = co_await std::move(opening);
    if (!view) co_return dstd::Unexpected(view.error());
    if (request.kind == "schema") {
        const auto leaves = view->schema_tree();
        if (!leaves) co_return failed(leaves.error(), true);
        co_return trace::views::schema_tree_json(*leaves);
    }
    if (request.kind == "time unit") {
        const auto metric = view->time_metric();
        if (!metric) co_return failed(metric.error(), true);
        co_return dstd::String(trace::time_metric_to_string(*metric));
    }
    const auto infos = view->column_info();
    if (!infos) co_return failed(infos.error(), true);
    dstd::String out;
    json::Writer writer(out);
    writer.begin_object();
    for (const auto& info : *infos)
        writer.member(info.name, dstd::StringView(info.type));
    writer.end_object();
    co_return out;
}

coro::CoroTask<Answer<dstd::String>> index_files(const Request& request) {
    trace::index::IndexerOptions options;
    options.index_dir = dstd::Path(g_index_dir);
    auto opened = Indexer::open(request.files, std::move(options));
    if (!opened) co_return failed(opened.error(), true);
    const auto work = [&](coro::Scope& scope) {
        if (request.kind == "index build") return opened->build(scope);
        if (request.kind == "index rebuild") return opened->rebuild(scope);
        return opened->status(scope);
    };
    auto working = coro::with_scope(work);
    const dstd::Result<IndexStatus> status = co_await std::move(working);
    if (!status) co_return failed(status.error(), true);
    dstd::String out;
    json::Writer writer(out);
    writer.begin_object();
    writer.member("total", status->total);
    writer.member("ready", status->ready.size());
    writer.end_object();
    co_return out;
}

coro::CoroTask<Answer<dstd::String>> answer(Job& job, dstd::String text) {
    const auto request = parse_request(text);
    if (!request) co_return dstd::Unexpected(request.error());
    const dstd::StringView kind = request->kind;
    coro::CoroTask<Answer<dstd::String>> task =
        kind == "stream"                            ? stream(job, *request)
        : kind.starts_with("explain")               ? explain(*request)
        : kind.starts_with("index")                 ? index_files(*request)
        : kind == "collect" || kind == "flamegraph" ? collect(job, *request)
                                                    : describe(*request);
    co_return co_await std::move(task);
}

coro::CoroTask<void> serve(dstd::SharedPtr<Job> job, dstd::String text) {
    auto task =
        coro::with_stop_token(answer(*job, std::move(text)), job->stop.token());
    const auto settled = co_await coro::settle(task);
    {
        const std::lock_guard lock(jobs().mutex);
        jobs().by_id.erase(job->id);
    }
    if (settled.error) {
        const Failure why = failure(*settled.error);
        give_end(job->id, why.code, why.text);
    } else if (!settled.value) {
        give_end(job->id, "STOPPED", "the query was stopped");
    } else if (!*settled.value) {
        const Failure& why = settled.value->error();
        give_end(job->id, why.code, why.text);
    } else {
        give_end(job->id, "", **settled.value);
    }
}

/// Makes the runtime, and the storage when the page wants it.
void start(bool has_storage) {
    if (has_storage) {
        auto mounted = dstd::mount_browser_storage("/data");
        if (!mounted) {
            const dstd::Error& error = mounted.error();
            const bool is_busy = error.is(dstd::Condition::Timeout);
            give_end(START_ID, is_busy ? "BUSY" : "IO", error.format());
            return;
        }
        g_index_dir = "/data/index";
        // This program is the only one, so old spill files have no owner.
        auto cleaned = dstd::fs::remove_all("/data/spill");
        if (!cleaned) {
            give_end(START_ID, "IO", cleaned.error().format());
            return;
        }
    }
    default_runtime();
    give_end(START_ID, "", dstd::String());
}

}  // namespace

}  // namespace dftracer::utils::wasm

using namespace dftracer::utils;

extern "C" {

EMSCRIPTEN_KEEPALIVE void dftu_wasm_start(int has_storage) {
    // The thread of the page must stay free, as it answers the others.
    dstd::Thread([has_storage] { wasm::start(has_storage != 0); }, "dftu-start")
        .detach();
}

EMSCRIPTEN_KEEPALIVE void dftu_wasm_add_file(const char* path, int id,
                                             double size, double mtime_ms) {
    const auto added = wasm::add_page_file(
        dstd::PathView(path), id, static_cast<std::uint64_t>(size),
        static_cast<std::uint64_t>(mtime_ms) * 1'000'000);
    if (!added) dstd::fatal("add a file of the page", added.error().c_str());
}

/// `request` is from malloc, and this frees it.
EMSCRIPTEN_KEEPALIVE void dftu_wasm_run(int id, char* request) {
    dstd::String text(request);
    std::free(request);
    auto job = dstd::make_shared<wasm::Job>(id);
    {
        const std::lock_guard lock(wasm::jobs().mutex);
        wasm::jobs().by_id.emplace(id, job);
    }
    default_runtime().submit(wasm::serve(std::move(job), std::move(text)),
                             "page-job");
}

EMSCRIPTEN_KEEPALIVE void dftu_wasm_more(int id) {
    if (const auto job = wasm::find_job(id)) job->parts.release(1);
}

EMSCRIPTEN_KEEPALIVE void dftu_wasm_cancel(int id) {
    if (const auto job = wasm::find_job(id)) {
        job->stop.request_stop(default_runtime().executor());
        job->parts.release(1);
    }
}

}  // extern "C"
