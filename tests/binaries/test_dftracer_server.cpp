// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <arpa/inet.h>
#include <binaries/cli_tool.h>
#include <binaries/process_result.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <doctest/doctest.h>
#include <netinet/in.h>
#include <read_child.h>
#include <scoped_env.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

int valgrind_timeout_scale() {
#ifdef DFTRACER_UTILS_VALGRIND_MODE
    return 20;
#else
    return 1;
#endif
}

/// Write a gzipped .pfw trace declaring time_metric=NS into `dir`. Events span
/// ts 5000100000..5020000000 ns (=> 5000100..5020000 us) with durations
/// 50000..250000 ns (=> 50..250 us), so scaling is observable in the response.
dstd::Path create_ns_pfw_gz(dstd::String dir) {
    dstd::Path path = dstd::PathView(dir) / "ns_trace.pfw.gz";
    gzFile f = gzopen(path.c_str(), "wb");
    if (f == nullptr) return {};
    gzputs(f, "[\n");
    gzputs(f,
           "{\"id\":0,\"name\":\"CM\",\"cat\":\"dft\",\"pid\":0,\"tid\":0,"
           "\"ph\":4,\"args\":{\"name\":\"time_metric\",\"value\":\"NS\"}}\n");
    for (int i = 1; i <= 200; ++i) {
        unsigned long long ts =
            5000000000ULL + static_cast<unsigned long long>(i) * 100000ULL;
        unsigned long long dur =
            50000ULL * static_cast<unsigned long long>(1 + (i % 5));
        dstd::String line;
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"posix\","
            "\"pid\":1,\"tid\":{},\"ts\":{},\"dur\":{},\"ph\":1}\n">(
            line, i, 1000 + i % 3, ts, dur);
        gzputs(f, line.c_str());
    }
    gzclose(f);
    return path;
}

/// Find the dftracer_server binary. Checks DFTRACER_UTILS_SERVER_PATH env
/// first, then common build paths relative to the test binary.
dstd::String find_server_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_SERVER_PATH",
                                                "dftracer_server");
}

/// Check if a TCP port is accepting connections.
bool port_is_listening(int port, int timeout_ms = 100) {
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return false;

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<std::uint16_t>(port));
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    struct timeval tv{};
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    ::setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    int result = ::connect(sock, reinterpret_cast<struct sockaddr*>(&addr),
                           sizeof(addr));
    ::close(sock);
    return result == 0;
}

bool can_bind_local_tcp_socket() {
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return false;

    int opt = 1;
    ::setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(0);

    const int rc =
        ::bind(sock, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
    ::close(sock);
    return rc == 0;
}

/// Wait until port is listening or timeout expires.
bool wait_for_port(int port, int timeout_s = 10) {
    auto deadline = dstd::steady_now() +
                    std::chrono::seconds(timeout_s * valgrind_timeout_scale());
    while (dstd::steady_now() < deadline) {
        if (port_is_listening(port)) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return false;
}

/// Send a raw HTTP request and receive the response.
/// Send `request` to the local server and return the raw response, or an
/// empty string on failure.
///
/// The timeout is generous because the whole suite runs in parallel and
/// several of these endpoints do real work; it bounds a hang, it is not a
/// latency assertion. Failures say which way they failed, since an empty
/// response otherwise cannot distinguish a server that never came up from
/// one that was too slow.
dstd::String http_request(int port, dstd::StringView request,
                          int recv_timeout_s = 60) {
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        MESSAGE("http_request: socket() failed");
        return "";
    }

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<std::uint16_t>(port));
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (::connect(sock, reinterpret_cast<struct sockaddr*>(&addr),
                  sizeof(addr)) < 0) {
        ::close(sock);
        MESSAGE("http_request: connect to port " << port << " failed");
        return "";
    }

    ssize_t sent = ::send(sock, request.data(), request.size(), 0);
    if (sent < 0) {
        ::close(sock);
        MESSAGE("http_request: send failed");
        return "";
    }

    struct timeval tv{};
    tv.tv_sec = recv_timeout_s * valgrind_timeout_scale();
    tv.tv_usec = 0;
    ::setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    dstd::String response;
    char buf[4096];
    while (true) {
        ssize_t n = ::recv(sock, buf, sizeof(buf), 0);
        if (n <= 0) break;
        response.append(buf, static_cast<std::size_t>(n));

        // Check if we have a complete response (headers + full body)
        auto hdr_end = response.find("\r\n\r\n");
        if (hdr_end != dstd::String::npos) {
            auto cl_pos = response.find("Content-Length: ");
            if (cl_pos != dstd::String::npos) {
                auto cl_end = response.find("\r\n", cl_pos);
                auto cl_str =
                    response.substr(cl_pos + 16, cl_end - cl_pos - 16);
                auto content_length =
                    static_cast<std::size_t>(std::atoi(cl_str.c_str()));
                auto body_start = hdr_end + 4;
                if (response.size() >= body_start + content_length) break;
            }
        }
    }

    ::close(sock);
    if (response.empty()) {
        MESSAGE("http_request: no response within " << recv_timeout_s << "s");
    }
    return response;
}

/// Extract HTTP status code from response.
int extract_status_code(dstd::String response) {
    auto space = response.find(' ');
    if (space == dstd::String::npos) return -1;
    return std::atoi(response.c_str() + space + 1);
}

/// Extract body from HTTP response.
dstd::String extract_body(dstd::String response) {
    auto pos = response.find("\r\n\r\n");
    if (pos == dstd::String::npos) return "";
    dstd::String raw = response.substr(pos + 4);

    // Decode chunked transfer encoding if present
    if (response.find("Transfer-Encoding: chunked") != dstd::String::npos) {
        dstd::String decoded;
        std::size_t i = 0;
        while (i < raw.size()) {
            auto crlf = raw.find("\r\n", i);
            if (crlf == dstd::String::npos) break;
            std::size_t chunk_size = 0;
            bool valid = crlf > i;
            for (std::size_t k = i; k < crlf && valid; ++k) {
                const char c = raw[k];
                std::size_t digit = 0;
                if (dstd::is_ascii_digit(c)) {
                    digit = static_cast<std::size_t>(c - '0');
                } else if (dstd::is_ascii_xdigit(c)) {
                    digit = static_cast<std::size_t>(dstd::to_ascii_lower(c) -
                                                     'a' + 10);
                } else {
                    valid = false;
                }
                chunk_size = chunk_size * 16 + digit;
            }
            if (!valid) break;
            if (chunk_size == 0) break;
            i = crlf + 2;
            if (i + chunk_size > raw.size()) break;
            decoded.append(raw, i, chunk_size);
            i += chunk_size + 2;  // skip data + \r\n
        }
        return decoded;
    }

    return raw;
}

/// Wait until the HTTP handler responds, not just the TCP port.
bool wait_for_http(int port, int timeout_s = 30) {
    auto deadline = dstd::steady_now() +
                    std::chrono::seconds(timeout_s * valgrind_timeout_scale());
    while (dstd::steady_now() < deadline) {
        auto probe = http_request(port,
                                  "GET /api/files HTTP/1.1\r\n"
                                  "Host: localhost\r\n"
                                  "Connection: close\r\n"
                                  "\r\n",
                                  1);
        if (!probe.empty()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    return false;
}

/// Send `method target` with extra header lines (each ending in CRLF).
dstd::String http_send(int port, dstd::StringView method,
                       dstd::StringView target, dstd::StringView headers = "") {
    return http_request(
        port, dstd::fmt<"{} {} HTTP/1.1\r\nHost: localhost\r\n{}"
                        "Connection: close\r\n\r\n">(method, target, headers));
}

/// Send a request, require a reply, check its status and return the reply.
dstd::String checked_response(int port, dstd::StringView method,
                              dstd::StringView target, int status = 200,
                              dstd::StringView headers = "") {
    CAPTURE(method);
    CAPTURE(target);
    auto resp = http_send(port, method, target, headers);
    REQUIRE(!resp.empty());
    CHECK(extract_status_code(resp) == status);
    return resp;
}

dstd::String get_body(int port, dstd::StringView target, int status = 200,
                      dstd::StringView headers = "") {
    return extract_body(checked_response(port, "GET", target, status, headers));
}

bool contains(dstd::StringView text, dstd::StringView needle) {
    return text.find(needle) != dstd::StringView::npos;
}

void check_each(dstd::StringView text, dstd::Span<const dstd::StringView> list,
                bool present) {
    for (auto needle : list) {
        CAPTURE(needle);
        CHECK(contains(text, needle) == present);
    }
}

template <class... Ts>
void check_has(dstd::StringView text, Ts... needles) {
    const dstd::StringView list[] = {needles...};
    check_each(text, list, true);
}

template <class... Ts>
void check_lacks(dstd::StringView text, Ts... needles) {
    const dstd::StringView list[] = {needles...};
    check_each(text, list, false);
}

void check_object(dstd::StringView body) {
    CHECK(!body.empty());
    CHECK(body.front() == '{');
}

/// GET `target` with status 200 and check that the body holds each needle.
template <class... Ts>
dstd::String get_has(int port, dstd::StringView target, Ts... needles) {
    auto body = get_body(port, target);
    check_has(body, needles...);
    return body;
}

/// As get_has, and the body must be a JSON object.
template <class... Ts>
dstd::String get_object(int port, dstd::StringView target, Ts... needles) {
    auto body = get_body(port, target);
    check_object(body);
    check_has(body, needles...);
    return body;
}

/// One JSON trace event line; the args object is empty.
dstd::String trace_event(dstd::StringView name, dstd::StringView cat, int pid,
                         int tid, long long ts, int dur, int ph) {
    return dstd::fmt<
        "{\"name\":\"{}\",\"cat\":\"{}\",\"pid\":{},\"tid\":{},\"ts\":{},"
        "\"dur\":{},\"ph\":{},\"args\":{{}}}\n">(name, cat, pid, tid, ts, dur,
                                                 ph);
}

/// A gzipped trace under construction: the opening bracket is written on
/// construction, the closing bracket and the close on scope exit.
class GzTrace {
   public:
    explicit GzTrace(dstd::StringView path)
        : file_(gzopen(dstd::String(path).c_str(), "wb")) {
        REQUIRE(file_ != nullptr);
        gzputs(file_, "[\n");
    }
    ~GzTrace() {
        gzputs(file_, "]\n");
        gzclose(file_);
    }
    GzTrace(const GzTrace&) = delete;
    GzTrace& operator=(const GzTrace&) = delete;

    /// `count` POSIX reads of duration 10, `step` apart from `first_ts`.
    void add_reads(int count, long long first_ts, long long step) {
        for (int i = 0; i < count; ++i)
            add(trace_event("read", "POSIX", 1, 1, first_ts + i * step, 10, 1));
    }

    void add(dstd::StringView line) {
        gzwrite(file_, line.data(), static_cast<unsigned>(line.size()));
    }

   private:
    gzFile file_;
};

/// Ask the OS for a free loopback port, one per call.
///
/// Deriving it from the pid collides across concurrently running test
/// processes - pids of processes started together are adjacent, and the
/// cases here used pick_port()+1..+4 - so a request could be answered by
/// another test's server, which serves a different trace directory.
int pick_port() {
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return 0;

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;

    int port = 0;
    if (::bind(sock, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) ==
        0) {
        socklen_t len = sizeof(addr);
        if (::getsockname(sock, reinterpret_cast<struct sockaddr*>(&addr),
                          &len) == 0) {
            port = ntohs(addr.sin_port);
        }
    }
    ::close(sock);
    return port;
}

/// RAII server process manager.
struct ServerProcess {
    pid_t pid = -1;
    int port = 0;

    ~ServerProcess() { stop(); }

    // pick_port() reserves an ephemeral port then closes it, so under parallel
    // load another process can claim it in the long gap before the child (which
    // indexes first) binds. Retry on a fresh port rather than fail; `port` is
    // updated to the port the server actually came up on.
    bool start(dstd::CStringView binary, dstd::CStringView data_dir,
               int& port_io) {
        for (int attempt = 0; attempt < 5; ++attempt) {
            if (attempt > 0) port_io = pick_port();
            if (start_once(binary, data_dir, port_io)) return true;
            stop();
        }
        return false;
    }

    bool start_once(dstd::CStringView binary, dstd::CStringView data_dir,
                    int p) {
        port = p;
        // Build before fork: the child may only call async-signal-safe
        // functions until execl, and dstd::to_string allocates.
        auto port_str = dstd::to_string(port);
        pid = ::fork();
        if (pid < 0) return false;

        if (pid == 0) {
            ::execl(binary.c_str(), binary.c_str(), data_dir.c_str(), "-p",
                    port_str.c_str(), "--bind", "127.0.0.1", "--allow-origin",
                    "https://my.site", "--executor-threads", "2",
                    "--io-threads", "2", nullptr);
            ::_exit(127);
        }

        // The server indexes its trace directory before binding, which can
        // take long on a loaded runner.
        return wait_for_port(port, 60) && wait_for_http(port, 30);
    }

    void stop() {
        if (pid > 0) {
            ::kill(pid, SIGTERM);
            int status = 0;
            for (int i = 0; i < 50; ++i) {
                if (::waitpid(pid, &status, WNOHANG) > 0) {
                    pid = -1;
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
            ::kill(pid, SIGKILL);
            ::waitpid(pid, &status, 0);
            pid = -1;
        }
    }
};

/// A test directory and a server over it. ready() says whether the binary
/// exists and loopback sockets work.
struct ServerFixture {
    dstd::String binary;
    dftu_utils_test::TestEnvironment env;
    ServerProcess server;

    explicit ServerFixture(int event_count) : env(event_count) {}

    bool ready() {
        binary = find_server_binary();
        if (binary.empty()) {
            MESSAGE("dftracer_server binary not found, skipping.");
            return false;
        }
        if (!can_bind_local_tcp_socket()) {
            MESSAGE(
                "local TCP bind is unavailable in this environment, "
                "skipping.");
            return false;
        }
        REQUIRE(env.is_valid());
        return true;
    }

    /// Start `proc` over the directory on a fresh port, optionally wait for
    /// HTTP, and return the port it came up on.
    int start_in(ServerProcess& proc, bool wait_http = true) {
        int port = pick_port();
        REQUIRE(proc.start(binary, env.dir(), port));
        if (wait_http) REQUIRE(wait_for_http(port));
        return port;
    }

    int start(bool wait_http = true) { return start_in(server, wait_http); }

    /// Run a separate server just long enough to GET `target`.
    dstd::String serve_get(dstd::StringView target) {
        ServerProcess proc;
        int port = start_in(proc);
        return get_body(port, target);
    }

    /// Put a multi-run trace of `runs` runs at `name` in the directory, in
    /// place of any file there.
    void install_multirun(dstd::StringView name, int runs) {
        auto raw = env.create_dft_multirun_gzip_file(runs, 1000000, 10000);
        REQUIRE(!raw.empty());
        dstd::Path pfw = env.dir() / name;
        dstd::fs::remove(pfw).discard();
        REQUIRE(dstd::fs::rename(raw, pfw).has_value());
    }
};

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_CASE("DFTracer Server - binary exists") {
    auto binary = find_server_binary();
    if (binary.empty()) {
        MESSAGE(
            "dftracer_server binary not found, skipping integration "
            "tests. Set DFTRACER_UTILS_SERVER_PATH env to specify location.");
        return;
    }
    CHECK(!binary.empty());
}

TEST_CASE("DFTracer Server - the decode cache follows the memory budget") {
    const auto binary = find_server_binary();
    if (binary.empty()) return;
    const auto help_at = [&](dstd::CStringView budget) {
        const dftu_utils_test::ScopedEnv env("DFTRACER_UTILS_MEM_BUDGET",
                                             budget);
        const dstd::Vector<dstd::String> args{"--help"};
        const auto run = dftu_utils_test::run_process_result(
            binary, args, dftu_utils_test::Capture::StdoutAndStderr);
        CHECK(run.exit_code == 0);
        return run.text;
    };
    CHECK(help_at("512MB").find("at most 1GB [default: \"134217728\"]") !=
          dstd::String::npos);
    // A 32-bit size cannot hold this budget.
    if constexpr (sizeof(std::size_t) > 4)
        CHECK(help_at("64GB").find("at most 1GB [default: \"1073741824\"]") !=
              dstd::String::npos);
}

// All endpoint checks run against ONE server process (no SUBCASEs).
// Doctest SUBCASEs re-enter the TEST_CASE body once per SUBCASE,
// which would fork+start+stop the server 8 times -- too slow for CI.
TEST_CASE("DFTracer Server - start and respond to endpoints") {
    ServerFixture fx(100);
    if (!fx.ready()) return;

    // Create test files with .pfw.gz extension
    auto file1 = dftu_utils_test::create_pfw_gz(fx.env, 50, 1);
    REQUIRE(!file1.empty());

    int port = fx.start(false);

    // -- GET /api/files returns 200 with JSON object --
    get_object(port, "/api/files", "\"files\"", "\"count\"");

    // -- GET /api/files/info returns file metadata --
    {
        // First get the file list to find a valid path
        auto list_resp = http_send(port, "GET", "/api/files");
        REQUIRE(!list_resp.empty());
        REQUIRE(extract_status_code(list_resp) == 200);

        // Extract a file path from the response
        auto list_body = extract_body(list_resp);
        auto path_pos = list_body.find("\"path\":\"");
        REQUIRE(path_pos != dstd::String::npos);
        auto path_start = path_pos + 8;  // skip '"path":"'
        auto path_end = list_body.find('"', path_start);
        REQUIRE(path_end != dstd::String::npos);
        auto file_path = list_body.substr(path_start, path_end - path_start);

        // Now query file info
        get_object(port, "/api/files/info?file=" + file_path, "\"path\"",
                   "\"has_bloom_data\"");
    }

    // -- GET /api/files/info returns 400 without file param --
    get_body(port, "/api/files/info", 400);

    // -- GET /api/viz/events returns viz data --
    get_object(port, "/api/viz/events?begin=0&end=999999999&summary=1",
               "\"events\"", "\"metadata\"");

    // -- GET /api/viz/events with lanes param (JSON array) --
    get_object(port,
               "/api/viz/events?begin=0&end=999999999&summary=1"
               "&lanes=%5B%7B%22field%22%3A%22pid%22%2C%22value%22%3A%221%22%7D"
               "%5D",
               "\"events\"");

    // -- GET /api/viz/events with filters param (JSON array) --
    // filters=[{"field":"pid","op":"=","value":1}]
    get_object(port,
               "/api/viz/events?begin=0&end=999999999&summary=1"
               "&filters=%5B%7B%22field%22%3A%22pid%22%2C%22op%22%3A%22%3D"
               "%22%2C%22value%22%3A1%7D%5D",
               "\"events\"");

    // -- GET /api/viz/events with duration filter --
    // filters=[{"field":"dur","op":">=","value":0}]
    get_body(port,
             "/api/viz/events?begin=0&end=999999999&summary=1"
             "&filters=%5B%7B%22field%22%3A%22dur%22%2C%22op%22%3A%22%3E%3D"
             "%22%2C%22value%22%3A0%7D%5D");

    // -- GET /api/viz/events returns 400 without required params --
    get_body(port, "/api/viz/events", 400);

    // -- GET /api/info returns global time bounds --
    get_object(port, "/api/info", "\"file_count\"", "\"files\"");

    // -- GET /api/viz/breaks reports idle gaps + multi-run detection --
    get_object(port, "/api/viz/breaks", "\"gaps\"", "\"multi_run\"");

    // -- GET /api/viz/events returns normalized ts by default --
    // Default: ts_normalized should be true (when time bounds exist)
    get_has(port, "/api/viz/events?begin=0&end=999999999&summary=1",
            "\"ts_normalized\"", "\"global_min_timestamp_us\"");

    // -- GET /api/viz/events?ts_normalize=0 returns raw timestamps --
    // ts_normalize=0: should report ts_normalized:false
    get_has(port,
            "/api/viz/events?begin=0&end=999999999&summary=1&ts_normalize=0",
            "\"ts_normalized\":false", "\"global_min_timestamp_us\"");

    // -- GET /api/viz/density returns aggregated density blocks --
    get_object(port, "/api/viz/density?begin=0&end=999999999&summary=2",
               "\"density\"");

    // -- GET /api/viz/counters returns bandwidth/IOPS buckets --
    get_has(port, "/api/viz/counters?begin=0&end=999999999&summary=1",
            "\"buckets\"");

    // -- /viz/counters live path (a cat filter makes it summary-ineligible, so
    // the request folds counters over the View scan) --
    get_has(port, "/api/viz/counters?begin=0&end=999999999&cat=POSIX",
            "\"read_bytes\"", "\"write_bytes\"", "\"ops\"");

    // -- GET /api/viz/stats returns per-name aggregation --
    get_has(port, "/api/viz/stats?begin=0&end=999999999&summary=1",
            "\"names\"");

    // -- GET /api/viz/proctree returns the inferred process tree --
    get_has(port, "/api/viz/proctree", "\"nodes\"");

    // -- GET /api/viz/calltree returns a merged flamegraph tree --
    get_has(port, "/api/viz/calltree?begin=0&end=999999999&summary=1",
            "\"children\"");

    // -- GET /api/viz/histogram returns a duration distribution --
    get_has(port, "/api/viz/histogram?begin=0&end=999999999&summary=1",
            "\"buckets\"");

    // -- GET /api/viz/layers returns name->category + file counts --
    get_has(port, "/api/viz/layers", "\"layers\"", "\"total_files\"",
            "\"io_files\"");

    // -- GET /api/openapi.json describes the routes of this server --
    get_has(port, "/api/openapi.json", "\"openapi\":\"3.1.0\"",
            "\"/api/files\"", "\"/api/viz/proctree\"");

    // -- GET / serves the embedded viewer page --
    check_has(checked_response(port, "GET", "/"), "text/html");

    // -- a VS Code page may read the API, another website may not --
    check_has(checked_response(port, "GET", "/api/viz/layers", 200,
                               "Origin: vscode-webview://x\r\n"),
              "Access-Control-Allow-Origin: vscode-webview://x");
    checked_response(port, "GET", "/api/viz/layers", 403,
                     "Origin: https://evil.example\r\n");
    checked_response(port, "GET", "/api/viz/layers", 200,
                     "Origin: https://my.site\r\n");

    // -- CORS preflight is answered (browsers omit Authorization from it) --
    check_has(checked_response(port, "OPTIONS", "/api/info", 204,
                               "Origin: vscode-webview://x\r\n"
                               "Access-Control-Request-Method: GET\r\n"),
              "Access-Control-Allow-Methods", "Access-Control-Allow-Headers");

    // -- /viz/density honors `limit` (it used to overshoot by whole batches) --
    {
        auto body = get_has(
            port,
            "/api/viz/density?begin=0&end=999999999&summary=1&width=8192"
            "&limit=3",
            "\"limit\":3");
        // Only events carry "ph"; density blocks do not. This fixture's events
        // all fold, so the bound holds trivially here - it guards traces whose
        // events outlive the fold cutoff.
        std::size_t events = 0;
        for (std::size_t p = body.find("\"ph\":"); p != dstd::String::npos;
             p = body.find("\"ph\":", p + 1))
            ++events;
        CHECK(events <= 3);
    }

    // -- GET unknown path returns 404 --
    get_body(port, "/nonexistent", 404);
}

TEST_CASE("DFTracer Server - graceful shutdown via SIGTERM") {
    ServerFixture fx(100);
    if (!fx.ready()) return;

    auto file = dftu_utils_test::create_pfw_gz(fx.env, 50, 1);
    REQUIRE(!file.empty());

    int port = fx.start(false);

    CHECK(port_is_listening(port));

    ::kill(fx.server.pid, SIGTERM);

    int status = 0;
    bool exited = false;
    // A generous exit budget: the graceful teardown (close listen fd, drain the
    // async runtime + index store) can be CPU-starved when the full suite runs
    // many process-spawning tests unbounded-parallel.
    for (int i = 0; i < 600; ++i) {
        if (::waitpid(fx.server.pid, &status, WNOHANG) > 0) {
            exited = true;
            fx.server.pid = -1;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    CHECK(exited);
    if (exited) {
        CHECK((WIFEXITED(status) || WIFSIGNALED(status)));
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    CHECK_FALSE(port_is_listening(port));
}

// Inter-run gaps must break at exact app-span boundaries even when far smaller
// than the old 2%-of-span threshold that used to drop them.
TEST_CASE("DFTracer Server - multi-run break detection") {
    ServerFixture fx(1);
    if (!fx.ready()) return;
    // 3 runs of 1s, 10ms idle between: gap is ~0.33% of the span (under old
    // 2%).
    fx.install_multirun("multirun.pfw.gz", 3);

    // Two gaps, normalized to the global min timestamp.
    check_has(fx.serve_get("/api/viz/breaks"), "\"multi_run\":true",
              "\"begin\":1000000,\"end\":1010000",
              "\"begin\":2010000,\"end\":2020000");
}

TEST_CASE("DFTracer Server - a damaged file is named and left out") {
    ServerFixture fx(1);
    if (!fx.ready()) return;
    fx.install_multirun("good.pfw.gz", 2);
    const auto bad = fx.env.dir() / "bad.pfw.gz";
    const auto good = dstd::fs::read_file(fx.env.dir() / "good.pfw.gz");
    REQUIRE(good.has_value());
    REQUIRE(
        dstd::fs::write_file(bad, *good + dstd::String(100, 'x')).has_value());

    const dstd::String said =
        "\"error\":\"failed to index " + dstd::String(bad.str()) + ": ";
    const dstd::StringView why = "is damaged: there is no gzip member at byte ";
    const dstd::StringView window = "begin=0&end=100000000&summary=1";
    const auto events = dstd::fmt<"/api/viz/events?{}">(window);
    dstd::String served;
    for (int start = 0; start < 2; ++start) {
        CAPTURE(start);
        ServerProcess proc;
        const int port = fx.start_in(proc);
        get_object(port, "/api/files", dstd::StringView(said), why);
        get_object(port, "/api/info", dstd::StringView(said), why);
        get_object(port, dstd::fmt<"/api/files/info?file={}">(bad.str()),
                   dstd::StringView(said), why);
        const auto body = get_object(port, events, "\"events\":[{");
        if (start == 0) served = body;
        CHECK(body == served);
        get_body(port, dstd::fmt<"{}&file={}">(events, bad.str()), 500);
    }
    dstd::fs::remove(bad).discard();
    CHECK(fx.serve_get(events) == served);
}

// A changed source under an existing index must be re-indexed on startup, not
// served stale. The extra run (extra gap) after the change proves the rebuild.
TEST_CASE("DFTracer Server - rebuilds stale index on changed source") {
    ServerFixture fx(1);
    if (!fx.ready()) return;
    fx.install_multirun("mr.pfw.gz", 2);
    {
        auto body = fx.serve_get("/api/viz/breaks");
        check_has(body, "\"begin\":1000000,\"end\":1010000");
        check_lacks(body, "\"begin\":2010000");
    }

    // Third run added; the on-disk index is now stale.
    fx.install_multirun("mr.pfw.gz", 3);
    check_has(fx.serve_get("/api/viz/breaks"),
              "\"begin\":1000000,\"end\":1010000",
              "\"begin\":2010000,\"end\":2020000");
}

// /viz/density folds real ph=2 counter events into a counter_series section
// alongside the ph=1 density blocks - both from one scan. group_by forces the
// live path (the summary path carries no counters) without filtering ph=2.
TEST_CASE("DFTracer Server - density surfaces ph=2 counters as blocks") {
    ServerFixture fx(1);
    if (!fx.ready()) return;
    {
        GzTrace trace((fx.env.dir() / "ctr.pfw.gz").str());
        trace.add_reads(10, 1000, 1000);
        // Counter events: cpu utilization with two numeric args -> two series.
        for (int i = 0; i < 5; ++i)
            trace.add(dstd::fmt<
                      "{\"name\":\"cpu\",\"cat\":\"sys\",\"pid\":0,\"tid\":0,"
                      "\"ts\":{},\"ph\":2,\"args\":{\"user_pct\":{},"
                      "\"idle_pct\":{}}}\n">(1000 + i * 2000, 40 + i, 60 - i));
    }

    int port = fx.start();

    // ph=2 counters are aggregated into ordinary density blocks: one series
    // per (name.arg), flagged counter with the mean reading as value.
    get_has(port, "/api/viz/density?begin=0&end=100000&summary=1&group_by=name",
            "\"cpu.user_pct\"", "\"cpu.idle_pct\"", "\"counter\":true",
            "\"value\":");
}

// Events without a clock (ts 0, such as CUDA activity) must not pull the
// timeline to 0; the server starts it at the first real start and lists them
// on their own route.
TEST_CASE(
    "DFTracer Server - events with ts 0 keep the timeline and are listed") {
    ServerFixture fx(1);
    if (!fx.ready()) return;
    {
        GzTrace trace((fx.env.dir() / "untimed.pfw.gz").str());
        trace.add_reads(10, 5000, 1000);
        for (int i = 0; i < 3; ++i)
            trace.add(trace_event("cudaLaunchKernel", "CUDA", 1, 2, 0, 7, 1));
        trace.add(trace_event("kernel", "CUDA_KERNEL", 1, 2, 0, 9, 3));
    }

    int port = fx.start();

    get_has(port, "/api/info", "\"min_timestamp_us\":5000");
    auto all = get_has(port, "/api/viz/untimed", "\"count\":4",
                       "cudaLaunchKernel", "\"ph\":3");
    check_lacks(all, "\"read\"");
    // Longest first: the aggregated kernel (dur 9) leads, so page 2 holds
    // only the dur 7 events.
    auto page = get_has(port, "/api/viz/untimed?limit=2&offset=2",
                        "\"offset\":2", "\"dur\":7");
    check_lacks(page, "\"dur\":9");
    get_has(port, "/api/viz/untimed?duql=cat%20%3D%3D%20%22POSIX%22",
            "\"count\":0");
}

// A page of many untimed records is cut from the sorted stream: count stays
// exact, each page holds its own rows in dur order, and a repeat is identical.
TEST_CASE("DFTracer Server - untimed pages of many records") {
    // 300 records stay in the cached text of every match. The other count is
    // the fewest whose rows, each at least NAME_BYTES long, pass its limit
    // (a sixteenth of the result cache), so each page is streamed and cached
    // alone.
    constexpr std::size_t NAME_BYTES = 8192;
    const dstd::String name(NAME_BYTES, 'k');
    constexpr int PAST_LIMIT =
        static_cast<int>(
            dftracer::utils::domains::server::VIZ_RESULT_CACHE_BYTES / 16 /
            NAME_BYTES) +
        1;
    for (const int UNTIMED : {300, PAST_LIMIT}) {
        CAPTURE(UNTIMED);
        ServerFixture fx(1);
        if (!fx.ready()) return;
        {
            GzTrace trace((fx.env.dir() / "many_untimed.pfw.gz").str());
            trace.add(trace_event("read", "POSIX", 1, 1, 5000, 10, 1));
            for (int i = 1; i <= UNTIMED; ++i)
                trace.add(trace_event(name, "CUDA", 1, 2, 0, i, 1));
        }

        int port = fx.start();

        const dstd::String count = "\"count\":" + dstd::to_string(UNTIMED);
        auto dur = [](int d) { return "\"dur\":" + dstd::to_string(d) + ","; };

        // Longest first: row i of the sorted order has dur UNTIMED - i.
        for (auto [offset, limit] : {dstd::Pair<int, int>{0, 3},
                                     {5, 3},
                                     {UNTIMED - 2, 10},
                                     {UNTIMED + 5, 10},
                                     {0, 0}}) {
            const auto url =
                "/api/viz/untimed?offset=" + dstd::to_string(offset) +
                "&limit=" + dstd::to_string(limit);
            const auto page = get_body(port, url);
            CHECK(page.find(count) != dstd::String::npos);
            CHECK(page.find("\"offset\":" + dstd::to_string(offset)) !=
                  dstd::String::npos);
            std::size_t at = 0;
            int rows = 0;
            for (int i = offset; i < std::min(offset + limit, UNTIMED); ++i) {
                const auto hit = page.find(dur(UNTIMED - i), at);
                REQUIRE(hit != dstd::String::npos);
                at = hit;
                ++rows;
            }
            std::size_t objects = 0;
            for (std::size_t p = page.find("\"name\""); p != dstd::String::npos;
                 p = page.find("\"name\"", p + 1))
                ++objects;
            CHECK(objects == static_cast<std::size_t>(rows));
            check_lacks(page, ",,", "[,", ",]");
            CHECK(get_body(port, url) == page);
        }
    }
}

// The viz summary is cached to disk so a restart skips the full rescan, and the
// cache must invalidate when the source changes rather than serve stale data.
TEST_CASE("DFTracer Server - viz summary cache persists and invalidates") {
    ServerFixture fx(1);
    if (!fx.ready()) return;
    fx.install_multirun("mr.pfw.gz", 2);

    // First run builds the summary (a /viz request) and stores it in the
    // folder's index store. That a restart serves it without a rebuild is
    // proven in tests/domains/server/test_viz_store_cache.cpp.
    check_has(fx.serve_get("/api/viz/breaks"),
              "\"begin\":1000000,\"end\":1010000");
    CHECK_FALSE(dstd::fs::exists(fx.env.dir() / ".dftviz_summary").value());

    // Second run reads the stored summary; the result is unchanged.
    auto body = fx.serve_get("/api/viz/breaks");
    check_has(body, "\"begin\":1000000,\"end\":1010000");
    check_lacks(body, "\"begin\":2010000");

    // A changed source invalidates the cache: the new run's gap must appear.
    fx.install_multirun("mr.pfw.gz", 3);
    check_has(fx.serve_get("/api/viz/breaks"),
              "\"begin\":2010000,\"end\":2020000");
}

// The calltree endpoint builds its tree with streaming per-file workers merged
// into one tree; two files (with overlapping pids) exercise the worker fan-out,
// the merge, and the grouped P-node dedup. Grouped and flat trees must report
// the same totals.
TEST_CASE("DFTracer Server - calltree endpoint") {
    ServerFixture fx(1);
    if (!fx.ready()) return;
    REQUIRE(!dftu_utils_test::create_pfw_gz(fx.env, 40, 1).empty());
    REQUIRE(!dftu_utils_test::create_pfw_gz(fx.env, 30, 2).empty());

    int port = fx.start();

    // Root fields come right after `"tree":{` in serialization order.
    auto root_field = [](dstd::String body, dstd::String key) -> double {
        auto tpos = body.find("\"tree\":{");
        REQUIRE(tpos != dstd::String::npos);
        auto kpos = body.find("\"" + dstd::String(key) + "\":", tpos);
        REQUIRE(kpos != dstd::String::npos);
        return std::strtod(body.c_str() + kpos + std::strlen(key.c_str()) + 3,
                           nullptr);
    };

    auto fbody = get_body(port, "/api/viz/calltree?begin=0&end=999999999", 200,
                          "X-Request-Id: e2e-calltree\r\n");
    check_has(fbody, "\"truncated\":false", "\"name\":\"all\"");
    double f_total = root_field(fbody, "total");
    double f_count = root_field(fbody, "count");
    CHECK(f_total > 0);
    CHECK(f_count > 0);

    // group=<field> roots the tree by an arbitrary key over the raw events
    // (not just pid); the synthetic node is named by that value. Grouping only
    // reparents subtrees, so the root total and frame count are unchanged.
    // A process node named by its pid value (the generator uses pid 1000+i).
    auto gbody =
        get_has(port, "/api/viz/calltree?begin=0&end=999999999&group=pid",
                "\"name\":\"100");
    CHECK(root_field(gbody, "total") == doctest::Approx(f_total));
    CHECK(root_field(gbody, "count") == doctest::Approx(f_count));

    // group by a non-pid field (cat) also roots the tree - proving the general
    // key, not a hardcoded by-process path.
    auto cbody =
        get_body(port, "/api/viz/calltree?begin=0&end=999999999&group=cat");
    CHECK(root_field(cbody, "total") == doctest::Approx(f_total));

    // -- POST /api/cancel: unknown id is a no-op, route is wired --
    check_has(
        extract_body(checked_response(port, "POST", "/api/cancel?id=nope")),
        "\"cancelled\":false");

    // -- GET /api/viz/columns lists groupable columns (incl. args keys) --
    {
        // The test events carry cat/name and an args.ret key. The response
        // also carries a per-column type map (View::column_info()).
        auto body =
            get_has(port, "/api/viz/columns", "\"columns\"", "\"ready\":true",
                    "\"cat\"", "\"ret\"", "\"types\"");
        // Lane-level / bookkeeping fields are not offered as columns.
        check_lacks(body, "\"pid\"");
    }

    // -- GET /api/viz/density with group_by --
    // summary=64 forces sub-pixel folding so density blocks exist. Every test
    // event has a cat, so grouped blocks echo it.
    get_has(port,
            "/api/viz/density?begin=0&end=999999999&summary=64&group_by=cat",
            "\"density\"", "\"group\":\"");

    // A column no event has: still 200, blocks just carry no group (the
    // client renders them under "(none)").
    auto none = get_has(
        port,
        "/api/viz/"
        "density?begin=0&end=999999999&summary=64&group_by=no_such_column",
        "\"density\"");
    check_lacks(none, "\"group\":\"");

    // Malformed column names are rejected.
    get_body(port,
             "/api/viz/density?begin=0&end=999999999&summary=64"
             "&group_by=bad%20name!",
             400);
}

// A trace declaring time_metric=NS must be presented in microseconds by the
// viz/info APIs (native ns values divided by 1000), not the raw ns magnitudes.
TEST_CASE("DFTracer Server - CM time_metric scales viz to microseconds") {
    ServerFixture fx(1);
    if (!fx.ready()) return;
    auto ns_file = create_ns_pfw_gz(dstd::String(fx.env.dir().str()));
    REQUIRE(!ns_file.empty());

    int port = fx.start(false);

    // /info bounds are microseconds (5000100..5020000), not native ns.
    // Max is max(ts+dur): event 199 ends at 5020150000 ns => 5020150 us.
    auto info = get_has(port, "/api/info", "\"min_timestamp_us\":5000100",
                        "\"max_timestamp_us\":5020150");
    // The unscaled native magnitude must not leak through.
    check_lacks(info, "5000100000");

    // /viz/events durations are microseconds (50..250), not native ns.
    auto events =
        get_has(port, "/api/viz/events?begin=0&end=25000&summary=1",
                "\"dur\":250,", "\"global_min_timestamp_us\":5000100");
    check_lacks(events, "\"dur\":250000");

    // /viz/stats aggregates durations in microseconds.
    auto stats =
        get_has(port, "/api/viz/stats?begin=0&end=25000", "\"max\":250");
    check_lacks(stats, "\"max\":250000");
}
