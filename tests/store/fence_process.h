// SPDX-License-Identifier: MIT
// The client side of publish_fence_helper: one store process, started as a new
// program, so it shares no registry, writer or snapshot cache with the
// test, only the directory.
#ifndef DFTRACER_UTILS_TESTS_STORE_FENCE_PROCESS_H
#define DFTRACER_UTILS_TESTS_STORE_FENCE_PROCESS_H

#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <unix_process.h>

#ifndef _WIN32
#include <poll.h>
#endif

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <utility>

namespace dftu_fence_test {

/// This process's end of a pipe to the helper.
struct PipeEnd {
    int fd = -1;

    PipeEnd() = default;
    PipeEnd(const PipeEnd&) = delete;
    PipeEnd& operator=(const PipeEnd&) = delete;
    ~PipeEnd() { close(); }
    void close() {
        if (fd >= 0) ::close(std::exchange(fd, -1));
    }
};

inline constexpr int REPLY_MS = 60000;

class Helper {
   public:
    explicit Helper(dftracer::utils::dstd::PathView dir) {
        start(dftracer::utils::dstd::String(dir.str()));
        REQUIRE(reply() == "OK");
    }

    Helper(const Helper&) = delete;
    Helper& operator=(const Helper&) = delete;

    ~Helper() {
        send("quit");
        to_.close();
        end();
    }

    void send(dftracer::utils::dstd::StringView line) {
        dftracer::utils::dstd::String out(line);
        out += '\n';
        std::size_t done = 0;
        while (done < out.size()) {
            const ssize_t wrote =
                ::write(to_.fd, out.data() + done,
                        static_cast<unsigned>(out.size() - done));
            if (wrote <= 0) return;
            done += static_cast<std::size_t>(wrote);
        }
    }

    /// The next line, or nothing when none came within `ms`.
    dftracer::utils::dstd::Optional<dftracer::utils::dstd::String> line_within(
        int ms) {
        const std::uint64_t deadline =
            dftracer::utils::dstd::steady_now_ns() +
            static_cast<std::uint64_t>(ms) * 1000000ULL;
        for (;;) {
            const auto at = buffer_.find('\n');
            if (at != dftracer::utils::dstd::String::npos) {
                dftracer::utils::dstd::String line = buffer_.substr(0, at);
                buffer_.erase(0, at + 1);
                return line;
            }
            const std::uint64_t now = dftracer::utils::dstd::steady_now_ns();
            if (now >= deadline) return dftracer::utils::dstd::nullopt;
            const int left_ms =
                static_cast<int>((deadline - now) / 1000000ULL) + 1;
            if (!has_output(left_ms)) continue;
            char chunk[256];
            const ssize_t got = ::read(from_.fd, chunk, sizeof(chunk));
            if (got <= 0) return dftracer::utils::dstd::nullopt;
            for (const char c : dftracer::utils::dstd::StringView(
                     chunk, static_cast<std::size_t>(got)))
                if (c != '\r') buffer_.push_back(c);
        }
    }

    dftracer::utils::dstd::String reply() {
        auto line = line_within(REPLY_MS);
        REQUIRE(line.has_value());
        return std::move(*line);
    }

    /// The next `n` lines, sorted, for replies whose order is not fixed.
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> replies(
        std::size_t n) {
        dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> lines;
        for (std::size_t i = 0; i < n; ++i) lines.push_back(reply());
        std::sort(lines.begin(), lines.end());
        return lines;
    }

    dftracer::utils::dstd::String call(dftracer::utils::dstd::StringView line) {
        send(line);
        return reply();
    }

    void ok(dftracer::utils::dstd::StringView line) {
        const dftracer::utils::dstd::String got = call(line);
        INFO(line);
        REQUIRE(got == "OK");
    }

   private:
    static constexpr int END_MS = 10000;

#ifdef _WIN32
    void start(dftracer::utils::dstd::CStringView path) {
        unix_process::Handle its_input;
        unix_process::Handle its_output;
        make_pipe(its_input, to_, true);
        make_pipe(its_output, from_, false);
        const dftracer::utils::dstd::CStringView args[] = {path};
        REQUIRE(program_.start(DFTRACER_UTILS_TEST_FENCE_HELPER, args,
                               {.input = its_input.get(),
                                .output = its_output.get(),
                                .error = ::GetStdHandle(STD_ERROR_HANDLE)}));
    }

    static void make_pipe(unix_process::Handle& its_end, PipeEnd& our_end,
                          bool is_its_input) {
        HANDLE read_end = nullptr;
        HANDLE write_end = nullptr;
        REQUIRE(::CreatePipe(&read_end, &write_end, nullptr, 0) != 0);
        its_end.reset(is_its_input ? read_end : write_end);
        unix_process::Handle ours(is_its_input ? write_end : read_end);
        our_end.fd = ::_open_osfhandle(
            reinterpret_cast<std::intptr_t>(ours.get()), _O_BINARY);
        REQUIRE(our_end.fd >= 0);
        // The descriptor owns it now.
        (void)ours.release();
    }

    // A pipe has nothing to wait on, so it is asked again and again. A closed
    // one counts as output, and the read then finds its end.
    bool has_output(int ms) const {
        const HANDLE pipe =
            reinterpret_cast<HANDLE>(::_get_osfhandle(from_.fd));
        const auto deadline =
            dftracer::utils::dstd::steady_now() + std::chrono::milliseconds(ms);
        for (;;) {
            DWORD ready = 0;
            if (::PeekNamedPipe(pipe, nullptr, 0, nullptr, &ready, nullptr) ==
                    0 ||
                ready != 0)
                return true;
            if (dftracer::utils::dstd::steady_now() >= deadline) return false;
            ::Sleep(1);
        }
    }

    void end() {
        program_.ends_within(END_MS);
        program_.end();
    }

    unix_process::Program program_;
#else
    void start(dftracer::utils::dstd::CStringView path) {
        // A helper that ended at once must not end this process at the next
        // write to it.
        ::signal(SIGPIPE, SIG_IGN);
        int to_child[2];
        int from_child[2];
        REQUIRE(::pipe(to_child) == 0);
        REQUIRE(::pipe(from_child) == 0);
        pid_ = ::fork();
        REQUIRE(pid_ >= 0);
        if (pid_ == 0) {
            ::dup2(to_child[0], 0);
            ::dup2(from_child[1], 1);
            ::close(to_child[0]);
            ::close(to_child[1]);
            ::close(from_child[0]);
            ::close(from_child[1]);
            ::execl(DFTRACER_UTILS_TEST_FENCE_HELPER,
                    DFTRACER_UTILS_TEST_FENCE_HELPER, path.c_str(),
                    static_cast<char*>(nullptr));
            ::_exit(127);
        }
        ::close(to_child[0]);
        ::close(from_child[1]);
        to_.fd = to_child[1];
        from_.fd = from_child[0];
    }

    bool has_output(int ms) const {
        pollfd ready{from_.fd, POLLIN, 0};
        return ::poll(&ready, 1, ms) > 0;
    }

    void end() {
        constexpr int STEP_MS = 50;
        int status = 0;
        for (int waited = 0; waited < END_MS; waited += STEP_MS) {
            if (::waitpid(pid_, &status, WNOHANG) == pid_) return;
            ::usleep(STEP_MS * 1000);
        }
        ::kill(pid_, SIGKILL);
        ::waitpid(pid_, &status, 0);
    }

    pid_t pid_ = -1;
#endif
    PipeEnd to_;
    PipeEnd from_;
    dftracer::utils::dstd::String buffer_;
};

/// The state and generation of an "info" reply.
struct Info {
    int state = -1;
    std::uint64_t generation = 0;
};

/// The numbers after "OK" in a reply, split at each space.
inline dftracer::utils::dstd::Vector<std::uint64_t> numbers_after_ok(
    dftracer::utils::dstd::StringView got) {
    REQUIRE(got.starts_with("OK"));
    dftracer::utils::dstd::Vector<std::uint64_t> numbers;
    dftracer::utils::dstd::StringView rest = got.substr(2);
    while (!rest.empty()) {
        const std::size_t space = rest.find(' ');
        const dftracer::utils::dstd::StringView word = rest.substr(0, space);
        if (!word.empty()) {
            const auto number =
                dftracer::utils::dstd::from_chars<std::uint64_t>(word);
            REQUIRE(number.has_value());
            numbers.push_back(*number);
        }
        if (space == dftracer::utils::dstd::StringView::npos) break;
        rest = rest.substr(space + 1);
    }
    return numbers;
}

inline Info parse_info(dftracer::utils::dstd::String got) {
    const auto numbers = numbers_after_ok(got);
    REQUIRE(numbers.size() == 2);
    Info info;
    info.state = static_cast<int>(numbers[0]);
    info.generation = numbers[1];
    return info;
}

inline Info info_of(Helper& helper, dftracer::utils::dstd::StringView ns,
                    dftracer::utils::dstd::StringView scope) {
    return parse_info(
        helper.call(dftracer::utils::dstd::fmt<"info {} {}">(ns, scope)));
}

inline dftracer::utils::dstd::String value_of(
    Helper& helper, dftracer::utils::dstd::StringView ns,
    dftracer::utils::dstd::StringView scope,
    dftracer::utils::dstd::StringView key) {
    const dftracer::utils::dstd::String got =
        helper.call(dftracer::utils::dstd::fmt<"get {} {} {}">(ns, scope, key));
    REQUIRE(got.starts_with("OK "));
    return got.substr(3);
}

/// The generation of each copy of the scope that reads see.
inline dftracer::utils::dstd::Vector<std::uint64_t> gens_of(
    Helper& helper, dftracer::utils::dstd::StringView ns,
    dftracer::utils::dstd::StringView scope) {
    const dftracer::utils::dstd::String got =
        helper.call(dftracer::utils::dstd::fmt<"gens {} {}">(ns, scope));
    return numbers_after_ok(got);
}

inline bool all_distinct(dftracer::utils::dstd::Vector<std::uint64_t> values) {
    std::sort(values.begin(), values.end());
    return std::adjacent_find(values.begin(), values.end()) == values.end();
}

/// The condition number of an "ERR" reply, or -1 for any other reply.
inline int condition_of(dftracer::utils::dstd::String got) {
    if (!got.starts_with("ERR ")) return -1;
    const dftracer::utils::dstd::StringView rest =
        dftracer::utils::dstd::StringView(got).substr(4);
    const auto number =
        dftracer::utils::dstd::from_chars<int>(rest.substr(0, rest.find(' ')));
    return number.value_or(-1);
}

}  // namespace dftu_fence_test

#endif  // DFTRACER_UTILS_TESTS_STORE_FENCE_PROCESS_H
