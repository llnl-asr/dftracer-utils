// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_UNIX_PROCESS_H
#define DFTRACER_UTILS_TESTS_UNIX_PROCESS_H

// The calls of Unix that the tests make, and what Windows has for them.

#include <signal.h>

#ifndef _WIN32

#include <no_core_dump.h>
#include <pthread.h>
#include <sys/wait.h>
#include <unistd.h>

namespace unix_process {

inline constexpr const char* NULL_DEVICE = "/dev/null";

/// For a process that ends in abort(): doctest would report it as a crash.
inline void default_abort() {
    no_core_dump::disable();
    ::signal(SIGABRT, SIG_DFL);
}

}  // namespace unix_process

#else

#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <direct.h>
#include <fcntl.h>
#include <io.h>
#include <process.h>
#include <sys/stat.h>
#include <unix_sleep.h>
#include <windows.h>
// After windows.h.
#include <psapi.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

using pid_t = int;
using ssize_t = std::ptrdiff_t;

// doctest has one that calls fileno().
#undef STDOUT_FILENO
#define STDIN_FILENO 0
#define STDOUT_FILENO 1
#define STDERR_FILENO 2
#define O_CLOEXEC _O_NOINHERIT

#define S_ISREG(mode) (((mode) & _S_IFMT) == _S_IFREG)
#define S_ISDIR(mode) (((mode) & _S_IFMT) == _S_IFDIR)

// The modes of access(). Windows has none for a program.
#define F_OK 0
#define X_OK 0
#define W_OK 2
#define R_OK 4

// A wait status has the signal in the low 7 bits and the exit code above them.
#define WIFSIGNALED(status) (((status) & 0x7f) != 0)
#define WTERMSIG(status) ((status) & 0x7f)
#define WIFEXITED(status) (((status) & 0x7f) == 0)
#define WEXITSTATUS(status) (((status) >> 8) & 0xff)

/// @p text, which is UTF-8 as in the tools, for a call of Windows.
inline std::wstring wide(std::string_view text) {
    const int size = static_cast<int>(text.size());
    std::wstring out(text.size(), L'\0');
    out.resize(static_cast<std::size_t>(::MultiByteToWideChar(
        CP_UTF8, 0, text.data(), size, out.data(), size)));
    return out;
}

// No test that forks runs here: ctest leaves out each with "fork" in its name.
inline pid_t fork() { return -1; }
inline pid_t waitpid(pid_t, int*, int) { return -1; }
// Each child has a time limit of its own.
inline unsigned alarm(unsigned) { return 0; }
#define SIGKILL 9

// The exit code of a program that signal 1 would end, and so on for the others,
// as a shell gives it.
inline constexpr int SIGNAL_EXIT_BASE = 128;

/// Ends the process @p pid as a signal does that it does not handle.
inline int kill(pid_t pid, int signal) {
    const HANDLE process =
        ::OpenProcess(PROCESS_TERMINATE, FALSE, static_cast<DWORD>(pid));
    if (process == nullptr) return -1;
    const BOOL is_done = ::TerminateProcess(
        process, static_cast<UINT>(SIGNAL_EXIT_BASE + signal));
    ::CloseHandle(process);
    return is_done != 0 ? 0 : -1;
}
inline int pause() {
    ::Sleep(INFINITE);
    return -1;
}
// No mode of a folder stops a user of Windows, as none stops root on Unix.
inline int geteuid() { return 0; }

inline int pipe(int* ends) {
    return ::_pipe(ends, 1 << 16, _O_BINARY | _O_NOINHERIT);
}

inline int link(std::string_view from, std::string_view to) {
    return ::CreateHardLinkW(wide(to).c_str(), wide(from).c_str(), nullptr) != 0
               ? 0
               : -1;
}

inline int unsetenv(std::string_view name) {
    return ::_wputenv_s(wide(name).c_str(), L"");
}
inline int setenv(std::string_view name, std::string_view value,
                  int should_replace) {
    if (value.empty()) {
        std::fputs("the C library of Windows has no empty variable\n", stderr);
        std::abort();
    }
    const std::wstring key = wide(name);
    if (should_replace == 0 && ::_wgetenv(key.c_str()) != nullptr) return 0;
    return ::_wputenv_s(key.c_str(), wide(value).c_str());
}

using pthread_t = HANDLE;
inline int pthread_create(pthread_t* thread, const void*, void* (*body)(void*),
                          void* arg) {
    struct Start {
        void* (*body)(void*);
        void* arg;
        HANDLE is_read;
    } start{body, arg, ::CreateEventW(nullptr, TRUE, FALSE, nullptr)};
    *thread = ::CreateThread(
        nullptr, 0,
        [](void* raw) -> DWORD {
            const Start own = *static_cast<Start*>(raw);
            ::SetEvent(own.is_read);
            own.body(own.arg);
            return 0;
        },
        &start, 0, nullptr);
    if (*thread != nullptr) ::WaitForSingleObject(start.is_read, INFINITE);
    ::CloseHandle(start.is_read);
    return *thread != nullptr ? 0 : -1;
}
inline int pthread_join(pthread_t thread, void**) {
    ::WaitForSingleObject(thread, INFINITE);
    return ::CloseHandle(thread) != 0 ? 0 : -1;
}

using pthread_key_t = DWORD;
inline int pthread_key_create(pthread_key_t* key, void (*end)(void*)) {
    *key = ::FlsAlloc(end);
    return *key != FLS_OUT_OF_INDEXES ? 0 : -1;
}
inline int pthread_setspecific(pthread_key_t key, void* value) {
    return ::FlsSetValue(key, value) != 0 ? 0 : -1;
}
inline int pthread_key_delete(pthread_key_t key) {
    return ::FlsFree(key) != 0 ? 0 : -1;
}

namespace unix_process {

inline constexpr const char* NULL_DEVICE = "NUL";

// The exit code that stands for an end by abort().
inline constexpr int ABORTED = 134;

inline void default_abort() {
    ::signal(SIGABRT, [](int) { ::_exit(ABORTED); });
}

struct CloseHandleDelete {
    void operator()(HANDLE handle) const { ::CloseHandle(handle); }
};
using Handle = std::unique_ptr<void, CloseHandleDelete>;

/// Tells why @p what failed. Gives false.
inline bool failed(std::string_view what, DWORD error = ::GetLastError()) {
    std::fprintf(stderr, "%.*s: Windows error %lu\n",
                 static_cast<int>(what.size()), what.data(), error);
    return false;
}

/// A program that was started. It and all that it starts end with this object.
class Program {
   public:
    using Streams = dftracer::utils::dstd::internal::ProgramStreams;

    Program() = default;
    Program(Program&&) = default;
    Program& operator=(Program&&) = delete;
    ~Program() { end(); }

    /// Where @p streams has none, the program gets the null device.
    template <class Args>
    bool start(std::string_view path, const Args& args, Streams streams = {},
               DWORD flags = 0) {
        using dftracer::utils::dstd::internal::append_quoted;
        const HANDLE device =
            ::CreateFileW(L"NUL", GENERIC_READ | GENERIC_WRITE,
                          FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr,
                          OPEN_EXISTING, 0, nullptr);
        if (device == INVALID_HANDLE_VALUE) return failed("cannot open NUL");
        const Handle nothing(device);
        for (HANDLE* stream :
             {&streams.input, &streams.output, &streams.error}) {
            if (*stream == nullptr) *stream = device;
            if (::SetHandleInformation(*stream, HANDLE_FLAG_INHERIT,
                                       HANDLE_FLAG_INHERIT) == 0)
                return failed("cannot pass a stream to a program");
        }

        Handle job(::CreateJobObjectW(nullptr, nullptr));
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits{};
        limits.BasicLimitInformation.LimitFlags =
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if (job == nullptr || ::SetInformationJobObject(
                                  job.get(), JobObjectExtendedLimitInformation,
                                  &limits, sizeof(limits)) == 0)
            return failed("cannot make a job object");

        dftracer::utils::dstd::String text;
        append_quoted(text, path);
        for (const auto& arg : args) append_quoted(text, arg);
        dftracer::utils::dstd::Vector<wchar_t> line;
        PROCESS_INFORMATION started{};
        DWORD error = dftracer::utils::dstd::internal::widen(text, line);
        // It runs only when the job has it, so that it starts nothing outside.
        if (error == 0)
            error = dftracer::utils::dstd::internal::start_program(
                nullptr, line.data(), nullptr, flags | CREATE_SUSPENDED,
                streams, started);
        if (error != 0) return failed(path, error);
        process_.reset(started.hProcess);
        id_ = started.dwProcessId;
        const Handle thread(started.hThread);
        if (::AssignProcessToJobObject(job.get(), process_.get()) == 0 ||
            ::ResumeThread(thread.get()) == static_cast<DWORD>(-1)) {
            failed("cannot run a program in its job object");
            end();
            process_.reset();
            return false;
        }
        job_ = std::move(job);
        return true;
    }

    bool is_started() const { return process_ != nullptr; }
    DWORD id() const { return id_; }
    HANDLE process() const { return process_.get(); }
    bool ends_within(DWORD ms) const {
        return ::WaitForSingleObject(process_.get(), ms) == WAIT_OBJECT_0;
    }
    /// Ends it, when it runs, and all that it started.
    void end() {
        if (process_ == nullptr) return;
        ::TerminateProcess(process_.get(), 1);
        job_.reset();
        ::WaitForSingleObject(process_.get(), INFINITE);
    }

   private:
    Handle job_;
    Handle process_;
    DWORD id_ = 0;
};

/// Where an output stream of a new program goes.
enum class Stream { Nothing, Ours, Captured };

/// A program that runs beside this one, and the pipe of its output.
class CapturedProgram {
   public:
    template <class Args>
    bool start(std::string_view path, const Args& args, Stream out,
               Stream err) {
        HANDLE from_child = nullptr;
        HANDLE to_us = nullptr;
        if (::CreatePipe(&from_child, &to_us, nullptr, 1 << 16) == 0)
            return failed("cannot make a pipe");
        output_.reset(from_child);
        const Handle write_end(to_us);
        const auto handle_of = [&](Stream stream, DWORD ours) -> HANDLE {
            if (stream == Stream::Captured) return to_us;
            return stream == Stream::Ours ? ::GetStdHandle(ours) : nullptr;
        };
        return program_.start(path, args,
                              {.output = handle_of(out, STD_OUTPUT_HANDLE),
                               .error = handle_of(err, STD_ERROR_HANDLE)});
    }

    /// The wait status, or -1 when it did not start. After @p timeout_ms, when
    /// not 0, it ends by SIGKILL (9). @p captured gets the streams that are
    /// Captured, without '\r'. @p peak_bytes gets the most memory that it held.
    template <class Text>
    int wait(unsigned timeout_ms, Text* captured,
             std::uint64_t* peak_bytes = nullptr) {
        // How abort() of the C library ends a program that handles no SIGABRT.
        constexpr DWORD FAIL_FAST = 0xC0000409;
        if (!program_.is_started()) return -1;
        std::thread reader([&] {
            char chunk[512];
            DWORD got = 0;
            while (::ReadFile(output_.get(), chunk, sizeof(chunk), &got,
                              nullptr) != 0) {
                if (captured == nullptr) continue;
                for (const char c : std::string_view(chunk, got))
                    if (c != '\r') captured->push_back(c);
            }
        });
        const bool is_done =
            program_.ends_within(timeout_ms != 0 ? timeout_ms : INFINITE);
        // What it started can hold the pipe open.
        program_.end();
        reader.join();
        if (!is_done) return SIGKILL;
        DWORD code = 0;
        PROCESS_MEMORY_COUNTERS memory{};
        memory.cb = sizeof(memory);
        if (::GetExitCodeProcess(program_.process(), &code) == 0 ||
            (peak_bytes != nullptr &&
             ::K32GetProcessMemoryInfo(program_.process(), &memory,
                                       sizeof(memory)) == 0)) {
            failed("cannot ask how a program ended");
            return -1;
        }
        if (peak_bytes != nullptr) *peak_bytes = memory.PeakWorkingSetSize;
        if (code == ABORTED || code == FAIL_FAST) return SIGABRT;
        // A system error such as an access violation has the high bits set.
        if (code > 0xff) return SIGSEGV;
        if (code > SIGNAL_EXIT_BASE && code < SIGNAL_EXIT_BASE + 32)
            return static_cast<int>(code) - SIGNAL_EXIT_BASE;
        return static_cast<int>(code) << 8;
    }

   private:
    Handle output_;
    Program program_;
};

/// Runs @p path with @p args and gives what CapturedProgram::wait() gives.
template <class Args, class Text>
int run_program(std::string_view path, const Args& args, unsigned timeout_ms,
                Stream out, Stream err, Text* captured,
                std::uint64_t* peak_bytes = nullptr) {
    CapturedProgram program;
    program.start(path, args, out, err);
    return program.wait(timeout_ms, captured, peak_bytes);
}

}  // namespace unix_process

#endif

#endif  // DFTRACER_UTILS_TESTS_UNIX_PROCESS_H
