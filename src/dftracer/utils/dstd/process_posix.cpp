// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/process.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/scoped_fd.h>
#include <dftracer/utils/dstd/vector.h>
#include <fcntl.h>
#include <signal.h>
#include <spawn.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <mutex>
#include <utility>

extern char** environ;

namespace dftracer::utils::dstd {

bool process_is_alive(std::uint64_t pid) noexcept {
    if (pid == 0 || pid > INT32_MAX) return false;
    if (::kill(static_cast<pid_t>(pid), 0) == 0) return true;
    return errno != ESRCH;
}

namespace internal {

namespace {

struct Pipe {
    ScopedFd read;
    ScopedFd write;
};

// Both ends close in a program that this process starts.
Result<Pipe> make_pipe() {
    int fds[2];
#if defined(__APPLE__)
    const int made = ::pipe(fds);
#else
    const int made = ::pipe2(fds, O_CLOEXEC);
#endif
    if (made != 0) return errno_error(errno, "cannot make a pipe");
    Pipe pipe{ScopedFd(fds[0]), ScopedFd(fds[1])};
    // A process with a closed standard stream gets its number here, and a dup2
    // of an end onto itself would leave it closed in the program.
    for (ScopedFd* end : {&pipe.read, &pipe.write}) {
        if (end->get() <= STDERR_FILENO)
            end->reset(::fcntl(end->get(), F_DUPFD_CLOEXEC, STDERR_FILENO + 1));
        if (!end->valid() || ::fcntl(end->get(), F_SETFD, FD_CLOEXEC) != 0)
            return errno_error(errno, "cannot make a pipe");
    }
    return pipe;
}

Vector<String> environment_with(Span<const EnvVar> changes) {
    Vector<String> all;
    for (char** it = environ; it != nullptr && *it != nullptr; ++it) {
        const StringView entry(*it);
        const StringView name = entry.substr(0, entry.find('='));
        if (std::none_of(changes.begin(), changes.end(),
                         [&](const EnvVar& v) { return v.name == name; }))
            all.emplace_back(entry);
    }
    for (const EnvVar& v : changes)
        all.push_back(fmt<"{}={}">(v.name, v.value));
    return all;
}

int spawn(pid_t& child, char* const* argv, char* const* envp, int output) {
    posix_spawn_file_actions_t actions;
    int error = ::posix_spawn_file_actions_init(&actions);
    if (error != 0) return error;
    for (const int stream : {STDOUT_FILENO, STDERR_FILENO})
        if (error == 0)
            error =
                ::posix_spawn_file_actions_adddup2(&actions, output, stream);
    if (error == 0)
        error = ::posix_spawn(&child, argv[0], &actions, nullptr, argv, envp);
    ::posix_spawn_file_actions_destroy(&actions);
    return error;
}

struct Started {
    ScopedFd output;
    pid_t id = -1;
};

Result<Started> start(StringView path, char* const* argv, char* const* envp) {
#if defined(__APPLE__)
    // Without pipe2, a start on another thread could inherit a pipe that is
    // not yet marked to close.
    static std::mutex starts;
    const std::lock_guard<std::mutex> lock(starts);
#endif
    auto pipe = make_pipe();
    if (!pipe) return pipe.error();
    Started program{std::move(pipe->read)};
    const int error = spawn(program.id, argv, envp, pipe->write.get());
    if (error != 0) return errno_error(error, path);
    return program;
}

}  // namespace

std::uint64_t process_id() noexcept {
    return static_cast<std::uint64_t>(::getpid());
}

Result<ProgramResult> run_program(CStringView path,
                                  Span<const CStringView> args,
                                  Span<const EnvVar> env) {
    // posix_spawn takes char* const* and changes none of the strings.
    Vector<char*> argv;
    argv.reserve(args.size() + 2);
    argv.push_back(const_cast<char*>(path.c_str()));
    for (const CStringView arg : args)
        argv.push_back(const_cast<char*>(arg.c_str()));
    argv.push_back(nullptr);

    Vector<String> variables = environment_with(env);
    Vector<char*> envp;
    envp.reserve(variables.size() + 1);
    for (String& variable : variables) envp.push_back(variable.data());
    envp.push_back(nullptr);

    auto program = start(path, argv.data(), envp.data());
    if (!program) return program.error();
    ProgramResult result{};
    const int not_read = read_to_end(program->output.get(), result.output);
    program->output.reset();
    int status = 0;
    while (::waitpid(program->id, &status, 0) < 0)
        if (errno != EINTR) return errno_error(errno, path);
    if (not_read != 0) return errno_error(not_read, path);

    const bool is_killed = WIFSIGNALED(status);
    result.end = is_killed ? ProgramEnd::Killed : ProgramEnd::Exited;
    result.code = is_killed ? WTERMSIG(status) : WEXITSTATUS(status);
    return result;
}

}  // namespace internal

}  // namespace dftracer::utils::dstd
