// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/process.h>
#include <dftracer/utils/dstd/process_internal.h>
#include <dftracer/utils/dstd/vector.h>
#include <lmcons.h>
#include <psapi.h>
#include <windows.h>

#include <algorithm>
#include <cstdint>
#include <cwchar>
#include <iterator>
#include <utility>

namespace dftracer::utils::dstd {

bool process_is_alive(std::uint64_t pid) noexcept {
    if (!internal::is_process_id(pid)) return false;
    HANDLE process = ::OpenProcess(SYNCHRONIZE, FALSE, static_cast<DWORD>(pid));
    // Any other error leaves it open, so the process counts as alive.
    if (process == nullptr) return ::GetLastError() != ERROR_INVALID_PARAMETER;
    // The id stays taken while anyone holds the process open.
    const bool ended = ::WaitForSingleObject(process, 0) == WAIT_OBJECT_0;
    (void)::CloseHandle(process);
    return !ended;
}

namespace internal {

namespace {

/// Closes a handle that is no file.
class ScopedHandle {
   public:
    ScopedHandle() = default;
    ScopedHandle(const ScopedHandle&) = delete;
    ScopedHandle& operator=(const ScopedHandle&) = delete;
    ~ScopedHandle() { reset(); }

    void reset() noexcept {
        if (handle_ != nullptr) (void)::CloseHandle(handle_);
        handle_ = nullptr;
    }
    HANDLE* out() noexcept { return &handle_; }
    HANDLE get() const noexcept { return handle_; }

   private:
    HANDLE handle_ = nullptr;
};

/// The name in "NAME=value". The name of a drive's folder starts with a '='.
Span<const wchar_t> name_of(Span<const wchar_t> entry) noexcept {
    const auto equals = std::find(entry.begin() + 1, entry.end(), L'=');
    return entry.subspan(0, static_cast<std::size_t>(equals - entry.begin()));
}

/// Compares two names without regard to case, as the system does. Gives one of
/// the CSTR_ results.
int compare_names(Span<const wchar_t> a, Span<const wchar_t> b) noexcept {
    const auto first = name_of(a);
    const auto second = name_of(b);
    return ::CompareStringOrdinal(first.data(), static_cast<int>(first.size()),
                                  second.data(),
                                  static_cast<int>(second.size()), TRUE);
}

/// The variables of this process with @p changes, as one block for
/// CreateProcessW, which wants it sorted. Returns 0 or a GetLastError code.
DWORD environment_with(Span<const EnvVar> changes, Vector<wchar_t>& out) {
    Vector<Vector<wchar_t>> changed(changes.size());
    Vector<Span<const wchar_t>> entries;
    for (std::size_t i = 0; i < changes.size(); ++i) {
        const DWORD error =
            widen(fmt<"{}={}">(changes[i].name, changes[i].value), changed[i]);
        if (error != 0) return error;
        entries.push_back(changed[i]);
    }
    wchar_t* const block = ::GetEnvironmentStringsW();
    if (block == nullptr) return ::GetLastError();
    for (const wchar_t* entry = block; *entry != L'\0';) {
        const std::size_t size = std::wcslen(entry) + 1;
        const Span<const wchar_t> own(entry, size);
        if (std::none_of(changed.begin(), changed.end(),
                         [&](const auto& change) {
                             return compare_names(own, change) == CSTR_EQUAL;
                         }))
            entries.push_back(own);
        entry += size;
    }
    std::sort(entries.begin(), entries.end(), [](const auto& a, const auto& b) {
        return compare_names(a, b) == CSTR_LESS_THAN;
    });
    for (const auto& entry : entries)
        out.insert(out.end(), entry.begin(), entry.end());
    (void)::FreeEnvironmentStringsW(block);
    out.push_back(L'\0');
    return 0;
}

/// Appends all that comes out of @p pipe. Returns 0 or a GetLastError code.
DWORD read_pipe(HANDLE pipe, String& out) {
    char chunk[64 * 1024];
    for (;;) {
        DWORD got = 0;
        if (!::ReadFile(pipe, chunk, sizeof(chunk), &got, nullptr)) {
            const DWORD error = ::GetLastError();
            return error == ERROR_BROKEN_PIPE ? 0 : error;
        }
        out.append(chunk, got);
    }
}

StringView fault_name(DWORD status) noexcept {
    // Not in the headers that windows.h includes.
    constexpr DWORD HEAP_CORRUPTION = 0xC0000374;
    constexpr DWORD FAIL_FAST = 0xC0000409;
    constexpr DWORD DLL_NOT_FOUND = 0xC0000135;
    switch (status) {
        case EXCEPTION_ACCESS_VIOLATION:
            return "access violation";
        case EXCEPTION_ILLEGAL_INSTRUCTION:
            return "illegal instruction";
        case EXCEPTION_INT_DIVIDE_BY_ZERO:
            return "integer division by zero";
        case EXCEPTION_STACK_OVERFLOW:
            return "stack overflow";
        case CONTROL_C_EXIT:
            return "Ctrl-C";
        case HEAP_CORRUPTION:
            return "heap corruption";
        case FAIL_FAST:
            return "fail fast";
        case DLL_NOT_FOUND:
            return "a library is missing";
        default:
            return "unknown status";
    }
}

}  // namespace

void append_quoted(String& line, StringView arg) {
    if (!line.empty()) line.push_back(' ');
    if (!arg.empty() && arg.find_first_of(" \t\n\v\"") == StringView::npos) {
        line.append(arg);
        return;
    }
    line.push_back('"');
    // A backslash is itself, except before a quote.
    std::size_t backslashes = 0;
    for (const char c : arg) {
        if (c == '"') line.append(backslashes + 1, '\\');
        backslashes = c == '\\' ? backslashes + 1 : 0;
        line.push_back(c);
    }
    line.append(backslashes, '\\');
    line.push_back('"');
}

DWORD start_program(const wchar_t* path, wchar_t* line, wchar_t* environment,
                    DWORD flags, const ProgramStreams& streams,
                    PROCESS_INFORMATION& started) {
    SIZE_T room = 0;
    (void)::InitializeProcThreadAttributeList(nullptr, 1, 0, &room);
    Vector<std::uint64_t> storage(room / sizeof(std::uint64_t) + 1);
    STARTUPINFOEXW setup{};
    setup.StartupInfo.cb = sizeof(setup);
    setup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    setup.StartupInfo.hStdInput = streams.input;
    setup.StartupInfo.hStdOutput = streams.output;
    setup.StartupInfo.hStdError = streams.error;
    setup.lpAttributeList =
        reinterpret_cast<LPPROC_THREAD_ATTRIBUTE_LIST>(storage.data());
    // The system refuses a list that names a handle twice.
    HANDLE inherited[3];
    HANDLE* end = inherited;
    for (HANDLE stream : {streams.input, streams.output, streams.error})
        if (stream != nullptr && std::find(inherited, end, stream) == end)
            *end++ = stream;
    if (!::InitializeProcThreadAttributeList(setup.lpAttributeList, 1, 0,
                                             &room))
        return ::GetLastError();
    DWORD error = 0;
    if ((end != inherited &&
         !::UpdateProcThreadAttribute(
             setup.lpAttributeList, 0, PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
             inherited,
             static_cast<std::size_t>(end - inherited) * sizeof(HANDLE),
             nullptr, nullptr)) ||
        !::CreateProcessW(
            path, line, nullptr, nullptr, end != inherited,
            flags | CREATE_UNICODE_ENVIRONMENT | EXTENDED_STARTUPINFO_PRESENT,
            environment, nullptr, &setup.StartupInfo, &started))
        error = ::GetLastError();
    ::DeleteProcThreadAttributeList(setup.lpAttributeList);
    return error;
}

bool is_process_id(std::uint64_t pid) noexcept {
    return pid != 0 && pid <= UINT32_MAX;
}

std::uint64_t process_id() noexcept { return ::GetCurrentProcessId(); }

String program_path() { return module_file(nullptr); }

std::uint64_t peak_memory_bytes() noexcept {
    PROCESS_MEMORY_COUNTERS counters{};
    if (!::GetProcessMemoryInfo(::GetCurrentProcess(), &counters,
                                sizeof(counters)))
        return 0;
    return counters.PeakWorkingSetSize;
}

// The files here are handles, which have no limit but memory.
std::uint64_t raise_open_file_limit() noexcept { return NO_OPEN_FILE_LIMIT; }

std::uint64_t free_open_files(std::uint64_t enough) noexcept { return enough; }

std::uint64_t file_size_limit() noexcept { return UINT64_MAX; }

String host_name() {
    wchar_t name[256];
    DWORD size = static_cast<DWORD>(std::size(name));
    // Two machines can share a shorter name, and all nodes of a cluster one
    // that is not physical.
    if (!::GetComputerNameExW(ComputerNamePhysicalDnsFullyQualified, name,
                              &size))
        return {};
    return narrow(name, size);
}

String boot_id() {
    wchar_t machine[64];
    DWORD machine_size = sizeof(machine);
    DWORD count = 0;
    DWORD count_size = sizeof(count);
    // The kernel adds one to the count at each start, so two machines can have
    // the same count.
    if (::RegGetValueW(HKEY_LOCAL_MACHINE, L"SOFTWARE\\Microsoft\\Cryptography",
                       L"MachineGuid", RRF_RT_REG_SZ, nullptr, machine,
                       &machine_size) != ERROR_SUCCESS ||
        ::RegGetValueW(HKEY_LOCAL_MACHINE,
                       L"SYSTEM\\CurrentControlSet\\Control\\Session Manager\\"
                       L"Memory Management\\PrefetchParameters",
                       L"BootId", RRF_RT_REG_DWORD, nullptr, &count,
                       &count_size) != ERROR_SUCCESS ||
        machine[0] == L'\0')
        return {};
    return fmt<"{}-{}">(narrow(machine, std::wcslen(machine)),
                        static_cast<std::uint32_t>(count));
}

String user_name() {
    wchar_t name[UNLEN + 1];
    DWORD size = static_cast<DWORD>(std::size(name));
    // The size it gives counts the final '\0'.
    if (!::GetUserNameW(name, &size) || size == 0) return {};
    return narrow(name, size - 1);
}

void ignore_closed_pipes() noexcept {}

String kill_reason(int code) {
    const auto status = static_cast<DWORD>(code);
    return fmt<"status 0x{:08X} ({})">(static_cast<std::uint32_t>(status),
                                       fault_name(status));
}

Result<ProgramResult> run_program(CStringView path,
                                  Span<const CStringView> args,
                                  Span<const EnvVar> env) {
    String text;
    append_quoted(text, path);
    for (const CStringView arg : args) append_quoted(text, arg);
    const WidePath program(path);
    Vector<wchar_t> line;
    Vector<wchar_t> environment;
    DWORD error = program.error();
    if (error == 0) error = widen(text, line);
    if (error == 0 && !env.empty()) error = environment_with(env, environment);
    if (error != 0) return windows_error(error, path);

    ScopedHandle read;
    ScopedHandle write;
    SECURITY_ATTRIBUTES inherited{sizeof(inherited), nullptr, TRUE};
    if (!::CreatePipe(read.out(), write.out(), &inherited, 0) ||
        !::SetHandleInformation(read.get(), HANDLE_FLAG_INHERIT, 0))
        return windows_error(::GetLastError(), "cannot make a pipe");
    PROCESS_INFORMATION started{};
    error =
        start_program(program.c_str(), line.data(),
                      environment.empty() ? nullptr : environment.data(), 0,
                      {.output = write.get(), .error = write.get()}, started);
    if (error != 0) return windows_error(error, path);
    (void)::CloseHandle(started.hThread);
    ScopedHandle process;
    *process.out() = started.hProcess;
    write.reset();

    ProgramResult result{};
    error = read_pipe(read.get(), result.output);
    // A program that still writes after a failed read must not wait for ever.
    read.reset();
    (void)::WaitForSingleObject(process.get(), INFINITE);
    DWORD code = 0;
    if (!::GetExitCodeProcess(process.get(), &code) && error == 0)
        error = ::GetLastError();
    if (error != 0) return windows_error(error, path);
    // A process that dies of a fault ends with the status of the fault, whose
    // two high bits are set.
    constexpr DWORD FAULT_BITS = 0xC0000000;
    result.end = (code & FAULT_BITS) == FAULT_BITS ? ProgramEnd::Killed
                                                   : ProgramEnd::Exited;
    result.code = static_cast<int>(code);
    return result;
}

}  // namespace internal

}  // namespace dftracer::utils::dstd
