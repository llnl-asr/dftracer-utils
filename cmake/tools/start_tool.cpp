// SPDX-License-Identifier: MIT
// Starts the tool of the same name in the site-packages of its Python. A wheel
// puts one copy for each tool in the Scripts folder. The tools stay beside
// their DLL, because Windows has no link or rpath that would find it.
#include <windows.h>

#include <algorithm>
#include <clocale>
#include <cstddef>
#include <cstdio>
#include <memory>
#include <string>
#include <utility>

namespace {

/// The file of this program, or an empty text.
std::wstring own_path() {
    std::wstring path(MAX_PATH, L'\0');
    for (;;) {
        const DWORD size = ::GetModuleFileNameW(
            nullptr, path.data(), static_cast<DWORD>(path.size()));
        if (size < path.size()) {
            path.resize(size);
            return path;
        }
        path.resize(path.size() * 2);
    }
}

// The command line after the name of the program, as the caller wrote it.
const wchar_t* arguments() {
    const wchar_t* text = ::GetCommandLineW();
    bool is_quoted = false;
    for (; *text != L'\0'; ++text) {
        if (*text == L'"')
            is_quoted = !is_quoted;
        else if (!is_quoted && (*text == L' ' || *text == L'\t'))
            break;
    }
    return text;
}

bool is_file(const std::wstring& path) {
    const DWORD attributes = ::GetFileAttributesW(path.c_str());
    return attributes != INVALID_FILE_ATTRIBUTES &&
           (attributes & FILE_ATTRIBUTE_DIRECTORY) == 0;
}

/// A path of MAX_PATH characters or more needs a prefix that lifts the limit.
std::wstring with_long_prefix(std::wstring path) {
    if (path.size() < MAX_PATH || path.starts_with(LR"(\\?\)")) return path;
    if (path.starts_with(LR"(\\)")) return LR"(\\?\UNC)" + path.substr(1);
    return LR"(\\?\)" + path;
}

/// A job that ends its processes when the last handle to it closes, or null.
HANDLE make_job() {
    const HANDLE job = ::CreateJobObjectW(nullptr, nullptr);
    if (job == nullptr) return nullptr;
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits{};
    limits.BasicLimitInformation.LimitFlags =
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE |
        JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK;
    if (::SetInformationJobObject(job, JobObjectExtendedLimitInformation,
                                  &limits, sizeof(limits)))
        return job;
    ::CloseHandle(job);
    return nullptr;
}

/// Starts @p tool in @p job from its first instruction.
bool start_in(HANDLE job, const std::wstring& tool, std::wstring command,
              STARTUPINFOEXW startup, PROCESS_INFORMATION& process) {
    SIZE_T size = 0;
    ::InitializeProcThreadAttributeList(nullptr, 1, 0, &size);
    const auto storage = std::make_unique<std::max_align_t[]>(
        size / sizeof(std::max_align_t) + 1);
    startup.lpAttributeList =
        reinterpret_cast<LPPROC_THREAD_ATTRIBUTE_LIST>(storage.get());
    if (!::InitializeProcThreadAttributeList(startup.lpAttributeList, 1, 0,
                                             &size))
        return false;
    const bool has_started =
        ::UpdateProcThreadAttribute(startup.lpAttributeList, 0,
                                    PROC_THREAD_ATTRIBUTE_JOB_LIST, &job,
                                    sizeof(job), nullptr, nullptr) &&
        ::CreateProcessW(tool.c_str(), command.data(), nullptr, nullptr, TRUE,
                         EXTENDED_STARTUPINFO_PRESENT, nullptr, nullptr,
                         &startup.StartupInfo, &process);
    ::DeleteProcThreadAttributeList(startup.lpAttributeList);
    return has_started;
}

// The tool gets the same Ctrl-C and decides when this process ends.
BOOL WINAPI keep_waiting(DWORD) { return TRUE; }

}  // namespace

int main() {
    std::setlocale(LC_ALL, ".UTF-8");
    const std::wstring self = own_path();
    const std::size_t name = self.find_last_of(L'\\');
    const std::size_t scripts = name == std::wstring::npos || name == 0
                                    ? std::wstring::npos
                                    : self.find_last_of(L'\\', name - 1);
    if (scripts == std::wstring::npos) {
        std::fwprintf(stderr, L"%ls is not in the Scripts folder of a Python\n",
                      self.c_str());
        return 1;
    }
    const std::wstring prefix = self.substr(0, scripts);
    std::wstring folder = L"" TOOL_FOLDER;
    std::replace(folder.begin(), folder.end(), L'/', L'\\');
    std::wstring tool;
    // A prefix or venv has Lib, and the folder of one user has not.
    for (const wchar_t* packages :
         {L"\\Lib\\site-packages\\", L"\\site-packages\\"}) {
        std::wstring path =
            with_long_prefix(prefix + packages + folder + self.substr(name));
        if (is_file(path)) {
            tool = std::move(path);
            break;
        }
    }
    if (tool.empty()) {
        std::fwprintf(stderr, L"%ls: no %ls%ls in the site-packages of %ls\n",
                      self.c_str(), folder.c_str(), self.substr(name).c_str(),
                      prefix.c_str());
        return 1;
    }

    std::wstring command = L'"' + tool + L'"' + arguments();
    STARTUPINFOEXW startup{};
    ::GetStartupInfoW(&startup.StartupInfo);
    startup.StartupInfo.cb = sizeof(startup);
    PROCESS_INFORMATION process{};
    ::SetConsoleCtrlHandler(keep_waiting, TRUE);
    // The tool ends with this process, also when a caller kills only this one.
    const HANDLE job = make_job();
    if (job == nullptr || !start_in(job, tool, command, startup, process)) {
        // A job around this one can refuse a second one.
        startup.StartupInfo.cb = sizeof(startup.StartupInfo);
        if (!::CreateProcessW(tool.c_str(), command.data(), nullptr, nullptr,
                              TRUE, 0, nullptr, nullptr, &startup.StartupInfo,
                              &process)) {
            std::fwprintf(stderr, L"cannot start %ls: error %lu\n",
                          tool.c_str(), ::GetLastError());
            return 1;
        }
    }
    ::WaitForSingleObject(process.hProcess, INFINITE);
    DWORD code = 1;
    ::GetExitCodeProcess(process.hProcess, &code);
    return static_cast<int>(code);
}
