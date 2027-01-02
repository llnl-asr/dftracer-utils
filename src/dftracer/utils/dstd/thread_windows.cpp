// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/thread.h>
#include <process.h>
#include <windows.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <limits>

namespace dftracer::utils::dstd {

namespace {

// Only address space: a page of it costs memory once the thread touches it.
constexpr std::size_t DEFAULT_STACK_BYTES = std::size_t{8} << 20;

HANDLE handle_of(std::uintptr_t handle) noexcept {
    return reinterpret_cast<HANDLE>(handle);
}

// A group holds 64 processors at most, and Windows 10 keeps the threads of a
// process in one. Gives each new thread to the next processor in turn.
void join_next_group() noexcept {
    const WORD groups = ::GetActiveProcessorGroupCount();
    const DWORD processors = ::GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
    if (groups < 2 || processors == 0) return;
    static std::atomic<unsigned> started{0};
    unsigned turn =
        started.fetch_add(1, std::memory_order_relaxed) % processors;
    for (WORD group = 0; group < groups; ++group) {
        const DWORD count = ::GetActiveProcessorCount(group);
        if (turn < count) {
            GROUP_AFFINITY all{};
            all.Mask = ~KAFFINITY{0} >> (64 - count);
            all.Group = group;
            (void)::SetThreadGroupAffinity(::GetCurrentThread(), &all, nullptr);
            return;
        }
        turn -= count;
    }
}

}  // namespace

// Every processor group: std::thread counts only the one of the caller, and
// Thread::entry spreads the threads over all of them.
unsigned Thread::hardware_concurrency() noexcept {
    return ::GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
}

bool Thread::Id::operator==(const Id& other) const noexcept {
    return set_ == other.set_ && id_ == other.id_;
}

Thread::Id Thread::id() const noexcept {
    return joinable_ ? Id(::GetThreadId(handle_of(handle_))) : Id();
}

Thread::Id Thread::current_id() noexcept { return Id(::GetCurrentThreadId()); }

void Thread::join() noexcept {
    if (!joinable_) return;
    joinable_ = false;
    (void)::WaitForSingleObject(handle_of(handle_), INFINITE);
    (void)::CloseHandle(handle_of(handle_));
}

void Thread::detach() noexcept {
    if (!joinable_) return;
    joinable_ = false;
    (void)::CloseHandle(handle_of(handle_));
}

void Thread::set_current_name(StringView name) noexcept {
    wchar_t wide[NAME_MAX_BYTES + 1];
    const int bytes = static_cast<int>(std::min(name.size(), NAME_MAX_BYTES));
    const int size = ::MultiByteToWideChar(CP_UTF8, 0, name.data(), bytes, wide,
                                           static_cast<int>(NAME_MAX_BYTES));
    wide[size] = L'\0';
    (void)::SetThreadDescription(::GetCurrentThread(), wide);
}

unsigned __stdcall Thread::entry(void* raw) {
    join_next_group();
    run_start(raw);
    return 0;
}

int Thread::create_native(void* raw, std::size_t stack_size) noexcept {
    const std::size_t stack =
        stack_size != 0 ? stack_size : DEFAULT_STACK_BYTES;
    if (stack > std::numeric_limits<unsigned>::max()) return EINVAL;
    handle_ = ::_beginthreadex(nullptr, static_cast<unsigned>(stack), &entry,
                               raw, STACK_SIZE_PARAM_IS_A_RESERVATION, nullptr);
    return handle_ != 0 ? 0 : errno;
}

}  // namespace dftracer::utils::dstd
