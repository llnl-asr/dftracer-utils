// SPDX-License-Identifier: MIT
#include <corecrt_startup.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/heap_system.h>
#include <dftracer/utils/memory/os_thread.h>
#include <windows.h>

#include <atomic>
#include <cstdlib>
#include <mutex>

namespace dftracer::utils::memory::detail {

namespace {

// What waits on a timer counts in steps of 100 ns.
constexpr std::uint64_t TIMER_STEP_NS = 100;

// A thread pushes its node here and never waits.
std::atomic<ThreadEnd*> g_new_nodes{nullptr};
// The nodes that were looked at, longest ago first. Guarded by g_nodes_lock.
Mutex g_nodes_lock;
ThreadEnd* g_first = nullptr;
ThreadEnd* g_last = nullptr;

void append(ThreadEnd* node) noexcept {
    node->next = nullptr;
    (g_last != nullptr ? g_last->next : g_first) = node;
    g_last = node;
}

std::atomic<bool> g_pinned{false};

// No FreeLibrary() unloads the DLL of this code after it. Never call it inside
// a Once: it takes the loader lock, and a thread in a DllMain holds that lock
// while it waits for the Once.
bool pin_this_library() noexcept {
    if (g_pinned.load(std::memory_order_relaxed)) return true;
    HMODULE module = nullptr;
    if (::GetModuleHandleExW(
            GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS |
                GET_MODULE_HANDLE_EX_FLAG_PIN,
            reinterpret_cast<const wchar_t*>(&pin_this_library), &module) == 0)
        return false;
    g_pinned.store(true, std::memory_order_relaxed);
    return true;
}

// No header of the SDK declares it. Found at load, as a guard of a static could
// belong to an ended thread later.
using IsShutdown = BOOLEAN(NTAPI*)();
const IsShutdown g_is_shutdown =
    reinterpret_cast<IsShutdown>(reinterpret_cast<void*>(::GetProcAddress(
        ::GetModuleHandleW(L"ntdll.dll"), "RtlDllShutdownInProgress")));

ThreadEnd* take_first() noexcept {
    ThreadEnd* node = g_first;
    if (node == nullptr) return nullptr;
    g_first = node->next;
    if (g_first == nullptr) g_last = nullptr;
    return node;
}

}  // namespace

static_assert(sizeof(INIT_ONCE) == sizeof(void*));
static_assert(sizeof(SRWLOCK) == sizeof(void*));

void Once::run(void (*fn)()) noexcept {
    (void)::InitOnceExecuteOnce(
        reinterpret_cast<PINIT_ONCE>(&state_),
        [](PINIT_ONCE, void* raw, void**) -> BOOL {
            (*static_cast<void (**)()>(raw))();
            return TRUE;
        },
        &fn, nullptr);
}

void Mutex::lock() noexcept {
    ::AcquireSRWLockExclusive(reinterpret_cast<PSRWLOCK>(&state_));
}
bool Mutex::try_lock() noexcept {
    return ::TryAcquireSRWLockExclusive(reinterpret_cast<PSRWLOCK>(&state_)) !=
           0;
}
void Mutex::unlock() noexcept {
    ::ReleaseSRWLockExclusive(reinterpret_cast<PSRWLOCK>(&state_));
}

bool others_were_ended() noexcept {
    return g_is_shutdown != nullptr && g_is_shutdown() != 0;
}

// Once ExitProcess() has begun, the system keeps its status over that of a
// second one.
void end_process(int status) noexcept {
    (void)::TerminateProcess(::GetCurrentProcess(), static_cast<UINT>(status));
    ::_Exit(status);
}

void yield_thread() noexcept {
    if (others_were_ended()) {
        if (exit_check_enabled())
            write_all(
                "dftracer-utils memory: the exit check ends here, as an ended "
                "thread held a lock\n");
        // The system ends a process that waits for a lock now, and only that
        // way keeps its status.
        static SRWLOCK lock = SRWLOCK_INIT;
        ::AcquireSRWLockExclusive(&lock);
        ::AcquireSRWLockExclusive(&lock);
    }
    (void)::SwitchToThread();
}

// Sleep() rounds up to the tick of the system, up to 16 ms.
void sleep_thread(std::uint64_t ns) noexcept {
    HANDLE timer = ::CreateWaitableTimerExW(
        nullptr, nullptr, CREATE_WAITABLE_TIMER_HIGH_RESOLUTION,
        TIMER_ALL_ACCESS);
    LARGE_INTEGER due{};
    due.QuadPart = -static_cast<LONGLONG>(ns / TIMER_STEP_NS);
    if (timer == nullptr ||
        ::SetWaitableTimer(timer, &due, 0, nullptr, nullptr, FALSE) == 0) {
        ::Sleep(1);
    } else {
        (void)::WaitForSingleObject(timer, INFINITE);
    }
    if (timer != nullptr) (void)::CloseHandle(timer);
}

// The table of the process, not the one of this DLL: that one runs when the
// DLL detaches, after the system ended the other threads, which can have held a
// lock. The pin keeps @p fn there until then.
bool at_process_exit(void (*fn)()) noexcept {
    return pin_this_library() && ::_crt_atexit(fn) == 0;
}

bool at_library_end(void (*fn)()) noexcept {
    return pin_this_library() && std::atexit(fn) == 0;
}

bool ThreadEndHook::install() noexcept { return true; }

// The heaps and the watched threads belong to the process, so the DLL that
// knows them stays too.
bool ThreadEndHook::watch(ThreadEnd& node, void* arg) noexcept {
    if (!pin_this_library()) return false;
    const HANDLE self = ::GetCurrentProcess();
    if (::DuplicateHandle(self, ::GetCurrentThread(), self, &node.thread,
                          SYNCHRONIZE, FALSE, 0) == 0)
        return false;
    node.end = end_;
    node.arg = arg;
    ThreadEnd* head = g_new_nodes.load(std::memory_order_relaxed);
    do {
        node.next = head;
    } while (!g_new_nodes.compare_exchange_weak(
        head, &node, std::memory_order_release, std::memory_order_relaxed));
    return true;
}

bool collect_ended_threads(std::size_t looks) noexcept {
    // The end function of a thread that was stopped in the middle of a change
    // would work on half of it.
    if (others_were_ended()) return false;
    const bool is_full = looks == ALL_THREADS;
    std::unique_lock<Mutex> lock(g_nodes_lock, std::defer_lock);
    // Held while the hooks run, so who waits for it finds what they gave back.
    // A hook may not wait for a thread that can wait here.
    if (is_full) {
        lock.lock();
    } else if (!lock.try_lock()) {
        return false;
    }
    ThreadEnd* node = g_new_nodes.exchange(nullptr, std::memory_order_acquire);
    while (node != nullptr) {
        ThreadEnd* next = node->next;
        append(node);
        node = next;
    }
    bool has_ended = false;
    ThreadEnd* const last = g_last;
    while (looks-- > 0 && (node = take_first()) != nullptr) {
        const bool is_last = node == last;
        // The handle is signaled only after all code of the thread ran.
        if (::WaitForSingleObject(node->thread, 0) == WAIT_OBJECT_0) {
            // Read first: the end gives the node to the next thread.
            const ThreadEnd ended = *node;
            (void)::CloseHandle(ended.thread);
            ended.end(ended.arg);
            has_ended = true;
        } else {
            append(node);
        }
        if (is_last) break;
    }
    // Another thread can have run a hook just before the lock.
    return is_full || has_ended;
}

}  // namespace dftracer::utils::memory::detail
