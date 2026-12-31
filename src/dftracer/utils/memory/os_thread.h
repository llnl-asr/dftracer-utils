// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_OS_THREAD_H
#define DFTRACER_UTILS_MEMORY_OS_THREAD_H

#ifndef _WIN32
#include <pthread.h>

#include <cstdlib>
#endif

#include <cstddef>
#include <cstdint>

// All of this is ready before the first static constructor and still works
// after the last static destructor.
namespace dftracer::utils::memory::detail {

/// Runs one function once in the process; the other callers wait for its end.
class Once {
   public:
    constexpr Once() noexcept = default;
    Once(const Once&) = delete;
    Once& operator=(const Once&) = delete;

    void run(void (*fn)()) noexcept;

   private:
#ifdef _WIN32
    // An INIT_ONCE.
    void* state_ = nullptr;
#else
    pthread_once_t state_ = PTHREAD_ONCE_INIT;
#endif
};

/// Works with std::lock_guard.
class Mutex {
   public:
    constexpr Mutex() noexcept = default;
    Mutex(const Mutex&) = delete;
    Mutex& operator=(const Mutex&) = delete;

    void lock() noexcept;
    bool try_lock() noexcept;
    void unlock() noexcept;

   private:
#ifdef _WIN32
    // An SRWLOCK.
    void* state_ = nullptr;
#else
    pthread_mutex_t state_ = PTHREAD_MUTEX_INITIALIZER;
#endif
};

/// Whether the system has ended all other threads of this process, wherever
/// they were, as Windows does before it detaches the DLLs. What such a thread
/// was changing stays half changed, and a lock it held stays taken.
#ifdef _WIN32
bool others_were_ended() noexcept;
#else
constexpr bool others_were_ended() noexcept { return false; }
#endif

/// Ends the process now with @p status and runs nothing else, also where its
/// end has begun with another status.
[[noreturn]] void end_process(int status) noexcept;

/// Gives the processor to a thread that the caller waits for. When
/// others_were_ended() it does not return: the process ends with its status.
void yield_thread() noexcept;
void sleep_thread(std::uint64_t ns) noexcept;

/// Handlers of a fork, each may be null. False when they cannot be registered.
/// Windows has no fork.
#ifdef _WIN32
inline bool on_fork(void (*)(), void (*)(), void (*)()) noexcept {
    return true;
}
#else
inline bool on_fork(void (*prepare)(), void (*parent)(),
                    void (*child)()) noexcept {
    return ::pthread_atfork(prepare, parent, child) == 0;
}
#endif

/// Runs @p fn at the exit of the process, last registered first and while the
/// other threads still run. False when it cannot be registered.
///
/// at_library_end() runs it after the static objects of this library that were
/// made later than this call, and after the thread_local ones of the thread
/// that exits. In a DLL that is after at_process_exit() and after the other
/// threads were ended, and also at an ExitProcess() that skips the first.
#ifdef _WIN32
bool at_process_exit(void (*fn)()) noexcept;
bool at_library_end(void (*fn)()) noexcept;
#else
// Inline, so the handler belongs to the library that calls this.
inline bool at_process_exit(void (*fn)()) noexcept {
    return std::atexit(fn) == 0;
}
inline bool at_library_end(void (*fn)()) noexcept {
    return std::atexit(fn) == 0;
}
#endif

/// The place of one thread in the watch of a @ref ThreadEndHook. It lies in the
/// memory that the thread gives back at its end, which is never unmapped.
struct ThreadEnd {
#ifdef _WIN32
    ThreadEnd* next = nullptr;
    // A HANDLE of the thread.
    void* thread = nullptr;
    void (*end)(void*) = nullptr;
    void* arg = nullptr;
#endif
};

/// One function that runs for each thread that asked for it, after the thread
/// has ended or as its last act. Unix calls it on that thread, and again when
/// the thread asks again from a later destructor. Windows has no moment after
/// all destructors of a thread, so there @ref collect_ended_threads calls it on
/// another thread.
class ThreadEndHook {
   public:
    constexpr explicit ThreadEndHook(void (*end)(void*)) noexcept : end_(end) {}
    ThreadEndHook(const ThreadEndHook&) = delete;
    ThreadEndHook& operator=(const ThreadEndHook&) = delete;

    /// Once, before the first watch(). False when the system refuses.
    bool install() noexcept;
    /// Calls the function with @p arg for the calling thread. False when the
    /// system refuses.
    bool watch(ThreadEnd& node, void* arg) noexcept;

   private:
    void (*end_)(void*);
#ifndef _WIN32
    pthread_key_t key_{};
#endif
};

inline constexpr std::size_t ALL_THREADS = ~std::size_t{0};
/// The looks of a thread that asks for a heap or a cache of its own.
inline constexpr std::size_t ATTACH_LOOKS = 8;
/// The looks of a thread that frees past the idle cap.
inline constexpr std::size_t RELIEF_LOOKS = 64;

/// Runs the hooks of threads that have ended, for at most @p looks threads, the
/// ones not looked at for the longest time first. With fewer than all it does
/// nothing while another thread looks. With all of them it waits for that
/// thread, and on return the hooks of all threads that had ended have run.
/// False when no hook can have given memory back since the caller was refused.
#ifdef _WIN32
bool collect_ended_threads(std::size_t looks = ALL_THREADS) noexcept;
#else
inline bool collect_ended_threads(std::size_t = ALL_THREADS) noexcept {
    return false;
}
#endif

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_OS_THREAD_H
