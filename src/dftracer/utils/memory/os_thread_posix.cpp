// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/os_thread.h>
#include <sched.h>
#include <time.h>

namespace dftracer::utils::memory::detail {

void Once::run(void (*fn)()) noexcept { ::pthread_once(&state_, fn); }

void Mutex::lock() noexcept { ::pthread_mutex_lock(&state_); }
bool Mutex::try_lock() noexcept {
    return ::pthread_mutex_trylock(&state_) == 0;
}
void Mutex::unlock() noexcept { ::pthread_mutex_unlock(&state_); }

void end_process(int status) noexcept { ::_Exit(status); }

void yield_thread() noexcept { ::sched_yield(); }

void sleep_thread(std::uint64_t ns) noexcept {
    constexpr std::uint64_t SECOND = 1'000'000'000;
    const timespec pause{static_cast<time_t>(ns / SECOND),
                         static_cast<long>(ns % SECOND)};
    ::nanosleep(&pause, nullptr);
}

bool ThreadEndHook::install() noexcept {
    return ::pthread_key_create(&key_, end_) == 0;
}

bool ThreadEndHook::watch(ThreadEnd&, void* arg) noexcept {
    return ::pthread_setspecific(key_, arg) == 0;
}

}  // namespace dftracer::utils::memory::detail
