/* SPDX-License-Identifier: MIT */
#ifndef DFTRACER_UTILS_TESTS_UNIX_SLEEP_H
#define DFTRACER_UTILS_TESTS_UNIX_SLEEP_H

#ifdef _WIN32
#include <windows.h>

/* Sleep() rounds up to the tick of the system, up to 16 ms. */
static inline int usleep(unsigned microseconds) {
    HANDLE timer = CreateWaitableTimerExW(
        NULL, NULL, CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, TIMER_ALL_ACCESS);
    LARGE_INTEGER due;
    due.QuadPart = -10 * (LONGLONG)microseconds;
    if (timer == NULL || !SetWaitableTimer(timer, &due, 0, NULL, NULL, FALSE))
        Sleep((microseconds + 999) / 1000);
    else
        WaitForSingleObject(timer, INFINITE);
    if (timer != NULL) CloseHandle(timer);
    return 0;
}
#else
#include <unistd.h>
#endif

#endif /* DFTRACER_UTILS_TESTS_UNIX_SLEEP_H */
