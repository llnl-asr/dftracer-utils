// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_SCHEDULER_WATCHDOG_H
#define DFTRACER_UTILS_RUNTIME_SCHEDULER_WATCHDOG_H

#include <dftracer/utils/common/typedefs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>

namespace dftracer::utils {

class TaskExecutor;

/**
 * Watchdog - Monitors pipeline execution and enforces timeouts
 *
 * Responsibilities:
 * - Monitor global pipeline timeout
 * - Monitor per-task timeouts
 * - Detect when executor becomes unresponsive
 * - Log warnings for long-running tasks
 * - Trigger graceful shutdown on timeout
 *
 * The watchdog runs in its own thread, independent of the executor
 * and scheduler, so it can detect hangs even if they are stuck.
 */
class Watchdog {
   public:
    /**
     * Callback when timeout is detected
     * Parameters: reason (string describing what timed out)
     */
    using TimeoutCallback = dstd::Function<void(dstd::StringView reason)>;

    /**
     * Callback for warnings about long-running tasks
     * Parameters: task name, elapsed time in milliseconds
     */
    using WarningCallback = dstd::Function<void(dstd::StringView task_name,
                                                std::int64_t elapsed_ms)>;

    /**
     * Information about an active task execution
     */
    struct TaskExecution {
        dstd::String name;
        std::chrono::steady_clock::time_point start_time;
        std::chrono::milliseconds timeout;  // 0 = no timeout
        bool warning_logged{false};         // Track if warning already logged
    };

   private:
    // Configuration
    std::chrono::milliseconds check_interval_;
    std::chrono::milliseconds global_timeout_;
    std::chrono::milliseconds default_task_timeout_;
    std::chrono::milliseconds warning_threshold_;

    // Execution tracking
    std::chrono::steady_clock::time_point execution_start_time_;
    dstd::HashMap<common::TaskIndex, TaskExecution> active_tasks_;
    mutable std::mutex active_tasks_mutex_;

    // Thread management
    dstd::Thread watchdog_thread_;
    std::atomic<bool> running_{false};
    std::atomic<bool> shutdown_requested_{false};

    // For interruptible sleep
    std::mutex sleep_mutex_;
    std::condition_variable sleep_cv_;

    // Callbacks
    TimeoutCallback timeout_callback_;
    WarningCallback warning_callback_;

    // Reference to executor (for responsiveness check)
    TaskExecutor* executor_{nullptr};

   public:
    /**
     * Constructor
     * @param check_interval How often to check for timeouts
     * @param global_timeout Global pipeline timeout (0 = no timeout)
     * @param default_task_timeout Default per-task timeout (0 = no timeout)
     * @param warning_threshold Warn about tasks running longer than this
     */
    explicit Watchdog(
        std::chrono::milliseconds check_interval =
            std::chrono::milliseconds(100),
        std::chrono::milliseconds global_timeout = std::chrono::milliseconds(0),
        std::chrono::milliseconds default_task_timeout =
            std::chrono::milliseconds(0),
        std::chrono::milliseconds warning_threshold =
            std::chrono::milliseconds(10000));

    ~Watchdog();

    // Prevent copying and moving
    Watchdog(const Watchdog&) = delete;
    Watchdog& operator=(const Watchdog&) = delete;
    Watchdog(Watchdog&&) = delete;
    Watchdog& operator=(Watchdog&&) = delete;

    /**
     * Start the watchdog thread
     */
    void start();

    /**
     * Stop the watchdog thread
     */
    void stop();

    /**
     * Mark the start of pipeline execution. Call it before start(): the
     * watchdog thread reads the time without a lock.
     */
    void mark_execution_start();

    /**
     * Register a task as actively executing
     * @param task_id Task identifier
     * @param name Task name, copied
     * @param timeout Task-specific timeout (0 = use default or no timeout)
     */
    void register_task_start(
        common::TaskIndex task_id, dstd::StringView name,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(0));

    /**
     * Unregister a task (called when it completes)
     * @param task_id Task identifier
     */
    void unregister_task(common::TaskIndex task_id);

    /**
     * Set callback for timeout events
     */
    void set_timeout_callback(TimeoutCallback callback);

    /**
     * Set callback for warning events
     */
    void set_warning_callback(WarningCallback callback);

    /**
     * Set executor reference for responsiveness checks
     */
    void set_executor(TaskExecutor* executor);

    /**
     * Set global timeout
     */
    void set_global_timeout(std::chrono::milliseconds timeout);

    /**
     * Set default task timeout
     */
    void set_default_task_timeout(std::chrono::milliseconds timeout);

    /**
     * Check if watchdog is running
     */
    bool is_running() const { return running_.load(); }

    /**
     * Check if shutdown was requested
     */
    bool is_shutdown_requested() const { return shutdown_requested_.load(); }

    /**
     * Get number of active tasks being monitored
     */
    std::size_t active_task_count() const;

   private:
    /**
     * Main watchdog loop - runs in separate thread
     */
    void watchdog_loop();

    /**
     * Check if global timeout has been exceeded
     * @return true if timed out
     */
    bool check_global_timeout();

    /**
     * Check all active tasks for timeouts and warnings
     * @return true if any task timed out
     */
    bool check_task_timeouts();

    /**
     * Check if executor is responsive
     * @return true if unresponsive
     */
    bool check_executor_responsiveness();

    /**
     * Trigger timeout callback. The reason reaches a @ref TimeoutCallback as a
     * string.
     */
    void trigger_timeout(dstd::StringView reason);

    /**
     * Trigger warning callback
     */
    void trigger_warning(dstd::StringView task_name, std::int64_t elapsed_ms);
};

}  // namespace dftracer::utils

#endif  // DFTRACER_UTILS_RUNTIME_SCHEDULER_WATCHDOG_H
