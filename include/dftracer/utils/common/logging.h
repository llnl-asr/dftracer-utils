// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_LOGGING_H
#define DFTRACER_UTILS_COMMON_LOGGING_H

#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstring>

namespace dftracer::utils::common::logger {

/// Severity, ordered low to high. Off is a threshold only (no Off messages).
enum class Level : int {
    Trace = 0,
    Debug = 1,
    Info = 2,
    Warn = 3,
    Error = 4,
    Off = 5,
};

enum class ColorMode { Auto, Always, Never };

struct Config {
    Level level = Level::Info;
    ColorMode color = ColorMode::Auto;
    std::FILE* sink = nullptr;  ///< nullptr -> stderr
    bool show_location = true;
};

/// Configure the logger. Environment overrides are read first:
/// DFTRACER_UTILS_LOG_LEVEL (trace|debug|info|warn|error|off), and the color
/// conventions NO_COLOR / FORCE_COLOR / CLICOLOR_FORCE. Then cfg is applied.
/// Call once at startup.
void init(Config cfg = {});

void set_level(Level level);
Level level();
void set_color(ColorMode mode);

/// Name <-> Level. level_from_name accepts trace|debug|info|warn|warning|error|
/// off|none and returns nullopt if unrecognized; level_name returns lowercase.
dstd::Optional<Level> level_from_name(dstd::StringView name);
const char* level_name(Level level);

namespace detail {

/// Current runtime threshold; a message at Level L is emitted when L >=
/// g_level.
extern DFTRACER_UTILS_DATA std::atomic<int> g_level;

inline bool enabled(Level lvl) noexcept {
    return static_cast<int>(lvl) >= g_level.load(std::memory_order_relaxed);
}

/// Longest message in bytes; a longer one is cut and ends in "...".
inline constexpr std::size_t MESSAGE_CAP = 1536;

/// Writes one line: timestamp, level, @p msg and, when location is on and
/// @p file is not empty, the file base name and @p line. Thread-safe without a
/// lock: the whole line is built locally and written in a single call (stdio
/// per-stream lock).
void emit(Level lvl, dstd::StringView file, int line, dstd::StringView msg);

/// Formats the compile-time format `S` with `a...` and emits it as one line.
/// A wrong hole count, a bad spec or an argument type that does not fit does
/// not compile (see @ref dstd::fmt).
template <dstd::FixedString S, class... A>
    requires(dstd::fmt_detail::Check<S, A...>::OK)
DFTRACER_UTILS_NOINLINE void write(Level lvl, dstd::StringView file, int line,
                                   const A&... a) {
    char msg[MESSAGE_CAP];
    const dstd::FmtResult r = dstd::fmt_to<S>(msg, sizeof(msg), a...);
    if (r.truncated) std::memcpy(msg + r.size - 3, "...", 3);
    emit(lvl, file, line, dstd::StringView(msg, r.size));
}

/// Open/close a trace scope. The returned handle lives in the @ref ScopeTracer
/// object so it follows a coroutine across thread migration (a thread-local
/// stack would not).
void* scope_open(dstd::StringView file, int line, dstd::StringView label);
void scope_close(void* handle);

/// Auto coroutine tracing, driven from the @ref dftracer::utils::coro::CoroTask
/// "CoroTask" awaiter. enter reads the coroutine's resume function from
/// `handle`, logs "-> <name>" with the definition-site location (file/line
/// captured at get_return_object), and returns an opaque handle (null when
/// Trace is off); leave logs "<- <name> [ms]".
void* coro_trace_enter(const void* handle, dstd::StringView file, int line);
void coro_trace_leave(void* handle);

/// RAII scope tracer for DFTRACER_UTILS_TRACE_SCOPE. Holds only a pointer-sized
/// handle, so it is safe in a coroutine frame on GCC 12/13 (which corrupts
/// large non-trivial frame locals). Near-free unless Trace is enabled.
class ScopeTracer {
   public:
    ScopeTracer(dstd::StringView file, int line, dstd::StringView func) {
        if (enabled(Level::Trace)) handle_ = scope_open(file, line, func);
    }

    /// The label is "func: " and the text of the format `S` filled with `a...`.
    template <dstd::FixedString S, class... A>
        requires(dstd::fmt_detail::Check<S, A...>::OK)
    ScopeTracer(dstd::StringView file, int line, dstd::StringView func,
                dstd::Format<S>, const A&... a) {
        if (!enabled(Level::Trace)) return;
        char label[256];
        const dstd::FmtResult head =
            dstd::fmt_to<"{}: ">(label, sizeof(label), func);
        const dstd::FmtResult tail =
            dstd::fmt_to<S>(label + head.size, sizeof(label) - head.size, a...);
        handle_ = scope_open(file, line,
                             dstd::StringView(label, head.size + tail.size));
    }

    ~ScopeTracer() {
        if (handle_) scope_close(handle_);
    }

    ScopeTracer(const ScopeTracer&) = delete;
    ScopeTracer& operator=(const ScopeTracer&) = delete;

   private:
    void* handle_ = nullptr;
};

}  // namespace detail
}  // namespace dftracer::utils::common::logger

/// Emission macros: compile-gated by DFTRACER_UTILS_LOGGER_LEVEL_* and runtime-
/// gated by the current level. The first argument is a string literal in the
/// `dstd::fmt` syntax; every site is type-checked in every build. A disabled
/// level costs nothing (its call sits in a discarded `if constexpr` branch) or
/// one predicted branch with its arguments left unevaluated. Do not put
/// DEBUG/TRACE in a per-event/per-byte inner loop; guard those with `#if`
/// instead.
#define DFTRACER_UTILS_LOG_IMPL(LVL, FMT, ...)                       \
    do {                                                             \
        if (::dftracer::utils::common::logger::detail::enabled(LVL)) \
            [[unlikely]] {                                           \
            ::dftracer::utils::common::logger::detail::write<FMT>(   \
                LVL, __FILE__, __LINE__ __VA_OPT__(, ) __VA_ARGS__); \
        }                                                            \
    } while (0)

#define DFTRACER_UTILS_LOG_OFF_IMPL(LVL, FMT, ...)                   \
    do {                                                             \
        if constexpr (false) {                                       \
            ::dftracer::utils::common::logger::detail::write<FMT>(   \
                LVL, __FILE__, __LINE__ __VA_OPT__(, ) __VA_ARGS__); \
        }                                                            \
    } while (0)

#define DFTRACER_UTILS_DETAIL_SCOPE_ARGS(FMT, ...) \
    ::dftracer::utils::dstd::Format<FMT> {}        \
    __VA_OPT__(, ) __VA_ARGS__

#define DFTRACER_UTILS_DETAIL_CONCAT_IMPL(a, b) a##b
#define DFTRACER_UTILS_DETAIL_CONCAT(a, b) \
    DFTRACER_UTILS_DETAIL_CONCAT_IMPL(a, b)

#if defined(DFTRACER_UTILS_LOGGER_LEVEL_TRACE) && \
    (DFTRACER_UTILS_LOGGER_LEVEL_TRACE == 1)
#define DFTRACER_UTILS_LOGGER_TRACE_ENABLED 1
#define DFTRACER_UTILS_LOG_TRACE(...)                                        \
    DFTRACER_UTILS_LOG_IMPL(::dftracer::utils::common::logger::Level::Trace, \
                            __VA_ARGS__)
/// Trace the enclosing scope ("-> label" on entry, "<- label [ms]" on exit),
/// only when Trace is enabled. Label defaults to the function name; extra args
/// are formatted and appended: DFTRACER_UTILS_TRACE_SCOPE("off={}", off).
#define DFTRACER_UTILS_TRACE_SCOPE(...)                        \
    ::dftracer::utils::common::logger::detail::ScopeTracer     \
    DFTRACER_UTILS_DETAIL_CONCAT(dftu_trace_scope_, __LINE__)( \
        __FILE__, __LINE__,                                    \
        static_cast<const char*>(__func__)                     \
            __VA_OPT__(, DFTRACER_UTILS_DETAIL_SCOPE_ARGS(__VA_ARGS__)))
#else
#define DFTRACER_UTILS_LOGGER_TRACE_ENABLED 0
#define DFTRACER_UTILS_LOG_TRACE(...) \
    DFTRACER_UTILS_LOG_OFF_IMPL(      \
        ::dftracer::utils::common::logger::Level::Trace, __VA_ARGS__)
#define DFTRACER_UTILS_TRACE_SCOPE(...)                                    \
    do {                                                                   \
        if constexpr (false) {                                             \
            ::dftracer::utils::common::logger::detail::ScopeTracer         \
                dftu_trace_scope_off(                                      \
                    __FILE__, __LINE__,                                    \
                    static_cast<const char*>(__func__) __VA_OPT__(         \
                        , DFTRACER_UTILS_DETAIL_SCOPE_ARGS(__VA_ARGS__))); \
        }                                                                  \
    } while (0)
#endif
#define DFTRACER_UTILS_LOG_TRACE_FORMAT(...) \
    DFTRACER_UTILS_LOG_TRACE(__VA_ARGS__)

#if defined(DFTRACER_UTILS_LOGGER_LEVEL_DEBUG) && \
    (DFTRACER_UTILS_LOGGER_LEVEL_DEBUG == 1)
#define DFTRACER_UTILS_LOGGER_DEBUG_ENABLED 1
#define DFTRACER_UTILS_LOG_DEBUG(...)                                        \
    DFTRACER_UTILS_LOG_IMPL(::dftracer::utils::common::logger::Level::Debug, \
                            __VA_ARGS__)
#else
#define DFTRACER_UTILS_LOGGER_DEBUG_ENABLED 0
#define DFTRACER_UTILS_LOG_DEBUG(...) \
    DFTRACER_UTILS_LOG_OFF_IMPL(      \
        ::dftracer::utils::common::logger::Level::Debug, __VA_ARGS__)
#endif

#if defined(DFTRACER_UTILS_LOGGER_LEVEL_INFO) && \
    (DFTRACER_UTILS_LOGGER_LEVEL_INFO == 1)
#define DFTRACER_UTILS_LOGGER_INFO_ENABLED 1
#define DFTRACER_UTILS_LOG_INFO(...)                                        \
    DFTRACER_UTILS_LOG_IMPL(::dftracer::utils::common::logger::Level::Info, \
                            __VA_ARGS__)
#else
#define DFTRACER_UTILS_LOGGER_INFO_ENABLED 0
#define DFTRACER_UTILS_LOG_INFO(...) \
    DFTRACER_UTILS_LOG_OFF_IMPL(     \
        ::dftracer::utils::common::logger::Level::Info, __VA_ARGS__)
#endif

#if defined(DFTRACER_UTILS_LOGGER_LEVEL_WARN) && \
    (DFTRACER_UTILS_LOGGER_LEVEL_WARN == 1)
#define DFTRACER_UTILS_LOGGER_WARN_ENABLED 1
#define DFTRACER_UTILS_LOG_WARN(...)                                        \
    DFTRACER_UTILS_LOG_IMPL(::dftracer::utils::common::logger::Level::Warn, \
                            __VA_ARGS__)
#else
#define DFTRACER_UTILS_LOGGER_WARN_ENABLED 0
#define DFTRACER_UTILS_LOG_WARN(...) \
    DFTRACER_UTILS_LOG_OFF_IMPL(     \
        ::dftracer::utils::common::logger::Level::Warn, __VA_ARGS__)
#endif

#if defined(DFTRACER_UTILS_LOGGER_LEVEL_ERROR) && \
    (DFTRACER_UTILS_LOGGER_LEVEL_ERROR == 1)
#define DFTRACER_UTILS_LOGGER_ERROR_ENABLED 1
#define DFTRACER_UTILS_LOG_ERROR(...)                                        \
    DFTRACER_UTILS_LOG_IMPL(::dftracer::utils::common::logger::Level::Error, \
                            __VA_ARGS__)
#else
#define DFTRACER_UTILS_LOGGER_ERROR_ENABLED 0
#define DFTRACER_UTILS_LOG_ERROR(...) \
    DFTRACER_UTILS_LOG_OFF_IMPL(      \
        ::dftracer::utils::common::logger::Level::Error, __VA_ARGS__)
#endif

/// Unconditional line to stdout (no level gate, no decoration).
#define DFTRACER_UTILS_LOG_PRINT(...) std::fprintf(stdout, __VA_ARGS__)

#define DFTRACER_UTILS_LOG_STDOUT_REDIRECT(fpath) \
    std::freopen((fpath), "a+", stdout)
#define DFTRACER_UTILS_LOG_STDERR_REDIRECT(fpath) \
    std::freopen((fpath), "a+", stderr)

#endif  // DFTRACER_UTILS_COMMON_LOGGING_H
