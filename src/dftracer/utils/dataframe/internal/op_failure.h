// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_OP_FAILURE_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_OP_FAILURE_H

#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/settings.h>

#include <atomic>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

/// The reason a series op returns NULL, for the ops whose C entry has no error
/// channel and one known cause; nullptr for any other op.
inline const char* op_failure_reason(dstd::StringView op) noexcept {
    if (op == "dftu.series.dt_as_unit")
        return "a value does not fit 64 bits in the finer unit, or the column "
               "is not a Timestamp or Duration";
    return nullptr;
}

/// Where a C entry that returns NULL for a refused allocation leaves the error,
/// as it has no other way to give it. The innermost scope of the thread gets
/// it, and with none open it is dropped. One must end on the thread it began
/// on, so no coroutine suspends in it.
class RefusalScope {
   public:
    RefusalScope() noexcept;
    ~RefusalScope();
    RefusalScope(const RefusalScope&) = delete;
    RefusalScope& operator=(const RefusalScope&) = delete;

    /// The last error left since the scope began, which is then gone.
    dstd::Optional<dstd::Error> take();

   private:
    friend void keep_refusal(const dstd::Error& error);

    RefusalScope* outer_;
    bool is_in_entry_;
    dstd::Optional<dstd::Error> kept_;
};

/// Leaves @p error in the open @ref RefusalScope when it is OutOfMemory. The
/// name of the open @ref EntryName goes in front, unless the scope began in
/// that entry, which then names what it takes and keeps again. With no scope
/// open, the process ends under a @ref memory::detail::EndingScope.
void keep_refusal(const dstd::Error& error);

/// Whether a @ref RefusalScope is open on the thread.
bool has_refusal_scope() noexcept;

/// The operation that a C entry runs, which each refusal it leaves is named
/// by. An entry that calls another one is the one named, so the outermost of
/// the thread counts; an empty name adds nothing. A leading `dftu_series_` is
/// left out, so an entry can pass its own name.
class EntryName {
   public:
    explicit EntryName(dstd::StringView op) noexcept;
    ~EntryName();
    EntryName(const EntryName&) = delete;
    EntryName& operator=(const EntryName&) = delete;

   private:
    friend void keep_refusal(const dstd::Error& error);

    dstd::StringView op_;
    // The thread's own, kept as each lookup of a thread local costs a call.
    const EntryName** open_;
    bool is_outermost_;
};

/// The first refusal of the tasks of a parallel_for, whose threads the scope of
/// the caller does not see.
class TaskRefusals {
   public:
    /// Runs `task()`, or nothing once a task was refused, and keeps the error
    /// that a C entry in it leaves.
    template <class Task>
    void run(Task&& task) {
        if (is_set()) return;
        const EntryName unnamed{{}};
        RefusalScope refusals;
        task();
        if (auto refused = refusals.take()) keep(std::move(*refused));
    }
    void keep(dstd::Error error) {
        if (!is_set_.exchange(true)) first_.emplace(std::move(error));
    }
    /// Whether @p made is not a refusal, whose error it keeps.
    bool granted(const dstd::Result<void>& made) {
        if (!made) keep(made.error());
        return made.has_value();
    }
    /// Adds @p value to @p to. False when there is no room, with the error
    /// kept. A loop over the rows pays for a Result only when `to` grows.
    template <class T>
    bool push(dstd::RawBuffer<T>& to, const T& value) {
        if (to.size() == to.capacity()) return push_grown(to, value);
        to.push_back(value);
        return true;
    }
    /// Whether a task was refused, for one that can stop early.
    bool is_set() const { return is_set_.load(std::memory_order_relaxed); }
    /// The first refusal, for after the join.
    dstd::Result<void> result() const {
        if (first_) return *first_;
        return {};
    }
    /// Whether no task was refused; leaves the error in the scope of the caller
    /// otherwise. For after the join.
    bool settle() const {
        if (first_) keep_refusal(*first_);
        return !first_;
    }

   private:
    template <class T>
    DFTRACER_UTILS_NOINLINE bool push_grown(dstd::RawBuffer<T>& to,
                                            const T& value) {
        return granted(to.try_push_back(value));
    }

    std::atomic<bool> is_set_{false};
    dstd::Optional<dstd::Error> first_;
};

/// The value of @p made for a kernel that gives a handle: an empty T for an
/// error, which @ref keep_refusal gets.
template <class T>
T or_empty(dstd::Result<T> made) {
    if (made.has_value()) return *std::move(made);
    keep_refusal(made.error());
    return T{};
}

/// The handle of @p made for a C entry, NULL for an error or an invalid Series.
inline dftu_series* or_null(dstd::Result<Series> made) {
    return or_empty(std::move(made)).release();
}

/// The Series that `make()` gives, a value or a Result, or the refusal that a
/// C entry in it left when it gives none. With no refusal, its own error or an
/// invalid Series.
template <class Make>
dstd::Result<Series> try_series(Make&& make) {
    const EntryName unnamed{{}};
    RefusalScope refusals;
    dstd::Result<Series> made = make();
    if (!made || !made->valid())
        if (auto refused = refusals.take())
            return dstd::Unexpected(std::move(*refused));
    return made;
}

/// The Series of the handle that the C entry @p fn gives, as @ref try_series.
template <class Entry, class... Args>
dstd::Result<Series> try_entry(Entry fn, Args... args) {
    return try_series([&] { return Series{fn(args...)}; });
}

/// The number or the scalar that `read()` gives, or the refusal that a C entry
/// in it left: the value says nothing then.
template <class Read>
auto try_value(Read&& read) -> dstd::Result<decltype(read())> {
    const EntryName unnamed{{}};
    RefusalScope refusals;
    auto out = read();
    if (auto refused = refusals.take())
        return dstd::Unexpected(std::move(*refused));
    return out;
}

/// The error @p error with @p op in front of its text, once.
dstd::Error named_refusal(dstd::StringView op, const dstd::Error& error);

/// @p made with @p op in front of the text of an OutOfMemory error. The entry a
/// caller names is the one place that adds it; an empty @p op adds nothing.
template <class T>
dstd::Result<T> named(dstd::StringView op, dstd::Result<T> made) {
    if (made.has_value() || !made.error().is(dstd::Condition::OutOfMemory))
        return made;
    return dstd::Unexpected(named_refusal(op, made.error()));
}

/// The same for an error of the heap alone, whose text has no name yet.
template <class T>
dstd::Result<T> named_bare(dstd::StringView op, dstd::Result<T> made) {
    if (made.has_value()) return made;
    const dstd::StringView why = made.error().message();
    if (!why.starts_with("no memory for ") &&
        !why.starts_with("cannot allocate "))
        return made;
    return named(op, std::move(made));
}

/// The value of `make()`, a Result whose one error is OutOfMemory, for a C++
/// entry that has no way to give it: the process ends then, as it does when a
/// plain allocation is refused.
template <class Make>
auto or_end(Make&& make) {
    memory::detail::note_ending();
    const memory::detail::EndingScope ending;
    auto made = make();
    if (!made.has_value())
        memory::detail::out_of_memory(made.error().message());
    return *std::move(made);
}

/// The value of `make()`, a Result whose one error is OutOfMemory, for a C
/// entry that gives a number: @p none when a @ref RefusalScope is open, which
/// gets the error. With none open the process ends, as no number says it.
template <class T, class Make>
T or_value(T none, Make&& make) {
    if (!has_refusal_scope()) return or_end(make);
    auto made = make();
    if (made.has_value()) return *std::move(made);
    keep_refusal(made.error());
    return none;
}

/// The handle that the C entry @p fn gives a C++ method, which has no way to
/// give an error. A refusal stays in the open @ref RefusalScope, whose owner
/// reads it with the invalid Series; with none open the process ends.
template <class Entry, class... Args>
dftu_series* entry(Entry fn, Args... args) {
    if (has_refusal_scope()) return fn(args...);
    memory::detail::note_ending();
    const memory::detail::EndingScope ending;
    return fn(args...);
}

/// @ref entry for a C entry that takes @p text, its data and its size, after
/// the column.
template <class Entry, class... Args>
dftu_series* text_entry(Entry fn, const dftu_series* v, dstd::StringView text,
                        Args... args) {
    return entry(fn, v, text.data(), static_cast<std::int32_t>(text.size()),
                 args...);
}

/// The same for a C entry that takes two texts.
template <class Entry>
dftu_series* text_entry(Entry fn, const dftu_series* v, dstd::StringView text,
                        dstd::StringView text2) {
    return text_entry(fn, v, text, text2.data(),
                      static_cast<std::int32_t>(text2.size()));
}

/// The Series of `make()`, a Result, for a C++ method that has no way to give
/// the error: invalid for one, with a refusal as @ref entry has it.
template <class Make>
Series or_invalid(Make&& make) {
    return Series{entry([&] { return or_null(make()); })};
}

/// The operand that the C entry @p fn makes for an entry that gives a
/// `Result`. NULL for a refusal, which a handle or a scalar says and a number
/// does not: with no @ref RefusalScope open the process ends for a number.
template <class Result, class Entry, class... Args>
dftu_series* operand_of(Entry fn, Args... args) {
    if constexpr (std::is_arithmetic_v<Result>)
        return entry(fn, args...);
    else
        return fn(args...);
}

}  // namespace dftracer::utils::dataframe

#endif
