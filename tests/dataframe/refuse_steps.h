// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_REFUSE_STEPS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_REFUSE_STEPS_H

// Refuses the requests of a call that can be refused, one at a time. It needs a
// build with test probes.

#include <dataframe/frame_values.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/plain_blocks.h>
#include <dftracer/utils/memory/settings.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dlfcn.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <atomic>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe::op_inputs {

/// Refuses the request number `nth` of those that can be refused, in the order
/// that all threads make them, or that one and the next, or each later one.
class RefuseNth {
   public:
    enum class Which { One, AndNext, AndLater };
    explicit RefuseNth(int nth, Which which = Which::One) {
        g_left.store(nth);
        g_last.store(which == Which::One       ? 0
                     : which == Which::AndNext ? -1
                                               : INT_MIN);
        g_was_refused.store(false);
        memory::detail::set_request_probe(
            [](std::size_t, bool is_fallible) noexcept {
                if (!is_fallible) return true;
                const int left = g_left.fetch_sub(1);
                if (left > 0 || left < g_last) return true;
                g_was_refused.store(true);
                return false;
            });
    }
    ~RefuseNth() { memory::detail::set_request_probe(nullptr); }
    RefuseNth(const RefuseNth&) = delete;
    RefuseNth& operator=(const RefuseNth&) = delete;

    bool was_refused() const { return g_was_refused.load(); }

   private:
    static inline std::atomic<int> g_left{0};
    static inline std::atomic<int> g_last{0};
    static inline std::atomic<bool> g_was_refused{false};
};

/// Whether @p site is in a function whose linker name holds @p part.
inline bool is_within(const memory::detail::PlainSite& site,
                      dstd::StringView part) {
    if (part.empty()) return true;
    for (int f = 0; f < site.depth; ++f) {
        Dl_info info{};
        if (::dladdr(site.frames[f], &info) != 0 && info.dli_sname != nullptr &&
            dstd::StringView(info.dli_sname).find(part) !=
                dstd::StringView::npos)
            return true;
    }
    return false;
}

/// Fails for each step of `run()` that ends the process when it is refused.
/// With `within`, only the steps that @ref is_within says are in it.
template <class Run>
void check_no_ending(Run run, dstd::StringView within = {}) {
    memory::detail::PlainBlocks blocks;
    run();
    default_runtime().wait_all();
    blocks.stop();
    for (const memory::detail::PlainSite& s : blocks.sites())
        if (s.is_ending && is_within(s, within))
            FAIL_CHECK(memory::detail::describe(s));
}

/// Everything that a reader of `s` sees. Numbers and texts are their bytes, as
/// the long columns are read after each refused call.
inline void append_rows(dstd::String& out, const Series& s) {
    const Series flat = s.materialize();
    REQUIRE(flat.valid());
    const std::int64_t rows = flat.length();
    dstd::fmt_append<"[{} {} ">(out, type_name(flat.type()), rows);
    const bool has_nulls = flat.null_count() > 0;
    for (std::int64_t i = 0; has_nulls && i < rows; ++i)
        out += flat.is_null(i) ? '0' : '1';
    if (const std::int32_t* offsets = dftu_series_offsets(flat.handle());
        offsets != nullptr && flat.num_children() > 0)
        for (std::int64_t i = 0; i < rows; ++i)
            dstd::fmt_append<" {}">(out, offsets[i + 1] - offsets[i]);
    // A bool is one bit.
    const std::size_t width = flat.type() == TypeId::Bool
                                  ? 0
                                  : byte_width(flat.data_type()).value_or(0);
    const bool is_text = value_domain(flat.type()) == ValueDomain::Bytes;
    const std::int64_t cells = flat.num_children() == 0 ? rows : 0;
    const char* const bytes = width > 0 ? flat.data<char>() : nullptr;
    if (width > 0 && !has_nulls && cells > 0)
        out.append(bytes, static_cast<std::size_t>(cells) * width);
    for (std::int64_t i = 0; (width == 0 || has_nulls) && i < cells; ++i) {
        if (has_nulls && flat.is_null(i)) continue;
        if (width > 0)
            out.append(bytes + static_cast<std::size_t>(i) * width, width);
        else if (is_text)
            (out += ',') += read_bytes(flat, i);
        else
            dstd::fmt_append<",{}">(out, cell_to_string(flat, i));
    }
    for (std::int64_t c = 0; c < flat.num_children(); ++c)
        append_rows(out, flat.child(c));
    for (std::int32_t i = 0; i < s.index_count(); ++i)
        append_rows(out, s.index_level(i));
    out += ']';
}
inline void append_rows(dstd::String& out, const DataFrame& frame) {
    for (const Series& c : frame.columns) append_rows(out, c);
}

/// The rows of `parts` as texts, sorted, as a step may give them in any order.
inline dstd::Vector<dstd::String> sorted_rows(
    dstd::Span<const DataFrame> parts) {
    dstd::Vector<dstd::String> out;
    for (const DataFrame& part : parts) {
        dstd::Vector<Series> columns;
        for (const Series& c : part.columns) columns.push_back(c.materialize());
        for (std::int64_t r = 0; r < part.num_rows(); ++r) {
            dstd::String row;
            for (const Series& c : columns) {
                if (c.num_children() > 0)
                    append_rows(row,
                                c.take(dstd::Span<const std::int64_t>(&r, 1)));
                else if (!c.is_null(r))
                    dstd::fmt_append<",{}">(row, cell_to_string(c, r));
                row += ';';
            }
            out.push_back(std::move(row));
        }
    }
    std::sort(out.begin(), out.end());
    return out;
}

/// Refuses each request of `make()` in turn: it gives the rows of a call with
/// room, or the refusal, whose text starts with `name`. Of a call with many
/// requests it refuses each `step`-th one from `first` on. Gives the number of
/// refused calls.
template <class Make>
int refuse_steps(Make make, RefuseNth::Which which = RefuseNth::Which::One,
                 dstd::StringView name = {}, int step = 1, int first = 0) {
    const auto run = [&] {
        if constexpr (std::is_same_v<decltype(make()), Series>)
            return try_series(make);
        else
            return make();
    };
    dstd::String want;
    append_rows(want, dftu_utils_test::ok(run()));
    int refused = 0;
    for (int nth = first;; nth += step) {
        CAPTURE(nth);
        bool was_refused = false;
        const auto got = [&] {
            const RefuseNth hook(nth, which);
            auto out = run();
            was_refused = hook.was_refused();
            return out;
        }();
        if (got) {
            dstd::String rows;
            append_rows(rows, *got);
            CHECK((rows == want));
        } else {
            ++refused;
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
            CHECK_MESSAGE((name.empty() || got.error().message().starts_with(
                                               dstd::fmt<"{}: ">(name))),
                          got.error().message());
        }
        if (!was_refused) return refused;
    }
}

}  // namespace dftracer::utils::dataframe::op_inputs

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_REFUSE_STEPS_H
