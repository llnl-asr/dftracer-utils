// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dstd/bits.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::dataframe {

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<std::int64_t> g_refused_ask{0};
#endif

void StepLoop::hold() noexcept {
    const Holder::Room now = offer_.held();
    work_ = now.work;
    given_ = 0;
    holder_.settle(offer_.is_settled());
    holder_.hold(now);
}

dstd::Result<Reply> StepLoop::spill() {
    DFTRACER_UTILS_TRY_VOID(offer_.spill());
    hold();
    return Reply{Answer::Spill, 0};
}

dstd::Result<Reply> StepLoop::ask_once(const Ask& ask, bool has_waited) {
#if DFTRACER_UTILS_TEST_PROBES
    if (ask.refusal != Ask::Refusal::None) {
        if (offer_.next_spill() != 0) return spill();
        if (ask.refusal == Ask::Refusal::Always)
            return holder_.refused(ask.what, ask.least);
        const Reply got = holder_.ask(ask.least, ask.least);
        if (got.answer == Answer::Yes) return got;
    }
#endif
    // Data that came out larger than foreseen leaves a write short of room.
    const std::uint64_t lack =
        dstd::bits::sub_sat<std::uint64_t>(work_, holder_.promise().bytes());
    least_ = dstd::bits::add_sat(ask.least, lack);
    const bool knew = holder_.knows_no_disk();
    const Reply got = holder_.ask(least_, dstd::bits::add_sat(ask.want, lack));
    if (got.answer == Answer::Yes) {
        least_ = 0;
        return got;
    }
    // With no disk the price has no room for a write.
    holder_.can_spill();
    if (!knew && holder_.knows_no_disk()) {
        hold();
        return Reply{Answer::Spill, 0};
    }
    if (got.answer == Answer::Spill && offer_.next_spill() != 0) return spill();
    if (got.answer == Answer::Wait && can_wait_ && !has_waited) return got;
    return holder_.refused(ask.what, least_);
}

dstd::Result<dstd::Optional<std::uint64_t>> StepLoop::step(Price price,
                                                           bool has_waited) {
    using Got = dstd::Optional<std::uint64_t>;
#if DFTRACER_UTILS_TEST_PROBES
    const bool is_refused =
        g_refused_ask.load() > 0 && g_refused_ask.fetch_sub(1) == 1;
#endif
    while (true) {
        DFTRACER_UTILS_TRY(dstd::Optional<Ask> ask, price());
        if (!ask) return Got{};
#if DFTRACER_UTILS_TEST_PROBES
        if (is_refused) ask->refusal = Ask::Refusal::Always;
#endif
        DFTRACER_UTILS_TRY(const Reply got, ask_once(*ask, has_waited));
        if (got.answer == Answer::Wait) return Got{};
        if (got.answer == Answer::Yes) return Got{got.bytes};
        has_waited = false;
    }
}

dstd::Result<dstd::Optional<std::uint64_t>> StepLoop::room(
    std::uint64_t least, std::uint64_t want, dstd::StringView what,
    bool has_waited) {
    // A write is worth its files when it gives more room than there is.
    const auto price = [&]() -> dstd::Result<dstd::Optional<Ask>> {
        const std::uint64_t some =
            pays_writes()
                ? std::clamp(offer_.next_spill(), least, std::max(least, want))
                : least;
        return dstd::Optional<Ask>(Ask{some, want, what});
    };
    DFTRACER_UTILS_TRY(const auto got, step(price, has_waited));
    given_ += got.value_or(0);
    return got;
}

coro::CoroTask<dstd::Result<std::uint64_t>> StepLoop::take(
    std::uint64_t least, std::uint64_t want, dstd::StringView what) {
    std::uint64_t given = 0;
    const auto ask = [&](bool has_waited) -> dstd::Result<bool> {
        DFTRACER_UTILS_TRY(const auto got, room(least, want, what, has_waited));
        given = got.value_or(0);
        return got.has_value();
    };
    auto asking = run(ask);
    const auto asked = co_await std::move(asking);
    if (!asked) co_return asked.error();
    co_return given;
}

coro::CoroTask<dstd::Result<void>> StepLoop::run(
    dstd::Function<dstd::Result<bool>(bool)> go_on) {
    bool has_waited = false;
    while (true) {
        const auto done = go_on(has_waited);
        if (!done.has_value()) co_return done.error();
        if (*done) co_return dstd::Result<void>{};
        auto waiting = holder_.wait(least_, least_);
        const WaitEnd end = co_await std::move(waiting);
        if (end == WaitEnd::Ending) co_await coro::stop_here();
        if (end == WaitEnd::Stopped) co_return holder_.refused("go on");
        has_waited = true;
    }
}

dstd::Result<void> StepLoop::answer_request() {
    if (!has_request()) return {};
    Ask none;
    none.what = "answer another query";
    const auto wrote = ask_once(none, true);
    if (!wrote) return wrote.error();
    return {};
}

}  // namespace dftracer::utils::dataframe
