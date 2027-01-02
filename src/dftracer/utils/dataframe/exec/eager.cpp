// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/run_loop.h>
#include <dftracer/utils/dataframe/exec/eager.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/lazy/frame_op.h>
#include <dftracer/utils/dstd/bits.h>

namespace dftracer::utils::dataframe::exec {

using namespace lazy_internal;

#if DFTRACER_UTILS_TEST_PROBES
std::atomic<std::uint64_t> g_eager_streams{0};
#endif

EagerWork::EagerWork(dstd::StringView name, std::uint64_t budget)
    : name_(name),
      budget_(budget),
      free_(has_cap(budget)
                ? std::min(Holder::MOST_FLOOR, budget / share::SMALL)
                : Holder::MOST_FLOOR),
      has_budget_(has_cap(budget)) {
#if DFTRACER_UTILS_TEST_PROBES
    // A test that refuses an ask counts the small ones too.
    if (g_refused_ask.load() > 0) free_ = 0;
#endif
}

StepLoop& EagerWork::loop() noexcept {
    if (!loop_) {
        loop_.emplace(name_, budget_, static_cast<Offer&>(*this), false);
        loop_->hold();
    }
    return *loop_;
}

void EagerWork::expect(std::uint64_t most) noexcept {
    if (dstd::bits::add_sat(used(), most) >= free_) loop();
}

dstd::Result<std::uint64_t> EagerWork::take(std::uint64_t least,
                                            std::uint64_t want,
                                            dstd::StringView what) {
    is_short_ = false;
    if (!loop_ && dstd::bits::add_sat(used(), want) < free_) {
        given_ += want;
        return want;
    }
    // A holder with nothing on offer may pass its bound, so this looks first.
    StepLoop& asks = loop();
    const std::uint64_t free = left();
    is_short_ = least > free && can_stream();
    if (is_short_)
        return dstd::Error::from_format<"{}: no memory for {} bytes to {}">(
            dstd::Condition::OutOfMemory, name_, least, what);
    want = std::max(least, std::min(want, free));
    const auto asked = asks.room(least, want, what, true);
    is_short_ = !asked.has_value();
    if (is_short_) return asked.error();
    const std::uint64_t got = asked->value_or(0);
    given_ += got;
    return got;
}

dstd::Result<void> EagerWork::take(std::uint64_t bytes, dstd::StringView what) {
    const auto got = take(bytes, bytes, what);
    return got ? dstd::Result<void>{} : got.error();
}

void EagerWork::hold(std::uint64_t data) noexcept {
    data_ = data;
    given_ = 0;
    if (loop_) loop_->hold();
}

std::uint64_t EagerWork::left() const noexcept {
    if (!has_budget_) return memory::NO_SPILL_BUDGET;
    return dstd::bits::sub_sat(loop_ ? loop_->bound() : budget_, used());
}

std::uint64_t EagerWork::piece_bytes() const noexcept {
    if (!has_budget_) return memory::NO_SPILL_BUDGET;
    const std::uint64_t bound = loop_ ? loop_->bound() : budget_;
    return std::max(least_output_piece(bound),
                    std::min(output_share(bound), left() / 2));
}

dstd::Result<DataFrame> EagerWork::join(PartHolder parts) {
    hold(parts.held_bytes());
    const bool copies = parts.size() > 1 && !parts.is_over_budget();
    if (copies && !take(data_, "join its pieces"))
        return named(name_, join_parts_now(parts.take()));
    is_short_ = false;
    auto out = join_held(std::move(parts), name_);
    hold(data_);
    return out;
}

dstd::Result<DataFrame> run_streamed(const LazyFrame& plan,
                                     std::int64_t batch) {
#if DFTRACER_UTILS_TEST_PROBES
    ++g_eager_streams;
#endif
    coro::RunLoop loop;
    coro::CurrentScope bound(loop);
    return collect_in_order(plan, batch).get();
}

LazyFrame streamed(const DataFrame& frame, std::uint64_t budget) {
    DataFrame rows = frame.share();
    rows.row_index.reset();
    return lazy(std::move(rows)).memory_budget(budget);
}

std::int64_t batch_rows(const DataFrame& frame, std::uint64_t budget) {
    const auto rows =
        static_cast<std::uint64_t>(std::max<std::int64_t>(frame.num_rows(), 1));
    return rows_within(budget / share::SMALL,
                       spill::columns_bytes(frame.columns) / rows,
                       DEFAULT_BATCH_SIZE);
}

}  // namespace dftracer::utils::dataframe::exec
