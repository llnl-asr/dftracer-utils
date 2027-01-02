// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe {

using namespace lazy_internal;

namespace {

// The rows of a group-by, folded by ops::GroupByOp on the first pull and given
// at most max_rows at a time.
class GroupByCursor : public EndingCursor {
   public:
    GroupByCursor(dstd::UniquePtr<Cursor> in, ops::GroupBySpec spec,
                  std::uint64_t budget)
        : in_(std::move(in)), spec_(std::move(spec)), budget_(budget) {}

    dstd::Optional<dstd::Vector<dstd::String>> out_names() const override {
        return out_names_;
    }

    std::uint64_t resident_bytes() const override {
        // The rows pulled since the last fold are not in the memory yet.
        const std::uint64_t held =
            op_ ? op_->held_bytes() + op_->row_bytes() : 0;
        return std::max(memory_ ? memory_->bytes() : 0, held);
    }

   protected:
    coro::CoroTask<MorselResult> pull(std::int64_t max_rows) override {
        while (chunks_.empty()) {
            if (!op_) co_return MorselResult(dstd::nullopt);
            auto making = memory_->loop().run([&](bool has_waited) {
                return op_->make_piece(max_rows, has_waited);
            });
            auto made = co_await std::move(making);
            if (!made) co_return made.error();
            auto piece = op_->take_piece();
            if (!piece || !*piece) op_.reset();
            if (!piece) co_return piece.error();
            if (!*piece) co_return MorselResult(dstd::nullopt);
            out_names_ = dstd::to_strings((*piece)->names);
            Morsel out;
            out.rows = (*piece)->num_rows();
            out.columns = std::move((*piece)->columns);
            chunks_.set(std::move(out));
        }
        co_return MorselResult(
            chunks_.next(max_rows, output_share(within_hard_cap(budget_))));
    }

    void close() override {
        in_.reset();
        op_.reset();
        memory_.reset();
        chunks_ = ResultChunks();
    }

   private:
    coro::CoroTask<dstd::Result<void>> build(std::int64_t max_rows) override {
        {
            memory::detail::Scope scope{run_};
            memory_ = dstd::make_shared<ops::GroupMemory>(budget_, true);
            auto op = ops::GroupByOp::bind(std::move(spec_), budget_, memory_);
            if (!op) co_return op.error();
            op_ = std::move(*op);
        }
        bool more = true;
        while (more) {
            auto pulling = in_->next(max_rows);
            auto m = co_await std::move(pulling).or_fail();
            more = m.has_value();
            if (more && op_->take(std::move(*m))) continue;
            auto folding = memory_->loop().run(
                [&](bool has_waited) { return op_->advance(has_waited); });
            auto folded = co_await std::move(folding);
            if (!folded) co_return folded;
        }
        in_.reset();
        co_return dstd::Result<void>{};
    }

    dstd::UniquePtr<Cursor> in_;
    ops::GroupBySpec spec_;
    std::uint64_t budget_;
    memory::Pool& run_ = memory::detail::current_pool();
    dstd::SharedPtr<ops::GroupMemory> memory_;
    dstd::UniquePtr<ops::GroupByOp> op_;
    dstd::Optional<dstd::Vector<dstd::String>> out_names_;
    ResultChunks chunks_;
};

}  // namespace

namespace lazy_internal {

CursorResult make_group_by(dstd::UniquePtr<Cursor> in,
                           dstd::Vector<dstd::String> sch,
                           dstd::Vector<dstd::String> keys,
                           dstd::Vector<GroupAgg> aggs, std::uint64_t budget,
                           dstd::Vector<AggDynSpec> dyn,
                           dstd::String dyn_prefix) {
    return dstd::make_unique<GroupByCursor>(
        std::move(in),
        ops::GroupBySpec{std::move(sch),
                         std::move(keys),
                         std::move(aggs),
                         std::move(dyn),
                         std::move(dyn_prefix),
                         {}},
        budget);
}

}  // namespace lazy_internal

}  // namespace dftracer::utils::dataframe
