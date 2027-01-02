// SPDX-License-Identifier: MIT
#include <dftracer/utils/domains/server/answer_room.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz_result_cache.h>
#include <dftracer/utils/dstd/span.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::domains::server {

namespace {

constexpr dstd::StringView COPY_STEP = "viz result cache";

}  // namespace

VizResultCache::VizResultCache(std::size_t max_bytes, TraceIndex* index)
    : index_(index),
      max_bytes_(max_bytes),
      give_slot_(memory::detail::attach_cache(
          [](void* self, std::size_t want) noexcept {
              return static_cast<VizResultCache*>(self)->give(want);
          },
          this)) {}

dstd::Optional<dstd::String> VizResultCache::get(dstd::StringView key) {
    const dstd::String keys[] = {dstd::String(key)};
    auto got = get_many(dstd::Span<const dstd::String>(keys, 1));
    return std::move(got.front());
}

dstd::Vector<dstd::Optional<dstd::String>> VizResultCache::get_many(
    dstd::Span<const dstd::String> keys) {
    dstd::Vector<dstd::Optional<dstd::String>> out(keys.size());
    dstd::Vector<dstd::String> missed;
    dstd::Vector<std::size_t> missed_at;
    missed.reserve(keys.size());
    missed_at.reserve(keys.size());
    dstd::Vector<dstd::SharedPtr<const dstd::String>> hits(keys.size());
    {
        std::lock_guard<std::mutex> lk(mu_);
        for (std::size_t i = 0; i < keys.size(); ++i) {
            auto it = map_.find(keys[i]);
            if (it == map_.end()) {
                missed.emplace_back(keys[i]);
                missed_at.push_back(i);
                continue;
            }
            order_.splice(order_.begin(), order_, it->second.pos);
            hits[i] = it->second.body;
        }
    }
    // With no lock held, since a copy can take memory from this cache.
    for (std::size_t i = 0; i < hits.size(); ++i) {
        if (!hits[i]) continue;
        if (auto body = try_copy(*hits[i], COPY_STEP))
            out[i] = std::move(*body);
    }
    if (missed.empty() || index_ == nullptr) return out;
    auto stored = index_->load_viz_results(missed);
    bool computed = false;
    for (std::size_t m = 0; m < stored.size(); ++m) {
        if (!stored[m]) {
            computed = true;
            continue;
        }
        if (auto body = try_copy(*stored[m], COPY_STEP))
            put_memory(missed[m], std::move(*body));
        out[missed_at[m]] = std::move(stored[m]);
    }
    if (computed) index_->note_viz_result_compute();
    return out;
}

void VizResultCache::put(dstd::String key, dstd::StringView body) {
    if (auto kept = try_copy(body, COPY_STEP))
        put_memory(key, std::move(*kept));
    if (index_ == nullptr) return;
    if (auto written = try_copy(body, COPY_STEP))
        index_->store_viz_result(std::move(key), std::move(*written));
}

void VizResultCache::put_memory(dstd::String key, dstd::String text) {
    auto body = dstd::make_shared<const dstd::String>(std::move(text));
    std::lock_guard<std::mutex> lk(mu_);
    auto it = map_.find(key);
    if (it != map_.end()) {
        bytes_ -= it->second.body->size();
        it->second.body = std::move(body);
        bytes_ += it->second.body->size();
        order_.splice(order_.begin(), order_, it->second.pos);
        evict(max_bytes_);
        return;
    }
    if (body->size() > max_bytes_) return;  // would never fit
    order_.push_front(key);
    Entry e;
    e.body = std::move(body);
    e.pos = order_.begin();
    bytes_ += e.body->size();
    map_.emplace(std::move(key), std::move(e));
    evict(max_bytes_);
}

std::size_t VizResultCache::give(std::size_t want) noexcept {
    const std::unique_lock<std::mutex> lk(mu_, std::try_to_lock);
    if (!lk) return 0;
    const std::size_t before = bytes_;
    evict(before - std::min(want, before));
    return before - bytes_;
}

void VizResultCache::evict(std::size_t most) {
    while (bytes_ > most && !order_.empty()) {
        auto it = map_.find(order_.back());
        if (it != map_.end()) {
            bytes_ -= it->second.body->size();
            map_.erase(it);
        }
        order_.pop_back();
    }
}

}  // namespace dftracer::utils::domains::server
