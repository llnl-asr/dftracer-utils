// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>

#include <mutex>

namespace dftracer::utils::common {

namespace {

// The published cache. Held by shared_ptr so a lookup that is under way when
// its owner ends still has a live cache. Empty outside any scope.
std::mutex g_published_mutex;
dstd::SharedPtr<InputStatCache> g_published;

dstd::SharedPtr<InputStatCache> published() {
    std::lock_guard<std::mutex> lock(g_published_mutex);
    return g_published;
}

}  // namespace

bool InputStatCache::find(dstd::PathView path, InputFileStat& out) const {
    std::shared_lock lock(mutex_);
    if (!map_) return false;
    const auto it = map_->find(path.str());
    if (it == map_->end()) return false;
    out = it->second;
    return true;
}

void InputStatCache::insert(dstd::PathView path, const InputFileStat& st) {
    std::unique_lock lock(mutex_);
    if (!map_)
        map_ = dstd::make_unique<dstd::HashMap<dstd::String, InputFileStat>>();
    map_->emplace(dstd::String(path.str()), st);
}

void InputStatCache::erase(dstd::PathView path) {
    std::unique_lock lock(mutex_);
    if (!map_) return;
    const auto it = map_->find(path.str());
    if (it != map_->end()) map_->erase(it);
}

InputStatScope::InputStatScope() {
    std::lock_guard<std::mutex> lock(g_published_mutex);
    if (g_published) return;
    cache_ = dstd::make_shared<InputStatCache>();
    g_published = cache_;
}

InputStatScope::~InputStatScope() {
    if (!cache_) return;
    std::lock_guard<std::mutex> lock(g_published_mutex);
    if (g_published == cache_) g_published.reset();
}

bool stat_input(dstd::PathView path, InputFileStat& out) {
    const dstd::SharedPtr<InputStatCache> cache = published();
    if (!cache) return stat_path(path, out);
    if (cache->find(path, out)) return true;
    if (!stat_path(path, out)) return false;
    cache->insert(path, out);
    return true;
}

bool cached_input(dstd::PathView path, InputFileStat& out) {
    const dstd::SharedPtr<InputStatCache> cache = published();
    return cache && cache->find(path, out);
}

void remember_input(dstd::PathView path, const InputFileStat& st) {
    const dstd::SharedPtr<InputStatCache> cache = published();
    if (cache) cache->insert(path, st);
}

void forget_input(dstd::PathView path) {
    const dstd::SharedPtr<InputStatCache> cache = published();
    if (cache) cache->erase(path);
}

}  // namespace dftracer::utils::common
