// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_CACHED_STATE_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_CACHED_STATE_H

#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/shutdown_singleton.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <mutex>
#include <utility>

namespace dftracer::utils::dataframe {

/// The one `State` of a process, built under `mutex` on first use and dropped
/// at the FreeCaches shutdown stage, so the exit check does not see it as a
/// leak.
template <class State>
struct CachedState {
    std::mutex mutex;
    dstd::Optional<State> value;

    /// The state, built on first call. The caller holds `mutex`.
    State& locked() {
        if (!value) value.emplace();
        return *value;
    }

    static CachedState& get() {
        return dstd::singleton_cleared_at_shutdown<CachedState, &drop>();
    }

   private:
    static void drop(CachedState& held) {
        const std::lock_guard<std::mutex> lock(held.mutex);
        held.value.reset();
    }
};

/// A process-lifetime registry of `Value`s by name. Every call locks; a value
/// removed is released after the lock, as its destructor may be plugin code.
template <class Value>
class NameRegistry {
   public:
    /// False when `name` is taken.
    static bool add(dstd::StringView name, dstd::SharedPtr<Value> value) {
        State& s = State::get();
        const std::lock_guard<std::mutex> lock(s.mutex);
        auto& map = s.locked();
        if (map.find(name) != map.end()) return false;
        map.emplace(dstd::String(name), std::move(value));
        return true;
    }

    static bool remove(dstd::StringView name) {
        State& s = State::get();
        dstd::SharedPtr<Value> removed;
        {
            const std::lock_guard<std::mutex> lock(s.mutex);
            auto& map = s.locked();
            auto it = map.find(name);
            if (it == map.end()) return false;
            removed = std::move(it->second);
            map.erase(it);
        }
        return true;
    }

    static dstd::SharedPtr<Value> find(dstd::StringView name) {
        State& s = State::get();
        const std::lock_guard<std::mutex> lock(s.mutex);
        auto& map = s.locked();
        auto it = map.find(name);
        if (it == map.end()) return nullptr;
        return it->second;
    }

    /// Every value, so a caller can use them without the lock.
    static dstd::Vector<dstd::SharedPtr<Value>> snapshot() {
        State& s = State::get();
        dstd::Vector<dstd::SharedPtr<Value>> values;
        const std::lock_guard<std::mutex> lock(s.mutex);
        values.reserve(s.locked().size());
        for (const auto& entry : s.locked()) values.push_back(entry.second);
        return values;
    }

    static dstd::Vector<dstd::String> names() {
        State& s = State::get();
        dstd::Vector<dstd::String> out;
        const std::lock_guard<std::mutex> lock(s.mutex);
        out.reserve(s.locked().size());
        for (const auto& entry : s.locked()) out.push_back(entry.first);
        return out;
    }

   private:
    using State =
        CachedState<dstd::HashMap<dstd::String, dstd::SharedPtr<Value>>>;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_CACHED_STATE_H
