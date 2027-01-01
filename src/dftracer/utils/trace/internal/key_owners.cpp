// SPDX-License-Identifier: MIT
#include <dftracer/utils/trace/internal/key_owners.h>

#include <algorithm>
#include <numeric>

namespace dftracer::utils::trace::internal {

namespace {

// Up to this many keys, a scan finds one faster than a hash does.
constexpr std::size_t INDEX_AT = 32;

}  // namespace

dstd::Span<const std::size_t> KeyOwners::settle() {
    lost_.clear();
    forget();
    // In any order, a record in which no two ways meet loses nothing.
    std::size_t at = 0;
    while (at < entries_.size() && take(at)) ++at;
    if (at == entries_.size()) return lost_;

    forget();
    order_.resize(entries_.size());
    std::iota(order_.begin(), order_.end(), std::size_t{0});
    std::sort(order_.begin(), order_.end(), [&](std::size_t a, std::size_t b) {
        const auto x = ends(a);
        const auto y = ends(b);
        const auto [i, j] =
            std::mismatch(x.begin(), x.end(), y.begin(), y.end());
        if (i == x.end() && j == y.end()) return a < b;
        return i == x.end() || (j != y.end() && *i < *j);
    });
    for (const std::size_t entry : order_)
        if (!take(entry)) lost_.push_back(entry);
    return lost_;
}

dstd::Span<const std::uint32_t> KeyOwners::ends(std::size_t entry) const {
    const std::size_t begin = entries_[entry].ends_at;
    const std::size_t end = entry + 1 < entries_.size()
                                ? entries_[entry + 1].ends_at
                                : ends_.size();
    return dstd::Span<const std::uint32_t>(ends_).subspan(begin, end - begin);
}

// Whether `entry` keeps its value: it takes each key on its way that no other
// way owns, up to the first one that another way does.
bool KeyOwners::take(std::size_t entry) {
    const auto mine = ends(entry);
    const dstd::StringView key = entries_[entry].key;
    for (std::size_t i = 0; i < mine.size(); ++i) {
        const dstd::StringView part = key.substr(0, mine[i]);
        const Owned* const owned = find(part);
        if (!owned) {
            owned_.push_back({part, entry, i});
            if (!owned_at_.empty()) {
                owned_at_.emplace(part, owned_.size() - 1);
            } else if (owned_.size() > INDEX_AT) {
                for (std::size_t k = 0; k < owned_.size(); ++k)
                    owned_at_.emplace(owned_[k].key, k);
            }
            continue;
        }
        const auto theirs = ends(owned->entry);
        if (owned->step != i ||
            !std::equal(mine.begin(), mine.begin() + i, theirs.begin()))
            return false;
    }
    return true;
}

const KeyOwners::Owned* KeyOwners::find(dstd::StringView key) const {
    if (!owned_at_.empty()) {
        const auto at = owned_at_.find(key);
        return at == owned_at_.end() ? nullptr : &owned_[at->second];
    }
    for (const Owned& o : owned_)
        if (o.key == key) return &o;
    return nullptr;
}

void KeyOwners::forget() {
    owned_.clear();
    if (!owned_at_.empty()) owned_at_.clear();
}

}  // namespace dftracer::utils::trace::internal
