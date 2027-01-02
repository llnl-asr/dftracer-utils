// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_FLAME_ARENA_H
#define DFTRACER_UTILS_DATAFRAME_FLAME_ARENA_H

#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>  // StringViewMap
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <cstring>

// The folded call-tree (flamegraph) arena: the name-path rollup shared by the
// columnar flamegraph() op, the server /viz/calltree builder, and the CLI/MPI
// tools. Identical name-paths fold into one node. This is the mergeable partial
// the distributed paths reduce (merge_flame_arena), sitting on the same
// containment_walk core as the per-event call_tree() column op.

namespace dftracer::utils::dataframe {

/// One node of the folded tree. `total` is inclusive time; `self` is total
/// minus the time attributed to nested children. `kids` maps a child name,
/// which it owns, to its arena index, so a fold finds-or-creates in O(1);
/// `children` preserves the child index list.
struct FlameNode {
    dstd::String name;
    double total = 0;
    double self = 0;
    std::uint64_t count = 0;
    dftracer::utils::dstd::StringViewMap<std::uint32_t> kids;
    dstd::Vector<std::uint32_t> children;
};

namespace flame_detail {

/// The arena index of the child `name` of `parent`, made when it is not there.
inline std::uint32_t child_of(dstd::Vector<FlameNode>& arena,
                              std::uint32_t parent, dstd::StringView name) {
    const auto it = arena[parent].kids.find(name);
    if (it != arena[parent].kids.end()) return it->second;
    const auto made = static_cast<std::uint32_t>(arena.size());
    arena.emplace_back();
    arena[made].name.assign(name);
    arena[parent].kids.emplace(name, made);
    arena[parent].children.push_back(made);
    return made;
}

}  // namespace flame_detail

/// Fold one event (`name`, `dur`) as a child of `parent` in `arena`: find or
/// create the name-path child, add its stats, and return its arena index (the
/// handle a containment_walk pushes for the event's nested children). Node 0 is
/// the caller's root sentinel, so its self is left untouched. `name` is not
/// text of `arena`.
inline std::uint32_t fold_flame_node(dstd::Vector<FlameNode>& arena,
                                     dstd::StringView name, double dur,
                                     std::uint32_t parent) {
    const std::uint32_t mi = flame_detail::child_of(arena, parent, name);
    arena[mi].total += dur;
    arena[mi].self += dur;
    arena[mi].count += 1;
    if (parent != 0) arena[parent].self -= dur;
    return mi;
}

/// Merge partial tree `src` (subtree `si`) into `dst` (node `di`), summing
/// stats per name-path. New nodes are numbered depth first, each child before
/// its next sibling. `src` node names stay alive for the whole merge.
inline void merge_flame_arena(dstd::Vector<FlameNode>& dst, std::uint32_t di,
                              dstd::Span<const FlameNode> src,
                              std::uint32_t si) {
    struct Waiting {
        std::uint32_t parent;  // in `dst`
        std::uint32_t node;    // in `src`
    };
    // A stack on the heap: a trace can nest deeper than a thread's stack holds.
    dstd::Vector<Waiting> waiting;
    for (std::uint32_t d = di, s = si;;) {
        const FlameNode& from = src[s];
        FlameNode& to = dst[d];
        to.total += from.total;
        to.self += from.self;
        to.count += from.count;
        for (std::size_t c = from.children.size(); c > 1; --c)
            waiting.push_back({d, from.children[c - 1]});
        if (!from.children.empty()) {
            s = from.children[0];
        } else if (!waiting.empty()) {
            d = waiting.back().parent;
            s = waiting.back().node;
            waiting.pop_back();
        } else {
            return;
        }
        d = flame_detail::child_of(dst, d, src[s].name);
    }
}

namespace flame_detail {
template <class T>
inline void put(dstd::Vector<std::uint8_t>& b, const T& v) {
    const auto* p = reinterpret_cast<const std::uint8_t*>(&v);
    b.insert(b.end(), p, p + sizeof(T));
}
template <class T>
inline T get(const std::uint8_t*& p, const std::uint8_t* end) {
    T v{};
    if (p + sizeof(T) <= end) std::memcpy(&v, p, sizeof(T));
    p += sizeof(T);
    return v;
}
}  // namespace flame_detail

/// Serialize a partial arena to a self-contained byte blob for a distributed
/// merge (MPI gather / Dask reduce). Only the fields merge_flame_arena reads
/// are written (name/total/self/count/children); the kids map is rebuilt on
/// merge. Homogeneous-endianness transport (a cluster of like machines).
inline dstd::Vector<std::uint8_t> serialize_flame_arena(
    dstd::Span<const FlameNode> arena) {
    dstd::Vector<std::uint8_t> b;
    flame_detail::put<std::uint32_t>(b, 0x464c414du);  // 'FLAM'
    flame_detail::put<std::uint32_t>(b,
                                     static_cast<std::uint32_t>(arena.size()));
    for (const FlameNode& n : arena) {
        flame_detail::put<std::uint32_t>(
            b, static_cast<std::uint32_t>(n.name.size()));
        b.insert(b.end(), n.name.begin(), n.name.end());
        flame_detail::put<double>(b, n.total);
        flame_detail::put<double>(b, n.self);
        flame_detail::put<std::uint64_t>(b, n.count);
        flame_detail::put<std::uint32_t>(
            b, static_cast<std::uint32_t>(n.children.size()));
        for (std::uint32_t c : n.children)
            flame_detail::put<std::uint32_t>(b, c);
    }
    return b;
}

/// Inverse of serialize_flame_arena. Returns an arena mergeable via
/// merge_flame_arena (kids left empty; the merge does not read src.kids). An
/// empty/short blob, or one with a child that does not come after its parent,
/// yields an empty arena.
inline dstd::Vector<FlameNode> deserialize_flame_arena(const std::uint8_t* data,
                                                       std::size_t len) {
    dstd::Vector<FlameNode> arena;
    const std::uint8_t* p = data;
    const std::uint8_t* end = data + len;
    if (flame_detail::get<std::uint32_t>(p, end) != 0x464c414du) return arena;
    const std::uint32_t n = flame_detail::get<std::uint32_t>(p, end);
    arena.resize(n);
    for (std::uint32_t i = 0; i < n && p <= end; ++i) {
        FlameNode& nd = arena[i];
        const std::uint32_t nl = flame_detail::get<std::uint32_t>(p, end);
        if (p + nl <= end) nd.name.assign(reinterpret_cast<const char*>(p), nl);
        p += nl;
        nd.total = flame_detail::get<double>(p, end);
        nd.self = flame_detail::get<double>(p, end);
        nd.count = flame_detail::get<std::uint64_t>(p, end);
        const std::uint32_t nc = flame_detail::get<std::uint32_t>(p, end);
        nd.children.reserve(nc);
        for (std::uint32_t c = 0; c < nc; ++c) {
            const auto child = flame_detail::get<std::uint32_t>(p, end);
            if (child <= i || child >= n) return {};
            nd.children.push_back(child);
        }
    }
    return arena;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_FLAME_ARENA_H
