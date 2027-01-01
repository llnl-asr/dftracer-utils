// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_CALLTREE_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_CALLTREE_H

// Call-tree (flame) presentation: serialize a folded-tree arena to the nested
// JSON the web UI draws. The scan + fold + per-group rooting now come from the
// View engine (View::flamegraph_partial); this header only turns the resulting
// arena into JSON. Internal to the server.

#include <dftracer/utils/dataframe/flame_arena.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cstdint>

namespace dftracer::utils::domains::server {

// The folded-tree node/arena and its (de)serialization live in the dataframe
// layer so the server, the columnar flamegraph() op, and the CLI share one
// core.
using dataframe::deserialize_flame_arena;
using dataframe::FlameNode;

// Emit one arena node (and its subtree) as JSON, children sorted by total,
// then by name. The text nests as deep as the calls of the trace.
template <class Builder>
void serialize_flame_node(Builder& sb, dstd::Vector<FlameNode>& arena,
                          std::uint32_t idx) {
    struct Open {
        std::uint32_t node;
        std::size_t next;  // child to write next
    };
    // A stack on the heap: a trace can nest deeper than a thread's stack holds.
    dstd::Vector<Open> open;
    const auto enter = [&](std::uint32_t at) {
        FlameNode& n = arena[at];
        sb.start_object();
        sb.append_key_value("name", n.name);
        sb.append_comma();
        sb.append_key_value("total", n.total);
        sb.append_comma();
        sb.append_key_value("self", n.self < 0 ? 0.0 : n.self);
        sb.append_comma();
        sb.append_key_value("count", n.count);
        std::sort(n.children.begin(), n.children.end(),
                  [&arena](std::uint32_t a, std::uint32_t b) {
                      const FlameNode& x = arena[a];
                      const FlameNode& y = arena[b];
                      return x.total != y.total ? x.total > y.total
                                                : x.name < y.name;
                  });
        sb.append_comma();
        sb.escape_and_append_with_quotes("children");
        sb.append_colon();
        sb.start_array();
        open.push_back({at, 0});
    };
    enter(idx);
    while (!open.empty()) {
        Open& top = open.back();
        const auto& children = arena[top.node].children;
        if (top.next == children.size()) {
            sb.end_array();
            sb.end_object();
            open.pop_back();
            continue;
        }
        if (top.next > 0) sb.append_comma();
        enter(children[top.next++]);
    }
}

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_CALLTREE_H
