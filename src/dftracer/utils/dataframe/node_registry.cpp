// SPDX-License-Identifier: MIT
// A process-lifetime, name-keyed registry of plan nodes. LazyFrame::op
// (lazyframe.cpp) is the only reader: it resolves a node once, at the .op()
// call, and the plan keeps that node alive.

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/cached_state.h>
#include <dftracer/utils/dataframe/internal/node_registry.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>

#include <utility>

namespace dftracer::utils::dataframe {

dstd::Result<void> register_node(dstd::StringView name,
                                 dstd::SharedPtr<NodeImpl> impl) {
    if (name.empty() || !impl) {
        return dstd::Error::from_format<
            "node register: the name and the node must be set">(
            dstd::Condition::InvalidArgument);
    }
    if (!NameRegistry<NodeImpl>::add(name, std::move(impl))) {
        return dstd::Error::from_format<"node '{}' is already registered">(
            dstd::Condition::InvalidArgument, name);
    }
    return {};
}

bool unregister_node(dstd::StringView name) {
    return NameRegistry<NodeImpl>::remove(name);
}

dstd::String explain_line(dstd::StringView label,
                          dstd::Span<const ExplainLine> lines) {
    dstd::String out;
    if (lines.empty()) return out;
    out = dstd::fmt<"  {}:">(label);
    bool first = true;
    for (const ExplainLine& l : lines) {
        out += first ? " " : "; ";
        first = false;
        out += dstd::fmt<"{}={}">(l.key, l.value);
    }
    return out;
}

dstd::SharedPtr<NodeImpl> find_node(dstd::StringView name) {
    return NameRegistry<NodeImpl>::find(name);
}

}  // namespace dftracer::utils::dataframe

int dftu_node_unregister(const char* name) {
    if (!name) return 1;
    return dftracer::utils::dataframe::unregister_node(name) ? 0 : 1;
}
