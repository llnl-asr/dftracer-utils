// SPDX-License-Identifier: MIT
// Containment over a trace with View: the call tree (per-event level/parent_id)
// and the folded flamegraph (name-path node frame), both from one buffered fold
// of one scan.
//
// usage: view_containment_example <trace.pfw.gz> [index_dir]

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>
#include <string>

using namespace dftracer::utils;

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr, "usage: %s <trace.pfw.gz> [index_dir]\n", argv[0]);
        return 1;
    }
    const dstd::Path file{dstd::StringView(argv[1])};
    const dstd::Path index_dir{dstd::StringView(argc > 2 ? argv[2] : "")};

    trace::views::View v = trace::views::View::from_file(file, index_dir);
    auto collected = v.containment().collect().get();
    if (!collected) {
        std::fprintf(stderr, "%s\n", collected.error().format().c_str());
        return 1;
    }
    trace::views::ContainmentResult both = std::move(*collected);

    // Call tree: every event plus its nesting level and parent row index.
    const dataframe::DataFrame& ct = both.call_tree;
    std::printf("call_tree: %lld events (columns: ",
                static_cast<long long>(ct.num_rows()));
    for (const dftracer::utils::dstd::SharedString& n : ct.names)
        std::printf("%s ", n.c_str());
    std::printf(")\n");

    // Flamegraph: events folded by root-to-node name path.
    const dataframe::DataFrame& fg = both.flamegraph;
    std::printf("flamegraph: %lld nodes\n",
                static_cast<long long>(fg.num_rows()));
    return 0;
}
