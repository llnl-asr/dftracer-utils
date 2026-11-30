// SPDX-License-Identifier: MIT
// Write the per-bucket counts as a ph=2 counter trace to stdout.
// [START counter_trace]
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

struct StdoutSink : ExportSink {
    void write(dstd::StringView data) override {
        std::fwrite(data.data(), 1, data.size(), stdout);
    }
};

int main() {
    StdoutSink sink;
    auto stats = View::from_file(dstd::Path("trace.pfw.gz"))
                     .group_by({GroupKey::cat()})
                     .time_bucket(1000)
                     .agg({{AggOp::Count, "", "n"}})
                     .sink_counters(sink)
                     .get();
    if (!stats) {
        std::fprintf(stderr, "%s\n", stats.error().format().c_str());
        return 1;
    }
    return 0;
}
// [END counter_trace]
