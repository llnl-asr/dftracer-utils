// SPDX-License-Identifier: MIT
// Count and duration stats per category over a folder of traces.
// [START group_by]
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

int main() {
    auto df = View::from_directory(dstd::Path("traces/"))
                  .get()
                  .value()
                  .group_by({GroupKey::cat()})
                  .agg({{AggOp::Count, "", "count"},
                        {AggOp::Sum, "dur", "sum_dur"},
                        {AggOp::Mean, "dur", "mean_dur"}})
                  .collect()
                  .get();
    if (!df) {
        std::fprintf(stderr, "%s\n", df.error().format().c_str());
        return 1;
    }
    return 0;
}
// [END group_by]
