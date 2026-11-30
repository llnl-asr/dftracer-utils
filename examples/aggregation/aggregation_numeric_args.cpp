// SPDX-License-Identifier: MIT
// Sum and p90 of every numeric args field per category.
// [START numeric_args]
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

int main() {
    auto df = View::from_file(dstd::Path("counters.pfw.gz"))
                  .group_by({GroupKey::cat()})
                  .agg_numeric_args({AggSpec(AggOp::Sum),
                                     AggSpec(AggOp::Pct, "", "p90", "", 0.9)})
                  .collect()
                  .get();
    if (!df) {
        std::fprintf(stderr, "%s\n", df.error().format().c_str());
        return 1;
    }
    return 0;
}
// [END numeric_args]
