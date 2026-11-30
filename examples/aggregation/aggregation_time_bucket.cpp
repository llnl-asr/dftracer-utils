// SPDX-License-Identifier: MIT
// Count and summed duration per category and 1000 us time bucket.
// [START time_bucket]
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

int main() {
    auto df =
        View::from_directory(dstd::Path("traces/"))
            .get()
            .value()
            .group_by({GroupKey::cat()})
            .time_bucket(1000)
            .agg({{AggOp::Count, "", "count"}, {AggOp::Sum, "dur", "sum_dur"}})
            .collect()
            .get();
    if (!df) {
        std::fprintf(stderr, "%s\n", df.error().format().c_str());
        return 1;
    }
    return 0;
}
// [END time_bucket]
