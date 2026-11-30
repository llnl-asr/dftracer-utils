// SPDX-License-Identifier: MIT
// Busy time, mean concurrency and peak concurrency per event name.
// [START busy_time]
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

int main() {
    auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                  .group_by({GroupKey::name()})
                  .agg({{AggOp::Busy, "", "busy"},
                        {AggOp::Concurrency, "", "concurrency"},
                        {AggOp::Active, "", "active"}})
                  .collect()
                  .get();
    if (!df) {
        std::fprintf(stderr, "%s\n", df.error().format().c_str());
        return 1;
    }
    return 0;
}
// [END busy_time]
