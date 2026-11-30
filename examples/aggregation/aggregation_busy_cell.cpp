// SPDX-License-Identifier: MIT
// Busy time per event name with a 1000 us occupancy cell.
// [START busy_cell]
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

int main() {
    auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                  .resolution(1000)
                  .group_by({GroupKey::name()})
                  .agg({{AggOp::Busy, "", "busy"}})
                  .collect()
                  .get();
    if (!df) {
        std::fprintf(stderr, "%s\n", df.error().format().c_str());
        return 1;
    }
    return 0;
}
// [END busy_cell]
