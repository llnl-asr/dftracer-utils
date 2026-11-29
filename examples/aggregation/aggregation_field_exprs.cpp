// SPDX-License-Identifier: MIT
// The same aggregates written as F expressions.
// [START field_exprs]
#include <dftracer/utils/dataframe/field.h>
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;
using namespace dftracer::utils::dataframe::field;

int main() {
    auto df = View::from_file(dstd::Path("trace.pfw.gz"))
                  .group_by({GroupKey::cat()})
                  .agg({F("dur").sum(), F("dur").mean(), F.any.count()})
                  .collect()
                  .get();
    if (!df) {
        std::fprintf(stderr, "%s\n", df.error().format().c_str());
        return 1;
    }
    return 0;
}
// [END field_exprs]
