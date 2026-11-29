// SPDX-License-Identifier: MIT
// A custom metric: count the event lines with map_batches.
// [START custom_fold]
#include <dftracer/utils/trace/views/view.h>

#include <cstdio>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

struct MyPartial {
    std::uint64_t lines = 0;
};

int main() {
    auto fold = [](MyPartial& p, dstd::Span<const dstd::StringView> events) {
        p.lines += events.size();
    };
    auto combine = [](MyPartial&& a, MyPartial&& b) {
        return MyPartial{a.lines + b.lines};
    };

    auto result = View::from_file(dstd::Path("trace.pfw.gz"))
                      .map_batches<MyPartial>(fold, combine, /*slot_count=*/8)
                      .get();
    if (!result) {
        std::fprintf(stderr, "%s\n", result.error().format().c_str());
        return 1;
    }
    return 0;
}
// [END custom_fold]
