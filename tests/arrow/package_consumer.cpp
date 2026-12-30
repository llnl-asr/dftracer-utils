// SPDX-License-Identifier: MIT
// Scans the trace of argv[1] and writes the grouped rows as Arrow IPC.
#include <dftracer/utils/arrow/ipc.h>
#include <dftracer/utils/dstd/shutdown.h>
#include <dftracer/utils/trace/views/view.h>

#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

static int write_grouped(dstd::Path path) {
    const auto rows = View::from_file(std::move(path))
                          .group_by({GroupKey::cat()})
                          .agg({AggSpec(AggOp::Sum, "dur")})
                          .collect()
                          .get();
    if (!rows || rows->num_rows() != 1) return 2;
    auto writer =
        arrow::Writer::to_buffer({.compression = arrow::Compression::Zstd});
    if (!writer.write(*rows) || !writer.finish()) return 3;
    return writer.take_bytes().empty() ? 4 : 0;
}

int main(int argc, char** argv) {
    if (argc != 2) return 1;
    const int status = write_grouped(dstd::Path(argv[1]));
    // A wasm program hangs at its end without this call.
    dstd::shutdown();
    return status;
}
