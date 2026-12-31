// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/fileio/parallel/output_file.h>

#include <utility>

namespace dftracer::utils::fileio::parallel {

OutputFile make_output_file(dstd::Path path, dstd::NativeHandle fd) {
    OutputFile out;
    if (auto stat = dstd::File::stat_of(fd)) out.stat = *stat;
    out.real_path = dstd::fs::canonical(path).value_or(path);
    out.path = std::move(path);
    return out;
}

void remove_partial_output(const OutputFile& file) {
    if (file.stat.kind != dstd::fs::FileKind::File) return;
    for (const auto* path : {&file.real_path, &file.path}) {
        const auto now = dstd::fs::stat(*path);
        if (!now || now->dev != file.stat.dev || now->ino != file.stat.ino)
            continue;
        dstd::fs::remove(dstd::fs::canonical(*path).value_or(*path)).discard();
        return;
    }
}

}  // namespace dftracer::utils::fileio::parallel
