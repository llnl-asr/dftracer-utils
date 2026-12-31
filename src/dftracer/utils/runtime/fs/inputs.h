// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_FS_INPUTS_H
#define DFTRACER_UTILS_RUNTIME_FS_INPUTS_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/input_stat.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/fs/fs.h>

#include <cstddef>

namespace dftracer::utils::runtime::fs {

/// The files of @ref expand_inputs.
struct ExpandedInputs {
    /// The files, in the order of the inputs, each once. A path that does not
    /// exist and has no wildcard stays here, as the user wrote it.
    dstd::Vector<FoundFile> files;
    /// The paths of @ref files that do not exist.
    dstd::Vector<dstd::Path> missing;
    /// One for each input, in the order of @ref files.
    struct Source {
        /// The files of @ref files that this input gave.
        std::size_t file_count = 0;
        /// The files left out because an input or a link had them already.
        std::size_t repeat_count = 0;
    };
    dstd::Vector<Source> sources;
};

struct InputOptions {
    /// What the scan of a directory finds, in the syntax of
    /// @ref dstd::fs::match_name.
    dstd::Vector<dstd::String> patterns =
        names_of(common::constants::indexer::INPUT_FILE_PATTERNS);
    /// false: a directory gives only the files in it, and one that cannot be
    /// read is an error.
    bool recursive = true;
    /// Every file that exists has the numbers of its stat.
    bool with_stat = false;
    /// false: an input that does not exist is missing, whatever its name.
    bool globs = true;
};

/// The stat of each path, in the order of @p paths: the one that the published
/// @ref common::InputStatCache keeps, else one of a single batch. @p paths must
/// stay valid until the task ends.
coro::CoroTask<dstd::Vector<dstd::Expected<common::InputFileStat, dstd::Error>>>
stat_inputs(dstd::Span<const dstd::Path> paths);

/// The file at @p path with the numbers of @p stat, which are 0 when it failed
/// or names no regular file.
FoundFile found_input(
    dstd::PathView path,
    const dstd::Expected<common::InputFileStat, dstd::Error>& stat);

/// Turns the input paths of a tool, a view or an indexer into trace files.
///
/// An input that exists is taken as it is, even when its name has a wildcard.
/// A directory is scanned for the files that @ref InputOptions::patterns names,
/// skipping `SCAN_SKIP_DIRS`. A file is taken whatever its name. An input that
/// does not exist and has `*`, `?` or `[` is a glob: its parts are matched with
/// @ref dstd::fs::glob_match_name, and a part `**` is zero or more
/// directories. A matched directory is scanned like one named by the user, a
/// matched file is taken, and `**` does not enter a symlink to a directory or
/// a directory of SCAN_SKIP_DIRS. A glob that matches nothing adds nothing. The
/// walk lists only the directories the pattern can still match in, and leaves
/// out one it cannot read, as a scan does.
///
/// Within one directory or glob the files are sorted by path. Between inputs
/// the order is that of @p inputs. With two or more inputs a file is kept once,
/// by device and inode: the first one wins, so a symlink and a hard link name
/// their file once. Each scan stats the files it lists once for it. With one
/// input nothing is stat'ed more, so a link inside one scan or glob is listed
/// as often as it is named. A folder or file named like a staging path of a
/// table writer (`.<name>.tmp-<id>`, `.<name>.old-<id>`, `.<name>.new-<id>`)
/// is left out of a scan or a glob, and so is a folder of index data. Work runs
/// as children of @p scope. @p inputs must stay valid until the task ends.
coro::CoroTask<dstd::Expected<ExpandedInputs, dstd::Error>> expand_inputs(
    coro::Scope& scope, dstd::Span<const dstd::Path> inputs,
    InputOptions options = {});

/// @ref expand_inputs on a runtime of its own with @p threads workers and
/// @p io_threads I/O threads, run to the end on the calling thread. For a tool
/// whose main thread runs no executor, so the stat calls fan out over a pool.
dstd::Expected<ExpandedInputs, dstd::Error> expand_inputs_on_pool(
    std::size_t threads, std::size_t io_threads,
    dstd::Span<const dstd::Path> inputs, InputOptions options = {});

}  // namespace dftracer::utils::runtime::fs

#endif  // DFTRACER_UTILS_RUNTIME_FS_INPUTS_H
