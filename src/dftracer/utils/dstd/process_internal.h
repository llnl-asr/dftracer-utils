// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_PROCESS_INTERNAL_H
#define DFTRACER_UTILS_DSTD_PROCESS_INTERNAL_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>

namespace dftracer::utils::dstd::internal {

/// The id of this process. A forked child gets its own.
std::uint64_t process_id() noexcept;

struct EnvVar {
    StringView name;
    StringView value;
};

enum class ProgramEnd : std::uint8_t { Exited, Killed };

struct ProgramResult {
    /// What the program wrote to its standard output and error, in order.
    String output;
    ProgramEnd end;
    /// The exit code, or the signal number of a killed program.
    int code;
};

/// Runs the program at @p path and waits for it. @p args leaves out the
/// program's own name. The program gets the environment of this process with
/// the variables of @p env, each named once, added or replaced. An error when
/// it did not start.
Result<ProgramResult> run_program(CStringView path,
                                  Span<const CStringView> args,
                                  Span<const EnvVar> env = {});

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_PROCESS_INTERNAL_H
