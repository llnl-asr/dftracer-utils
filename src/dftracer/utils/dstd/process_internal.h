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

/// Whether a process of this system can have the id @p pid.
bool is_process_id(std::uint64_t pid) noexcept;

/// The file of the running program, empty when the system does not tell it.
String program_path();

/// The most physical memory this process has held, in bytes.
std::uint64_t peak_memory_bytes() noexcept;

/// The open-file limit of a system that has none.
inline constexpr std::uint64_t NO_OPEN_FILE_LIMIT = UINT64_MAX;

/// Lets this process open as many files as the system allows it to. Returns the
/// limit that holds then, 0 when it is not known. Only a tool may call it: a
/// library would change the limit of its host.
std::uint64_t raise_open_file_limit() noexcept;

/// How many more files this process can open, counted up to @p enough. Returns
/// @p enough when it is not known.
std::uint64_t free_open_files(std::uint64_t enough) noexcept;

/// The largest file that this process may write, in bytes.
std::uint64_t file_size_limit() noexcept;

/// The name of this machine, empty when the system does not tell it.
String host_name();

/// What the system calls its last start, empty when it does not tell it. No
/// other start has the same name, on this machine or on another.
String boot_id();

/// The name of the user of this process, empty when the system does not tell
/// it.
String user_name();

struct EnvVar {
    StringView name;
    StringView value;
};

/// Makes a write to a pipe with no reader an error and not the end of this
/// process, as it always is on Windows. Only a tool may call it.
void ignore_closed_pipes() noexcept;

enum class ProgramEnd : std::uint8_t { Exited, Killed };

struct ProgramResult {
    /// What the program wrote to its standard output and error, in order.
    String output;
    ProgramEnd end;
    /// The exit code, or what @ref kill_reason takes for a killed program.
    int code;
};

/// What ended a killed program, such as "signal 11 (SIGSEGV)".
String kill_reason(int code);

/// Runs the program at @p path and waits for it. @p args leaves out the
/// program's own name. The program gets the environment of this process with
/// the variables of @p env, each named once, added or replaced. An error when
/// it did not start.
Result<ProgramResult> run_program(CStringView path,
                                  Span<const CStringView> args,
                                  Span<const EnvVar> env = {});

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_PROCESS_INTERNAL_H
