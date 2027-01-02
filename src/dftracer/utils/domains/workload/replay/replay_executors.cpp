// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/domains/workload/replay/replay.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <algorithm>
#include <chrono>
#include <cstring>

namespace dftracer::utils::domains::workload::replay {

namespace {

/**
 * Create directory path if it doesn't exist
 */
bool ensure_directory_exists(dstd::PathView path) {
    const dstd::PathView dir = path.parent();
    if (dir.empty()) return true;
    return dstd::fs::create_directories(dir).has_value();
}

}  // anonymous namespace

// =============================================================================
// PosixExecutor Implementation
// =============================================================================

bool PosixExecutor::execute(const Trace& trace, const ReplayConfig& config) {
    dstd::StringView func_name = trace.func_name;

    if (config.dry_run) {
        DFTRACER_UTILS_LOG_DEBUG("DRY RUN: Would execute POSIX {}", func_name);
        return true;
    }

    if (func_name == "open" || func_name == "open64" || func_name == "openat") {
        return execute_open(trace, config);
    } else if (func_name == "close") {
        return execute_close(trace, config);
    } else if (func_name == "read" || func_name == "pread" ||
               func_name == "pread64") {
        return execute_read(trace, config);
    } else if (func_name == "write" || func_name == "pwrite" ||
               func_name == "pwrite64") {
        return execute_write(trace, config);
    } else if (func_name == "lseek" || func_name == "lseek64") {
        return execute_seek(trace, config);
    } else if (func_name == "stat" || func_name == "stat64" ||
               func_name == "lstat" || func_name == "fstat") {
        return execute_stat(trace, config);
    }

    DFTRACER_UTILS_LOG_DEBUG("Unsupported POSIX function: {}", func_name);
    return false;
}

bool PosixExecutor::can_handle(const Trace& trace) const {
    return trace.cat == "posix" || trace.cat == "POSIX";
}

bool PosixExecutor::execute_open(const Trace& trace,
                                 const ReplayConfig& config) {
    DFTRACER_UTILS_LOG_DEBUG("Executing POSIX open");

    if (!trace.fhash.empty()) {
        const dstd::String name = dstd::fmt<"replay_file_{}">(trace.fhash);
        const dstd::Path file_path = config.output_directory.empty()
                                         ? dstd::Path(name)
                                         : config.output_directory / name;

        ensure_directory_exists(file_path);

        auto opened =
            dstd::File::open(file_path, {.access = dstd::Access::ReadWrite,
                                         .creation = dstd::Creation::IfNeeded});
        if (opened) {
            DFTRACER_UTILS_LOG_DEBUG("Opened file {} with fd {}",
                                     file_path.str(), opened->native_handle());
            open_files_[trace.fhash] = OpenFile{std::move(*opened), 0};
            return true;
        } else {
            DFTRACER_UTILS_LOG_ERROR("Failed to open file {}: {}",
                                     file_path.str(), opened.error().format());
            return false;
        }
    }

    return true;
}

bool PosixExecutor::execute_close(const Trace& trace,
                                  [[maybe_unused]] const ReplayConfig& config) {
    DFTRACER_UTILS_LOG_DEBUG("Executing POSIX close");

    auto it = open_files_.find(trace.fhash);
    if (it != open_files_.end()) {
        const auto closed = it->second.file.close();
        open_files_.erase(it);
        if (!closed) {
            DFTRACER_UTILS_LOG_ERROR("Failed to close file with hash {}: {}",
                                     trace.fhash, closed.error().format());
            return false;
        }
        DFTRACER_UTILS_LOG_DEBUG("Closed file with hash {}", trace.fhash);
    }

    return true;
}

void PosixExecutor::ensure_io_buffer(std::size_t size) {
    if (io_buffer_.size() < size) {
        io_buffer_.resize(size, 'A');
    }
}

PosixExecutor::OpenFile* PosixExecutor::prepare_io(const Trace& trace,
                                                   const ReplayConfig& config,
                                                   std::size_t& size) {
    auto it = open_files_.find(trace.fhash);
    if (it == open_files_.end() || trace.size <= 0) return nullptr;
    size = std::min(static_cast<std::size_t>(trace.size), config.max_file_size);
    ensure_io_buffer(size);
    return &it->second;
}

bool PosixExecutor::execute_read(const Trace& trace,
                                 const ReplayConfig& config) {
    DFTRACER_UTILS_LOG_DEBUG("Executing POSIX read (size: {})",
                             static_cast<long long>(trace.size));

    bool ok = true;
    std::size_t n = 0;
    if (OpenFile* file = prepare_io(trace, config, n)) {
        OpenFile& open = *file;
        const dstd::Span<std::uint8_t> out(
            reinterpret_cast<std::uint8_t*>(io_buffer_.data()), n);
        std::size_t done = 0;
        while (done < n) {
            const auto got =
                open.file.read_at(open.position + done, out.subspan(done));
            if (!got) {
                DFTRACER_UTILS_LOG_ERROR(
                    "Failed to read file with hash {} at offset {}: {}",
                    trace.fhash, open.position + done, got.error().format());
                ok = false;
                break;
            }
            // The replayed file can be shorter than the traced one.
            if (*got == 0) break;
            done += *got;
        }
        open.position += done;
        DFTRACER_UTILS_LOG_DEBUG("Read {} bytes", done);
    }

    return ok;
}

bool PosixExecutor::execute_write(const Trace& trace,
                                  const ReplayConfig& config) {
    DFTRACER_UTILS_LOG_DEBUG("Executing POSIX write (size: {})",
                             static_cast<long long>(trace.size));

    bool ok = true;
    std::size_t write_size = 0;
    if (OpenFile* file = prepare_io(trace, config, write_size)) {
        OpenFile& open = *file;
        const dstd::ByteView data(io_buffer_.data(), write_size);
        std::size_t done = 0;
        while (done < write_size) {
            const auto put =
                open.file.write_at(open.position + done, data.subspan(done));
            if (!put || *put == 0) {
                DFTRACER_UTILS_LOG_ERROR(
                    "Failed to write file with hash {} at offset {}: {}",
                    trace.fhash, open.position + done,
                    put ? dstd::String("wrote 0 bytes") : put.error().format());
                ok = false;
                break;
            }
            done += *put;
        }
        open.position += done;
        DFTRACER_UTILS_LOG_DEBUG("Wrote {} bytes", done);
    }

    return ok;
}

bool PosixExecutor::execute_seek(const Trace& trace,
                                 [[maybe_unused]] const ReplayConfig& config) {
    DFTRACER_UTILS_LOG_DEBUG("Executing POSIX seek (offset: {})",
                             static_cast<long long>(trace.offset));

    auto it = open_files_.find(trace.fhash);
    if (it != open_files_.end() && trace.offset >= 0) {
        it->second.position = static_cast<std::uint64_t>(trace.offset);
        DFTRACER_UTILS_LOG_DEBUG("Seek to offset {}",
                                 static_cast<long long>(trace.offset));
    }

    return true;
}

bool PosixExecutor::execute_stat([[maybe_unused]] const Trace& trace,
                                 [[maybe_unused]] const ReplayConfig& config) {
    DFTRACER_UTILS_LOG_DEBUG("Executing POSIX stat");

    if (!trace.fhash.empty()) {
        DFTRACER_UTILS_LOG_DEBUG("Would stat file with hash {}", trace.fhash);
    }

    return true;
}

// =============================================================================
// DFTracerExecutor Implementation
// =============================================================================

bool DFTracerExecutor::execute(const Trace& trace, const ReplayConfig& config) {
    if (config.dry_run) {
        return true;
    }

    // Sleep for the duration of the operation instead of doing actual I/O
    double duration_us = static_cast<double>(trace.time_end - trace.time_start);

    // Cap individual operation sleeps to 1ms for practical testing
    const double MAX_DFTRACER_SLEEP_US = 1.0 * 1000.0;
    if (duration_us > MAX_DFTRACER_SLEEP_US) {
        duration_us = MAX_DFTRACER_SLEEP_US;
    }

    if (config.no_sleep) {
        if (duration_us >= 100000.0) {
            DFTRACER_UTILS_LOG_DEBUG(
                "DFTracer would sleep for {:.3f} ms for {} (skipped)",
                duration_us / 1000.0, trace.func_name);
        }
    } else {
        if (duration_us >= 100.0) {
            DFTRACER_UTILS_LOG_DEBUG("DFTracer sleeping for {:.3f} ms for {}",
                                     duration_us / 1000.0, trace.func_name);
        }
        sleep_for_duration(duration_us);
    }

    return true;
}

bool DFTracerExecutor::can_handle([[maybe_unused]] const Trace& trace) const {
    return true;  // Handle all trace events
}

void DFTracerExecutor::sleep_for_duration(double duration_microseconds) {
    if (duration_microseconds <= 0) return;

    const double MAX_SLEEP_US = 10.0 * 1000.0 * 1000.0;
    if (duration_microseconds > MAX_SLEEP_US) {
        duration_microseconds = MAX_SLEEP_US;
    }

    auto sleep_duration = std::chrono::nanoseconds(
        static_cast<std::int64_t>(duration_microseconds * 1000));
    std::this_thread::sleep_for(sleep_duration);
}

}  // namespace dftracer::utils::domains::workload::replay
