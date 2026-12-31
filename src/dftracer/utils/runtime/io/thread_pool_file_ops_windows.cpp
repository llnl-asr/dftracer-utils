// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/os_windows.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/completion_port_windows.h>
#include <dftracer/utils/runtime/io/socket_calls_windows.h>
#include <dftracer/utils/runtime/io/socket_transfer.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <windows.h>
#include <winternl.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <mutex>
#include <type_traits>

namespace dftracer::utils::runtime::io {

using dstd::internal::to_system;

namespace {

std::int64_t negative_errno(DWORD error) noexcept {
    return -std::int64_t{dstd::internal::errno_from_windows(error)};
}

/// The negative errno of a dstd call that failed just now. An Error keeps only
/// the condition, so the number comes from the thread when it fits.
std::int64_t failure_of(const dstd::Error& error) noexcept {
    const int number = dstd::internal::errno_from_windows(::GetLastError());
    if (number != 0 &&
        dstd::internal::condition_from_errno(number) == error.condition())
        return -number;
    switch (error.condition()) {
        case dstd::Condition::InvalidArgument:
            return -EINVAL;
        case dstd::Condition::NotFound:
            return -ENOENT;
        case dstd::Condition::OutOfMemory:
            return -ENOMEM;
        case dstd::Condition::NoSpace:
            return -ENOSPC;
        case dstd::Condition::Unsupported:
            return -ENOTSUP;
        case dstd::Condition::Timeout:
            return -ETIMEDOUT;
        case dstd::Condition::Cancelled:
            return -ECANCELED;
        default:
            return -EIO;
    }
}

/// The count that the call gave, or 0 when it gives none.
template <class T>
std::int64_t result_of(const dstd::Result<T>& result) noexcept {
    if (!result.has_value()) return failure_of(result.error());
    if constexpr (std::is_same_v<T, std::size_t>) {
        return static_cast<std::int64_t>(*result);
    } else {
        return 0;
    }
}

/// The file of an operation, which its submitter owns.
class BorrowedFile {
   public:
    explicit BorrowedFile(const IoOp& op) noexcept
        : file_(dstd::File::from_native_handle(op.handle)) {}
    ~BorrowedFile() { (void)file_.release(); }
    BorrowedFile(const BorrowedFile&) = delete;
    BorrowedFile& operator=(const BorrowedFile&) = delete;

    const dstd::File* operator->() const noexcept { return &file_; }

   private:
    dstd::File file_;
};

/// Stores the buffers of a vectored operation. False for a count that no system
/// takes.
template <class Piece>
bool take_pieces(const IoOp& op, dstd::Vector<Piece>& pieces) {
    if (op.buffer_count < 0 || static_cast<std::size_t>(op.buffer_count) >
                                   dstd::File::MAX_VECTORED_BUFFERS)
        return false;
    pieces.reserve(static_cast<std::size_t>(op.buffer_count));
    for (int i = 0; i < op.buffer_count; ++i)
        pieces.emplace_back(static_cast<std::uint8_t*>(op.buffers[i].data),
                            op.buffers[i].size);
    return true;
}

/// A call that waits for a peer and that only the system can end.
struct BlockingCall {
    const IoThreadPool* pool;
    HANDLE thread;
    BlockingCall* next = nullptr;
};

/// A handle that lets another thread end the calls of this one. Null when the
/// system has no room for it.
HANDLE own_thread() noexcept {
    struct Own {
        HANDLE handle = nullptr;
        ~Own() {
            if (handle != nullptr) (void)::CloseHandle(handle);
        }
    };
    thread_local Own t_own;
    if (t_own.handle == nullptr &&
        !::DuplicateHandle(::GetCurrentProcess(), ::GetCurrentThread(),
                           ::GetCurrentProcess(), &t_own.handle,
                           THREAD_TERMINATE, FALSE, 0))
        t_own.handle = nullptr;
    return t_own.handle;
}

struct BlockingCalls {
    std::mutex mutex;
    BlockingCall* first = nullptr;
};

BlockingCalls& blocking_calls() noexcept {
    static dstd::NoDestructor<BlockingCalls> calls;
    return *calls;
}

// A cancelled call ends sooner than the shortest sleep.
constexpr int YIELDS_BEFORE_SLEEP = 100;

/// Runs @p call, which gives a GetLastError code, where @ref end_blocking_calls
/// finds it. The call must be the only one that can wait in there, because the
/// system ends whatever the thread waits for.
template <class Call>
DWORD run_in_list(const IoThreadPool& pool, Call call) {
    BlockingCalls& calls = blocking_calls();
    BlockingCall entry{&pool, own_thread()};
    if (entry.thread == nullptr) return ::GetLastError();
    {
        const std::lock_guard<std::mutex> lock(calls.mutex);
        if (pool.cancelling()) return ERROR_OPERATION_ABORTED;
        entry.next = calls.first;
        calls.first = &entry;
    }
    const DWORD error = call();
    const std::lock_guard<std::mutex> lock(calls.mutex);
    BlockingCall** at = &calls.first;
    while (*at != &entry) at = &(*at)->next;
    *at = entry.next;
    return error;
}

/// Runs one request on an overlapped pipe. @p start gives the BOOL of the call.
/// Returns 0 or a GetLastError code.
template <class Start>
DWORD run_request(HANDLE pipe, const IoThreadPool* pool, DWORD& moved,
                  Start start) {
    if (pool != nullptr && pool->cancelling()) return ERROR_OPERATION_ABORTED;
    HANDLE event = ::CreateEventW(nullptr, TRUE, FALSE, nullptr);
    if (event == nullptr) return ::GetLastError();
    OVERLAPPED request{};
    // The low bit keeps the end away from a port that the pipe may have.
    request.hEvent = to_system(dstd::internal::from_system(event) | 1);
    DWORD error = start(&request) ? 0 : ::GetLastError();
    if (error == 0 || error == ERROR_IO_PENDING || error == ERROR_MORE_DATA) {
        DWORD slice = 0;
        while (pool != nullptr &&
               ::WaitForSingleObject(event, slice) == WAIT_TIMEOUT) {
            if (pool->cancelling()) {
                (void)::CancelIoEx(pipe, &request);
                break;
            }
            slice = CANCEL_CHECK_MS;
        }
        // Also after a cancel, as the system writes to the request until its
        // end, and one that ended first has bytes.
        error = ::GetOverlappedResult(pipe, &request, &moved, TRUE)
                    ? 0
                    : ::GetLastError();
    }
    (void)::CloseHandle(event);
    return error;
}

// The numbers of the driver headers.
constexpr int ACCESS_INFORMATION = 8;
constexpr int MODE_INFORMATION = 16;

/// Reads one word about an open handle. Returns 0 or a GetLastError code.
DWORD query_word(HANDLE file, int what, ULONG& word) noexcept {
    using QueryInformation =
        NTSTATUS(NTAPI*)(HANDLE, PIO_STATUS_BLOCK, PVOID, ULONG, int);
    static const auto query = reinterpret_cast<QueryInformation>(
        reinterpret_cast<void*>(::GetProcAddress(
            ::GetModuleHandleW(L"ntdll.dll"), "NtQueryInformationFile")));
    if (query == nullptr) return ERROR_CALL_NOT_IMPLEMENTED;
    IO_STATUS_BLOCK status;
    const NTSTATUS result = query(file, &status, &word, sizeof(word), what);
    return result < 0 ? ::RtlNtStatusToDosError(result) : 0;
}

/// Runs a Write on an overlapped file, which has no position. Only a handle
/// that cannot write elsewhere says that the end is meant.
std::int64_t append(const IoOp& op) {
    ULONG access = 0;
    const DWORD error =
        query_word(to_system(op.handle), ACCESS_INFORMATION, access);
    if (error != 0) return negative_errno(error);
    if ((access & (FILE_APPEND_DATA | FILE_WRITE_DATA)) != FILE_APPEND_DATA)
        return -EINVAL;
    return result_of(BorrowedFile(op)->append(
        {static_cast<const std::byte*>(op.buffer), op.length}));
}

/// Runs a Read or a Write. Without a @p pool nothing cancels it.
std::int64_t run_sequential(const IoOp& op, const IoThreadPool* pool) {
    HANDLE file = to_system(op.handle);
    // A call with no request block on an overlapped handle can be reported as
    // ended while the system still uses the buffer, so the mode comes first.
    ULONG mode = 0;
    const DWORD unknown = query_word(file, MODE_INFORMATION, mode);
    if (unknown != 0) return negative_errno(unknown);
    const bool is_write = op.kind == IoOpKind::Write;
    const bool is_file = dstd::internal::has_offsets(op.handle);
    const bool is_synchronous =
        (mode & (FILE_SYNCHRONOUS_IO_ALERT | FILE_SYNCHRONOUS_IO_NONALERT)) !=
        0;
    if (is_file && !is_synchronous) return is_write ? append(op) : -EINVAL;
    // The system would wait for a byte of the peer.
    if (op.length == 0 && !is_file) return 0;

    const auto size =
        static_cast<DWORD>(std::min(op.length, dstd::File::MAX_IO_BYTES));
    DWORD moved = 0;
    const auto move = [&](OVERLAPPED* request) {
        DWORD* const count = request == nullptr ? &moved : nullptr;
        return is_write ? ::WriteFile(file, op.buffer, size, count, request)
                        : ::ReadFile(file, op.buffer, size, count, request);
    };
    const auto move_and_wait = [&]() -> DWORD {
        return move(nullptr) ? 0 : ::GetLastError();
    };
    DWORD error = 0;
    if (!is_synchronous) {
        error = run_request(file, pool, moved, move);
    } else if (is_file || pool == nullptr) {
        error = move_and_wait();
    } else {
        error = run_in_list(*pool, move_and_wait);
    }
    // Also with an error: a message can be longer than the buffer.
    if (moved > 0) return moved;
    if (!is_write && (error == ERROR_BROKEN_PIPE || error == ERROR_HANDLE_EOF))
        return 0;
    return negative_errno(error);
}

std::int64_t run(IoOp& op, const IoThreadPool* pool) {
    // Nothing an earlier call left shows as the error of this one.
    ::SetLastError(0);
    // Only some kinds have one.
    const auto offset = [&op] { return static_cast<std::uint64_t>(op.offset); };
    switch (op.kind) {
        case IoOpKind::Read:
        case IoOpKind::Write:
            return run_sequential(op, pool);
        case IoOpKind::Pread:
            return result_of(BorrowedFile(op)->read_at(
                offset(), {static_cast<std::uint8_t*>(op.buffer), op.length}));
        case IoOpKind::Pwrite:
            return result_of(BorrowedFile(op)->write_at(
                offset(),
                {static_cast<const std::byte*>(op.buffer), op.length}));
        case IoOpKind::Preadv: {
            dstd::Vector<dstd::Span<std::uint8_t>> pieces;
            if (!take_pieces(op, pieces)) return -EINVAL;
            return result_of(
                BorrowedFile(op)->read_vectored_at(offset(), pieces));
        }
        case IoOpKind::Pwritev: {
            dstd::Vector<dstd::ByteView> pieces;
            if (!take_pieces(op, pieces)) return -EINVAL;
            return result_of(
                BorrowedFile(op)->write_vectored_at(offset(), pieces));
        }
        case IoOpKind::Open: {
            if (op.open.caching == dstd::Caching::Bypass) return -EINVAL;
            auto opened = dstd::File::open(op.path, op.open);
            if (!opened) return failure_of(opened.error());
            op.handle = opened->release();
            return 0;
        }
        case IoOpKind::Close: {
            if (op.handle == dstd::INVALID_HANDLE) return -EBADF;
            dstd::File file = dstd::File::from_native_handle(op.handle);
            return result_of(file.close());
        }
        case IoOpKind::Fsync:
            // The flush of a pipe waits until the peer has read all of it.
            if (::GetFileType(to_system(op.handle)) == FILE_TYPE_PIPE)
                return -EINVAL;
            return result_of(BorrowedFile(op)->sync(dstd::SyncMode::All));
        case IoOpKind::Ftruncate:
            return result_of(BorrowedFile(op)->resize(offset()));
        case IoOpKind::Fstat: {
            const auto found = dstd::File::stat_of(op.handle);
            if (found) *op.stat = *found;
            return result_of(found);
        }
        case IoOpKind::Unlink:
            return negative_errno(dstd::internal::remove_entry(
                op.path, /*wants_directory=*/false));
        case IoOpKind::Rmdir:
            return negative_errno(dstd::internal::remove_entry(
                op.path, /*wants_directory=*/true));
        case IoOpKind::Rename:
            return result_of(dstd::fs::rename(op.path, op.path2));
        case IoOpKind::Mkdir: {
            const auto is_new = dstd::fs::create_directory(op.path);
            if (is_new.has_value() && !*is_new) return -EEXIST;
            const std::int64_t result = result_of(is_new);
            // Only the text of the error says that a file has the name.
            return result == -EIO && dstd::fs::stat(op.path) ? -EEXIST : result;
        }
        case IoOpKind::Call: {
            const std::int64_t result = op.call(op.call_context);
            return result < 0 ? -errno : result;
        }
        case IoOpKind::Accept:
        case IoOpKind::Recv:
        case IoOpKind::Send:
        case IoOpKind::Sendv:
        case IoOpKind::Socket:
        case IoOpKind::Connect:
        case IoOpKind::Bind:
        case IoOpKind::Listen:
        case IoOpKind::Shutdown:
        case IoOpKind::CloseSocket: {
            const std::int64_t result = run_socket_op(op);
            if (op.kind == IoOpKind::Shutdown &&
                op.side == ShutdownSide::Receive && result == 0)
                end_shut_receives();
            return result;
        }
        default:
            return -ENOSYS;
    }
}

}  // namespace

std::int64_t run_blocking(IoOp& op) noexcept { return run(op, nullptr); }

std::int64_t run_until_cancel(IoOp& op, IoThreadPool& pool) noexcept {
    return run(op, &pool);
}

void end_blocking_calls(const IoThreadPool& pool) noexcept {
    BlockingCalls& calls = blocking_calls();
    // Again and again, as a thread in the list may not be in its call yet.
    for (int tries = 0;; ++tries) {
        if (tries > 0) ::Sleep(tries < YIELDS_BEFORE_SLEEP ? 0 : 1);
        const std::lock_guard<std::mutex> lock(calls.mutex);
        bool is_empty = true;
        for (const BlockingCall* call = calls.first; call != nullptr;
             call = call->next) {
            if (call->pool != &pool) continue;
            is_empty = false;
            (void)::CancelSynchronousIo(call->thread);
        }
        if (is_empty) return;
    }
}

}  // namespace dftracer::utils::runtime::io
