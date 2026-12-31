// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_BACKEND_H
#define DFTRACER_UTILS_RUNTIME_IO_BACKEND_H

#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>

struct msghdr;
struct epoll_event;

namespace dftracer::utils::runtime::io {

/// Every operation a backend runs. A kind that names Unix or Linux exists only
/// there. A backend that lacks a kind ends the operation with -ENOSYS.
enum class IoOpKind : std::uint8_t {
    /// At the file position. Works on a pipe, a socket and a terminal too.
    Read,
    /// At the file position, or at the end of a file opened with
    /// @ref dstd::Access::Append.
    Write,
    Pread,
    Pwrite,
    Open,
    Close,
    Fsync,
    Ftruncate,
    Fstat,
    Accept,
    Recv,
    Send,
    /// Unix.
    Readv,
    /// Unix.
    Writev,
    Preadv,
    Pwritev,
    /// Unix.
    Lseek,
    /// Unix.
    Sendfile,
    Call,
    /// Linux.
    Statx,
    Unlink,
    Rename,
    Mkdir,
    /// Linux.
    Fallocate,
    /// Unix. Does nothing on macOS.
    Fadvise,
    /// Linux.
    SyncFileRange,
    /// Linux.
    Splice,
    /// Linux.
    Openat2,
    /// Unix.
    Linkat,
    /// Unix.
    Symlinkat,
    /// Linux.
    Getxattr,
    /// Linux.
    Setxattr,
    /// Linux.
    Fgetxattr,
    /// Linux.
    Fsetxattr,
    Socket,
    Connect,
    Bind,
    Listen,
    Shutdown,
    /// Unix.
    Sendmsg,
    /// Unix.
    Recvmsg,
    /// Linux.
    Tee,
    /// Linux.
    Pipe,
    /// Unix.
    Madvise,
    /// Unix.
    Waitid,
    /// Linux.
    FutexWait,
    /// Linux.
    FutexWake,
    /// Linux.
    FutexWaitv,
    /// Linux.
    EpollCtl,
    /// Linux.
    EpollWait,
    /// Unix.
    PollAdd,
    /// Removes an empty directory.
    Rmdir,
    CloseSocket,
    /// Sends several pieces as one message, with the flags of @ref Send.
    Sendv
};

/// Bytes for a vectored operation. It has the layout of struct iovec on Unix.
struct Buffer {
    void* data;
    std::size_t size;
};

/// Room for any socket address, as the system lays it out. `size` counts the
/// bytes in use, and 0 is no address.
struct SocketAddress {
    alignas(8) std::byte bytes[128];
    std::uint32_t size = 0;
};

enum class SocketFamily : std::uint8_t { Ipv4, Ipv6, Unix };

enum class SocketKind : std::uint8_t { Stream, Datagram };

/// The direction that @ref IoOpKind::Shutdown ends.
enum class ShutdownSide : std::uint8_t { Receive, Send, Both };

/// A mask for the calls that send and receive.
enum class MessageFlags : std::uint8_t {
    None = 0,
    /// Leaves the bytes in the socket.
    Peek = 1,
    /// Waits until the whole buffer is full.
    WaitAll = 2
};

constexpr MessageFlags operator|(MessageFlags a, MessageFlags b) noexcept {
    return static_cast<MessageFlags>(static_cast<std::uint8_t>(a) |
                                     static_cast<std::uint8_t>(b));
}

/// Whether @p flags holds @p flag.
constexpr bool has_flag(MessageFlags flags, MessageFlags flag) noexcept {
    return (static_cast<std::uint8_t>(flags) &
            static_cast<std::uint8_t>(flag)) != 0;
}

/// The kernel's statx time, whatever the C library names it.
struct StatxTimestamp {
    std::int64_t sec;
    std::uint32_t nsec;
    std::int32_t reserved;
};

/// The kernel's struct statx, so that the layout does not depend on the C
/// library. @ref IoOpKind::Statx fills it.
struct Statx {
    std::uint32_t mask;
    std::uint32_t blksize;
    std::uint64_t attributes;
    std::uint32_t nlink;
    std::uint32_t uid;
    std::uint32_t gid;
    std::uint16_t mode;
    std::uint16_t spare0;
    std::uint64_t ino;
    std::uint64_t size;
    std::uint64_t blocks;
    std::uint64_t attributes_mask;
    StatxTimestamp atime;
    StatxTimestamp btime;
    StatxTimestamp ctime;
    StatxTimestamp mtime;
    std::uint32_t rdev_major;
    std::uint32_t rdev_minor;
    std::uint32_t dev_major;
    std::uint32_t dev_minor;
    std::uint64_t mnt_id;
    std::uint32_t dio_mem_align;
    std::uint32_t dio_offset_align;
    std::uint64_t spare3[12];
};
static_assert(sizeof(Statx) == 256, "Statx is the kernel's struct statx");

/// The kernel's struct open_how, which @ref IoOpKind::Openat2 reads.
struct OpenHow {
    std::uint64_t flags;
    std::uint64_t mode;
    std::uint64_t resolve;
};
static_assert(sizeof(OpenHow) == 24, "OpenHow is the kernel's struct open_how");

/// The kernel's struct futex_waitv: one futex that @ref IoOpKind::FutexWaitv
/// waits on. Its flags are those of @ref IO_FUTEX_SIZE_U32.
struct FutexWaitv {
    std::uint64_t value;
    std::uint64_t address;
    std::uint32_t flags;
    std::uint32_t reserved;
};
static_assert(sizeof(FutexWaitv) == 24,
              "FutexWaitv is the kernel's struct futex_waitv");

/// The futex flags of a 32 bit futex, and of one that only this process uses.
constexpr unsigned IO_FUTEX_SIZE_U32 = 0x02U;
constexpr unsigned IO_FUTEX_PRIVATE = 0x80U;

/// The mask that matches every waiter of a 32 bit futex.
constexpr std::uint64_t IO_FUTEX_MATCH_ANY = 0xffffffffU;

/// The arguments of the extended attribute operations. `value` is read by a
/// set and written by a get, with room for `size` bytes. The submitter keeps
/// it, and what it names, valid until the operation ends.
struct XattrArgs {
    const char* name;
    void* value;
    std::size_t size;
    int flags;
};

/// The mask for the fields every statx gives, as STATX_BASIC_STATS names them.
constexpr std::uint32_t STATX_BASIC_MASK = 0x7ffU;

struct IoOp;

/// Runs when an operation ends. It must not throw. It may destroy the operation
/// or submit it again.
using IoCompleteFn = void (*)(IoOp& op) noexcept;

/// A blocking call for @ref IoOpKind::Call to run. It must not throw. A failure
/// returns a negative result with errno set, as a system call does.
using BlockingFn = std::int64_t (*)(void* context) noexcept;

/**
 * @brief One I/O operation. The submitter owns it, so a submit allocates
 * nothing.
 *
 * It stays valid and in place from @ref IoBackend::submit until @ref complete
 * runs. A backend reads the fields of its kind, sets @ref result, calls
 * @ref complete once from any thread and does not touch the operation again.
 */
struct IoOp {
    // GCC 12 deletes the implicit one, as OpenOptions has initial values.
    IoOp() noexcept {}

    union {
        void* buffer = nullptr;
        /// The pieces of a vectored operation, @ref buffer_count of them.
        const Buffer* buffers;
        const char* path;
        /// The second offset for @ref IoOpKind::Splice.
        std::int64_t out_offset;
        /// Where @ref IoOpKind::Fstat stores what it finds.
        dstd::fs::FileStat* stat;
        /// The address for @ref IoOpKind::Connect and @ref IoOpKind::Bind, and
        /// where @ref IoOpKind::Accept stores the one of the peer, or null.
        SocketAddress* address;
        BlockingFn call;
        /// The message of @ref IoOpKind::Sendmsg and @ref IoOpKind::Recvmsg.
        struct msghdr* msg;
        /// The siginfo_t that @ref IoOpKind::Waitid fills.
        void* info;
        /// The events of @ref IoOpKind::EpollCtl and @ref IoOpKind::EpollWait.
        struct epoll_event* epoll_events;
        /// The two descriptors that @ref IoOpKind::Pipe fills.
        int* pipe_fds;
        /// The word of @ref IoOpKind::FutexWait and @ref IoOpKind::FutexWake.
        std::uint32_t* futex;
        /// The futexes of @ref IoOpKind::FutexWaitv.
        const FutexWaitv* futex_waitv;
    };
    union {
        /// For @ref IoOpKind::FutexWaitv the futex count.
        std::size_t length = 0;
        void* call_context;
        /// The new name for @ref IoOpKind::Rename.
        const char* path2;
        Statx* statx_out;
        const OpenHow* how;
        const XattrArgs* xattr;
        /// The id type of @ref IoOpKind::Waitid.
        int idtype;
        /// The mask of @ref IoOpKind::FutexWait and @ref IoOpKind::FutexWake.
        std::uint64_t futex_mask;
    };
    union {
        /// The position for a positional operation, the seek distance for
        /// @ref IoOpKind::Lseek and the new size for @ref IoOpKind::Ftruncate.
        /// -1 for @ref IoOpKind::Splice uses the file position. The expected
        /// value for @ref IoOpKind::FutexWait, the count for
        /// @ref IoOpKind::FutexWake and the descriptor for
        /// @ref IoOpKind::EpollCtl.
        std::int64_t offset = 0;
        /// How @ref IoOpKind::Open opens the file. A combination that
        /// @ref dstd::File::open refuses, and @ref dstd::Caching::Bypass, give
        /// -EINVAL. Fill it with std::construct_at.
        dstd::OpenOptions open;
        /// Where @ref IoOpKind::Accept stores the new socket, which blocks and
        /// is the submitter's to close.
        dstd::NativeSocket accepted;
    };
    IoCompleteFn complete = nullptr;
    void* context = nullptr;
    /// A count or 0, else a negative errno. Never a handle or a socket: those
    /// go to @ref handle, @ref socket and @ref accepted, only on success.
    std::int64_t result = 0;
    /// For the backend, while it holds the operation.
    IoOp* next = nullptr;
    IoOp* prev = nullptr;
    union {
        /// The file. @ref IoOpKind::Open and @ref IoOpKind::Openat2 store the
        /// new one here, which is the submitter's to close. The source file for
        /// @ref IoOpKind::Sendfile, @ref IoOpKind::Splice and
        /// @ref IoOpKind::Tee, the directory for @ref IoOpKind::Statx,
        /// @ref IoOpKind::Openat2, @ref IoOpKind::Linkat and
        /// @ref IoOpKind::Symlinkat and the id for @ref IoOpKind::Waitid.
        dstd::NativeHandle handle = dstd::INVALID_HANDLE;
        /// The socket of a socket operation. @ref IoOpKind::Socket stores the
        /// new one here, which is the submitter's to close.
        dstd::NativeSocket socket;
    };
    union {
        /// For @ref IoOpKind::Fallocate the mode, for @ref IoOpKind::Fadvise
        /// and @ref IoOpKind::Madvise the advice, for @ref IoOpKind::Listen the
        /// backlog, for @ref IoOpKind::Waitid the options, for
        /// @ref IoOpKind::FutexWait and @ref IoOpKind::FutexWake the futex
        /// flags, for @ref IoOpKind::EpollCtl the operation, for
        /// @ref IoOpKind::EpollWait the most events, for @ref IoOpKind::PollAdd
        /// the events and for @ref IoOpKind::Sendmsg and
        /// @ref IoOpKind::Recvmsg the flags of the system.
        int flags = 0;
        int buffer_count;
        int whence;
        SocketFamily family;
        ShutdownSide side;
    };
    union {
        /// The permission bits for @ref IoOpKind::Mkdir.
        std::uint32_t mode = 0;
        /// The destination for @ref IoOpKind::Sendfile, @ref IoOpKind::Splice
        /// and @ref IoOpKind::Tee, the new directory for
        /// @ref IoOpKind::Linkat.
        int out_fd;
        /// The field mask for @ref IoOpKind::Statx.
        std::uint32_t statx_mask;
        SocketKind socket_kind;
        /// For @ref IoOpKind::Recv, @ref IoOpKind::Send and
        /// @ref IoOpKind::Sendv.
        MessageFlags message_flags;
    };
    IoOpKind kind = IoOpKind::Read;
#ifdef _WIN32
    /// For the backend: this receive waits on a socket whose end the system can
    /// lose.
    bool can_miss_end = false;
    /// The kernel's request block (OVERLAPPED), for the backend only.
    alignas(8) std::byte request[32] = {};
#endif
};
static_assert(sizeof(dstd::OpenOptions) == 8,
              "the open options fit the field of the offset");

/**
 * @brief How operations run: on threads, on a kernel ring or anything else.
 *
 * submit, flush, in_flight and cancel_pending are thread safe.
 */
class IoBackend {
   public:
    virtual ~IoBackend() = default;

    /// Fails when the backend cannot get what it needs to run.
    virtual dstd::Result<void> start() = 0;

    /// Call it after in_flight() reads zero. An operation still running then
    /// never completes.
    virtual void stop() = 0;

    /// Takes an operation. It need not start before the next @ref flush.
    virtual void submit(IoOp& op) = 0;

    /// Starts every operation submitted so far.
    virtual int flush() { return 0; }

    /// Lets an idle worker reap completions. Gives the count it reaped.
    virtual std::size_t poll(int timeout_ms = 0) = 0;

    /// Raises the cap on the threads that run blocking operations to
    /// `threads`. A smaller count changes nothing. `eager` true starts every
    /// thread up to the cap. False for a backend with no such threads.
    virtual bool grow_threads(std::size_t threads, bool eager) {
        (void)threads;
        (void)eager;
        return false;
    }

    /// Operations still in flight that end by themselves or on
    /// @ref cancel_pending. The executor waits for zero before it stops, so no
    /// completion comes after its workers are gone, and none is lost.
    virtual std::size_t in_flight() const { return 0; }

    /// Cancel every operation that can wait on a peer and fail any submitted
    /// later. Each one completes with -ECANCELED, or with the byte count of the
    /// part it moved, so in_flight() falls to zero without waiting for the peer
    /// of a pipe or socket. A backend that runs blocking calls on threads
    /// cannot end a connect, a waitid or a futex wait and leaves them out of
    /// in_flight(). A write to a full pipe stays in it until a reader acts.
    /// Sticky until stop().
    /// Called by executor shutdown, which does not end while a task submits
    /// again after each -ECANCELED.
    virtual void cancel_pending() {}

    /// Called on a thread the executor starts, before its first operation, and
    /// again before it exits. A backend that ties operations to the thread that
    /// submits them uses these. An operation may come from any thread, attached
    /// or not.
    virtual void attach_thread() {}
    virtual void detach_thread() {}

    /// For a backend whose completions need the submitting thread. Gives a
    /// token when the calling thread should wait through @ref park instead of
    /// its own sleep, or null when it has nothing to wait for. A token needs a
    /// @ref finish_park on the same thread, whether it parked or not.
    virtual void* prepare_park() { return nullptr; }

    /// Waits for a completion on the calling thread, a @ref unpark or
    /// `timeout_ms`. It may also return early. Completions run in @ref
    /// finish_park.
    virtual void park(void* token, std::int64_t timeout_ms) {
        (void)token;
        (void)timeout_ms;
    }

    /// Ends a @ref park from any thread, or the next one with this token.
    virtual void unpark(void* token) noexcept { (void)token; }

    virtual void finish_park(void* token) { (void)token; }

    /// Human-readable name for logging.
    virtual dstd::String name() const = 0;
};

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_BACKEND_H
