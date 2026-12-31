// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PLUGINS_ABI_IO_H
#define DFTRACER_UTILS_PLUGINS_ABI_IO_H

/** @file
 * dftu.svc.async_io: async file and socket I/O lent to a plugin. Optional
 * service group, fetched via dftu_plugin_host::get_service(DFTU_SVC_IO).
 * Include dftracer/utils/plugins/abi.h rather than this file directly.
 */

#include <dftracer/utils/plugins/abi/core.h>
#include <stdint.h>

/* The system's message header, for sendmsg and recvmsg. */
struct msghdr;

#ifdef __cplusplus
extern "C" {
#endif

/** One piece of a vectored call. A call that writes or sends only reads `data`.
 */
typedef struct dftu_buffer {
    void* data;
    uint64_t size;
} dftu_buffer;

/** Room for any socket address, as the system lays it out. `size` counts the
 * bytes in use, and 0 is no address. */
typedef struct dftu_socket_address {
    union {
        uint64_t align;
        uint8_t bytes[128];
    } u;
    uint32_t size;
} dftu_socket_address;

/** What a file is opened for. APPEND writes at the end only, with `write`. */
typedef int32_t dftu_access;
enum {
    DFTU_ACCESS_READ = 0,
    DFTU_ACCESS_WRITE = 1,
    DFTU_ACCESS_READ_WRITE = 2,
    DFTU_ACCESS_APPEND = 3
};

/** What `open` does with the file at the path. */
typedef int32_t dftu_creation;
enum {
    DFTU_CREATION_OPEN_EXISTING = 0, /**< fails when it does not exist */
    DFTU_CREATION_IF_NEEDED = 1,     /**< creates it when it does not exist */
    DFTU_CREATION_ONLY_IF_NEW = 2,   /**< creates it, fails when it exists */
    /** Cuts it to 0 bytes, fails when it does not exist. */
    DFTU_CREATION_TRUNCATE_EXISTING = 3,
    DFTU_CREATION_ALWAYS_NEW = 4 /**< creates it, or cuts it to 0 bytes */
};

/** How a file uses the page cache. `open` takes only NORMAL so far. */
typedef int32_t dftu_caching;
enum { DFTU_CACHING_NORMAL = 0, DFTU_CACHING_BYPASS = 1 };

/** How `open` opens a file. Every creation other than OPEN_EXISTING needs write
 * access. `mode` holds the permission bits of a new file. */
typedef struct dftu_open_options {
    uint32_t struct_size; /**< sizeof(dftu_open_options) */
    dftu_access access;
    dftu_creation creation;
    dftu_caching caching;
    uint32_t mode;
} dftu_open_options;

typedef int32_t dftu_socket_family;
enum {
    DFTU_SOCKET_FAMILY_IPV4 = 0,
    DFTU_SOCKET_FAMILY_IPV6 = 1,
    DFTU_SOCKET_FAMILY_UNIX = 2
};

typedef int32_t dftu_socket_kind;
enum { DFTU_SOCKET_KIND_STREAM = 0, DFTU_SOCKET_KIND_DATAGRAM = 1 };

/** The direction of a socket that `shutdown` ends. */
typedef int32_t dftu_shutdown_side;
enum {
    DFTU_SHUTDOWN_RECEIVE = 0,
    DFTU_SHUTDOWN_SEND = 1,
    DFTU_SHUTDOWN_BOTH = 2
};

/** A mask for `recv`, `send` and `sendv`. Do not rely on a timeout of the
 * socket to end one of them. */
typedef int32_t dftu_message_flags;
enum {
    DFTU_MESSAGE_NONE = 0,
    DFTU_MESSAGE_PEEK = 1,    /**< leaves the bytes in the socket */
    DFTU_MESSAGE_WAIT_ALL = 2 /**< waits until the whole buffer is full */
};

/** Stable stat subset, since struct stat layout is platform-dependent. */
typedef struct {
    uint64_t size;
    uint64_t mtime_ns;
    uint32_t mode;
} dftu_stat;

/** A statx result with fixed-width fields. Times are nanoseconds since the
 * epoch; the fields the kernel did not fill are zero, and `mask` says which it
 * filled. */
typedef struct {
    uint64_t attributes;
    uint64_t ino;
    uint64_t size;
    uint64_t blocks;
    uint64_t attributes_mask;
    int64_t atime_ns;
    int64_t btime_ns;
    int64_t ctime_ns;
    int64_t mtime_ns;
    uint32_t mask;
    uint32_t blksize;
    uint32_t nlink;
    uint32_t uid;
    uint32_t gid;
    uint32_t mode;
    uint32_t rdev_major;
    uint32_t rdev_minor;
    uint32_t dev_major;
    uint32_t dev_minor;
} dftu_statx;

/** The arguments of openat2, as the kernel's struct open_how names them. */
typedef struct {
    uint64_t flags;
    uint64_t mode;
    uint64_t resolve;
} dftu_open_how;

#define DFTU_SVC_IO "dftu.svc.async_io"

/** Each call starts an operation and returns its dftu_task in `*out` for the
 * host to await. A file or a socket is an int64_t, and -1 is none.
 *
 * The result slot (file, socket, byte count, offset, stat) must outlive the
 * task and is written only on success. A failed operation finishes its task
 * with DFTU_E_IO (DFTU_E_NOT_FOUND for ENOENT, DFTU_E_INVALID for EINVAL and
 * EBADF, DFTU_E_UNSUPPORTED for ENOSYS, EOPNOTSUPP and ENOTSUP) and the message
 * "<op>: <strerror> (errno N)".
 *
 * The call copies the paths, names, options and socket addresses it gets. A
 * buffer, a buffer array, a message header or a result slot that it names must
 * stay valid until the task finishes.
 *
 * The call itself returns DFTU_E_INVALID, with no task, for a NULL `out`, a
 * NULL path, name, address, `msg` or `how`, a NULL slot for a new file or
 * socket, a wrong struct_size or address size, a position over INT64_MAX in
 * pread, pwrite, preadv and pwritev, a negative buffer count, a NULL buffer
 * array with a count over 0, and an enum value or a message flag that it does
 * not know. Any other result slot may be NULL.
 *
 * An entry marked Unix or Linux exists only there. Elsewhere the call returns
 * DFTU_E_UNSUPPORTED with no task.
 */
typedef struct dftu_io {
    uint32_t struct_size; /**< sizeof(dftu_io) */
    /** `out_file` receives the file, which no child process inherits. NULL
       options open an existing file to read. */
    dftu_status (*open)(dftu_ctx* ctx, void* h, const char* path,
                        const dftu_open_options* options, int64_t* out_file,
                        dftu_task** out);
    dftu_status (*close)(dftu_ctx* ctx, void* h, int64_t file, dftu_task** out);
    /** At the file position. A regular file from `open` has none on Windows,
       where the task fails with DFTU_E_INVALID. pread works everywhere. */
    dftu_status (*read)(dftu_ctx* ctx, void* h, int64_t file, void* buf,
                        uint64_t len, int64_t* out_n, dftu_task** out);
    /** As read, or at the end of a file opened to append. */
    dftu_status (*write)(dftu_ctx* ctx, void* h, int64_t file, const void* buf,
                         uint64_t len, int64_t* out_n, dftu_task** out);
    dftu_status (*pread)(dftu_ctx* ctx, void* h, int64_t file, void* buf,
                         uint64_t len, uint64_t off, int64_t* out_n,
                         dftu_task** out);
    dftu_status (*pwrite)(dftu_ctx* ctx, void* h, int64_t file, const void* buf,
                          uint64_t len, uint64_t off, int64_t* out_n,
                          dftu_task** out);
    dftu_status (*fsync)(dftu_ctx* ctx, void* h, int64_t file, dftu_task** out);
    dftu_status (*ftruncate)(dftu_ctx* ctx, void* h, int64_t file, uint64_t len,
                             dftu_task** out);
    dftu_status (*fstat)(dftu_ctx* ctx, void* h, int64_t file,
                         dftu_stat* out_st, dftu_task** out);
    /** Unix. out_n of a vectored call receives the byte count. */
    dftu_status (*readv)(dftu_ctx* ctx, void* h, int64_t file,
                         const dftu_buffer* buffers, int32_t buffer_count,
                         int64_t* out_n, dftu_task** out);
    /** Unix. */
    dftu_status (*writev)(dftu_ctx* ctx, void* h, int64_t file,
                          const dftu_buffer* buffers, int32_t buffer_count,
                          int64_t* out_n, dftu_task** out);
    dftu_status (*preadv)(dftu_ctx* ctx, void* h, int64_t file,
                          const dftu_buffer* buffers, int32_t buffer_count,
                          uint64_t off, int64_t* out_n, dftu_task** out);
    dftu_status (*pwritev)(dftu_ctx* ctx, void* h, int64_t file,
                           const dftu_buffer* buffers, int32_t buffer_count,
                           uint64_t off, int64_t* out_n, dftu_task** out);
    /** Unix. Reposition the file offset; whence is SEEK_SET/CUR/END. out_off
       receives the resulting absolute offset. */
    dftu_status (*lseek)(dftu_ctx* ctx, void* h, int64_t file, int64_t off,
                         int32_t whence, int64_t* out_off, dftu_task** out);
    /** Unix. Zero-copy transfer of `count` bytes from in_file (a regular file)
       to out_file (a file or a socket) starting at `off`; out_n receives the
       bytes sent. */
    dftu_status (*sendfile)(dftu_ctx* ctx, void* h, int64_t out_file,
                            int64_t in_file, uint64_t off, uint64_t count,
                            int64_t* out_n, dftu_task** out);
    dftu_status (*unlink)(dftu_ctx* ctx, void* h, const char* path,
                          dftu_task** out);
    dftu_status (*rmdir)(dftu_ctx* ctx, void* h, const char* path,
                         dftu_task** out);
    dftu_status (*rename)(dftu_ctx* ctx, void* h, const char* from,
                          const char* to, dftu_task** out);
    dftu_status (*mkdir)(dftu_ctx* ctx, void* h, const char* path, int32_t mode,
                         dftu_task** out);
    /** Unix. `advice` is a POSIX_FADV_* value; a platform without fadvise
       succeeds and does nothing. */
    dftu_status (*fadvise)(dftu_ctx* ctx, void* h, int64_t file, uint64_t off,
                           uint64_t len, int32_t advice, dftu_task** out);
    /** Unix. `from_dir` and `to_dir` are open directories or AT_FDCWD. */
    dftu_status (*linkat)(dftu_ctx* ctx, void* h, int64_t from_dir,
                          const char* from, int64_t to_dir, const char* to,
                          int32_t flags, dftu_task** out);
    /** Unix. `dir` is an open directory or AT_FDCWD. */
    dftu_status (*symlinkat)(dftu_ctx* ctx, void* h, const char* target,
                             int64_t dir, const char* link, dftu_task** out);
    /** A socket with the default protocol of its family and kind. out_socket
       receives it; no child process inherits it. */
    dftu_status (*socket)(dftu_ctx* ctx, void* h, dftu_socket_family family,
                          dftu_socket_kind kind, int64_t* out_socket,
                          dftu_task** out);
    /** Closes a socket. `close` is for files. */
    dftu_status (*close_socket)(dftu_ctx* ctx, void* h, int64_t socket,
                                dftu_task** out);
    dftu_status (*connect)(dftu_ctx* ctx, void* h, int64_t socket,
                           const dftu_socket_address* address, dftu_task** out);
    dftu_status (*bind)(dftu_ctx* ctx, void* h, int64_t socket,
                        const dftu_socket_address* address, dftu_task** out);
    dftu_status (*listen)(dftu_ctx* ctx, void* h, int64_t socket,
                          int32_t backlog, dftu_task** out);
    /** Accept a connection on a listening socket. out_socket receives the new
       socket, which no child process inherits. out_peer receives the address of
       the peer and may be NULL. */
    dftu_status (*accept)(dftu_ctx* ctx, void* h, int64_t listener,
                          dftu_socket_address* out_peer, int64_t* out_socket,
                          dftu_task** out);
    dftu_status (*shutdown)(dftu_ctx* ctx, void* h, int64_t socket,
                            dftu_shutdown_side side, dftu_task** out);
    /** out_n receives the byte count, 0 when the peer sends no more. */
    dftu_status (*recv)(dftu_ctx* ctx, void* h, int64_t socket, void* buf,
                        uint64_t len, dftu_message_flags flags, int64_t* out_n,
                        dftu_task** out);
    /** out_n receives the byte count, which can be short on a stream. A closed
       peer fails the task and raises no signal, on macOS only for a socket
       that this table made. */
    dftu_status (*send)(dftu_ctx* ctx, void* h, int64_t socket, const void* buf,
                        uint64_t len, dftu_message_flags flags, int64_t* out_n,
                        dftu_task** out);
    /** Sends the buffers in order as one message, as `send` does. */
    dftu_status (*sendv)(dftu_ctx* ctx, void* h, int64_t socket,
                         const dftu_buffer* buffers, int32_t buffer_count,
                         dftu_message_flags flags, int64_t* out_n,
                         dftu_task** out);
    /** Unix. `msg` and the buffers it names stay valid until the task finishes;
       `flags` are those of sendmsg(2). out_n receives the byte count. */
    dftu_status (*sendmsg)(dftu_ctx* ctx, void* h, int64_t socket,
                           const struct msghdr* msg, int32_t flags,
                           int64_t* out_n, dftu_task** out);
    /** Unix. As sendmsg, with the flags of recvmsg(2). */
    dftu_status (*recvmsg)(dftu_ctx* ctx, void* h, int64_t socket,
                           struct msghdr* msg, int32_t flags, int64_t* out_n,
                           dftu_task** out);
    /** Unix. Waits once for `events` (POLLIN and the like) on `file`, which may
       be a socket; out_events receives the events that happened. */
    dftu_status (*poll_add)(dftu_ctx* ctx, void* h, int64_t file,
                            uint32_t events, uint32_t* out_events,
                            dftu_task** out);
    /** Linux. `dir` is AT_FDCWD for a path that is not relative to a directory.
     */
    dftu_status (*statx)(dftu_ctx* ctx, void* h, int64_t dir, const char* path,
                         int32_t flags, uint32_t mask, dftu_statx* out_st,
                         dftu_task** out);
    /** Linux. */
    dftu_status (*fallocate)(dftu_ctx* ctx, void* h, int64_t file, int32_t mode,
                             uint64_t off, uint64_t len, dftu_task** out);
    /** Linux. */
    dftu_status (*sync_file_range)(dftu_ctx* ctx, void* h, int64_t file,
                                   uint64_t off, uint64_t len, uint32_t flags,
                                   dftu_task** out);
    /** Linux. A NULL in_off or out_off is the file position, as -1 is in
       splice(2); a non-NULL offset is read when the task starts and advanced by
       the bytes moved when it ends. out_n receives the bytes moved. */
    dftu_status (*splice)(dftu_ctx* ctx, void* h, int64_t in_file,
                          int64_t* in_off, int64_t out_file, int64_t* out_off,
                          uint64_t len, uint32_t flags, int64_t* out_n,
                          dftu_task** out);
    /** Linux. out_file receives the file. `dir` is as for statx. */
    dftu_status (*openat2)(dftu_ctx* ctx, void* h, int64_t dir,
                           const char* path, const dftu_open_how* how,
                           int64_t* out_file, dftu_task** out);
    /** Linux, as are the three calls below. A get fills `value`, which has room
       for `size` bytes, and gives the size of the attribute in out_n. A set
       reads `size` bytes of `value`. */
    dftu_status (*getxattr)(dftu_ctx* ctx, void* h, const char* path,
                            const char* name, void* value, uint64_t size,
                            int64_t* out_n, dftu_task** out);
    dftu_status (*setxattr)(dftu_ctx* ctx, void* h, const char* path,
                            const char* name, const void* value, uint64_t size,
                            int32_t flags, dftu_task** out);
    dftu_status (*fgetxattr)(dftu_ctx* ctx, void* h, int64_t file,
                             const char* name, void* value, uint64_t size,
                             int64_t* out_n, dftu_task** out);
    dftu_status (*fsetxattr)(dftu_ctx* ctx, void* h, int64_t file,
                             const char* name, const void* value, uint64_t size,
                             int32_t flags, dftu_task** out);
    /** Linux. */
    dftu_status (*tee)(dftu_ctx* ctx, void* h, int64_t in_file,
                       int64_t out_file, uint64_t len, uint32_t flags,
                       int64_t* out_n, dftu_task** out);
    /** Linux. files receives the read end then the write end. */
    dftu_status (*pipe)(dftu_ctx* ctx, void* h, int64_t files[2], int32_t flags,
                        dftu_task** out);
} dftu_io;

#ifdef __cplusplus
}
#endif

#endif /* DFTRACER_UTILS_PLUGINS_ABI_IO_H */
