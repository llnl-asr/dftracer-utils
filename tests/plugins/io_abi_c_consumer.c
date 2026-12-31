// SPDX-License-Identifier: MIT
/* A real C consumer of the dftu_io ABI. Each call returns a dftu_task; since
 * C has no coroutines, the C++ harness co_awaits them in sequence (the fd from
 * open flows into pwrite/pread/close). This proves even the async I/O vtable is
 * C-callable. */
#include <dftracer/utils/plugins/abi.h>
#include <fcntl.h>
#include <plugins/c_api_scenario.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unix_sleep.h>

#ifdef _WIN32
#include <io.h>
#include <winsock2.h>
#include <ws2tcpip.h>

#define AT_FDCWD (-100)
#define F_OK 0
#define S_ISDIR(mode) (((mode) & _S_IFMT) == _S_IFDIR)
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>
#endif

static const dftu_io* io_of(const dftu_plugin_host* h) {
    return (const dftu_io*)h->get_service(h->h, DFTU_SVC_IO);
}

static dftu_open_options open_options(dftu_access access,
                                      dftu_creation creation) {
    dftu_open_options options;
    memset(&options, 0, sizeof options);
    options.struct_size = sizeof options;
    options.access = access;
    options.creation = creation;
    options.mode = 0644;
    return options;
}

static dftu_socket_address loopback(void) {
    struct sockaddr_in addr;
    dftu_socket_address out;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    memset(&out, 0, sizeof out);
    memcpy(out.u.bytes, &addr, sizeof addr);
    out.size = sizeof addr;
    return out;
}

#ifdef _WIN32
static SOCKET os_socket(int64_t sock) { return (SOCKET)sock; }
#else
static int os_socket(int64_t sock) { return (int)sock; }
#endif

static dftu_socket_address name_of(int64_t sock) {
    dftu_socket_address out;
    socklen_t len = sizeof out.u.bytes;
    memset(&out, 0, sizeof out);
    if (getsockname(os_socket(sock), (struct sockaddr*)&out.u, &len) == 0)
        out.size = len;
    return out;
}

/* What the system tells of a file and of a socket that the host gave. */
#ifdef _WIN32
static int is_open(int64_t file) {
    DWORD flags;
    return GetHandleInformation((HANDLE)(intptr_t)file, &flags) != 0;
}

static int is_inherited(int64_t file) {
    DWORD flags = 0;
    GetHandleInformation((HANDLE)(intptr_t)file, &flags);
    return (flags & HANDLE_FLAG_INHERIT) != 0;
}

static int takes_writes(int64_t file) {
    DWORD wrote;
    OVERLAPPED at = {0};
    return WriteFile((HANDLE)(intptr_t)file, "", 0, &wrote, &at) != 0;
}

static void close_file(int64_t file) { CloseHandle((HANDLE)(intptr_t)file); }

static int is_socket(int64_t sock) {
    int kind;
    int size = sizeof kind;
    return getsockopt(os_socket(sock), SOL_SOCKET, SO_TYPE, (char*)&kind,
                      &size) == 0;
}

static int open_count(void) {
    DWORD count = 0;
    GetProcessHandleCount(GetCurrentProcess(), &count);
    return (int)count;
}
#else
static int is_open(int64_t file) { return fcntl((int)file, F_GETFD) != -1; }

static int is_inherited(int64_t file) {
    return (fcntl((int)file, F_GETFD) & FD_CLOEXEC) == 0;
}

static int takes_writes(int64_t file) {
    return (fcntl((int)file, F_GETFL) & O_ACCMODE) != O_RDONLY;
}

static void close_file(int64_t file) { close((int)file); }

static int is_socket(int64_t sock) { return is_open(sock); }

static int open_count(void) {
    int count = 0;
    for (int fd = 0; fd < 4096; ++fd) count += is_open(fd);
    return count;
}
#endif

dftu_status dftu_test_io_open(dftu_ctx* ctx, const dftu_plugin_host* h,
                              const char* path, int64_t* fd, dftu_task** t) {
    const dftu_io* io = io_of(h);
    if (!io) {
        *fd = -1;
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no io service");
    }
    const dftu_open_options options =
        open_options(DFTU_ACCESS_READ_WRITE, DFTU_CREATION_ALWAYS_NEW);
    return io->open(ctx, h->h, path, &options, fd, t);
}

/* Opens read-only, so a missing path fails the task with DFTU_E_NOT_FOUND. */
dftu_status dftu_test_io_open_existing(dftu_ctx* ctx, const dftu_plugin_host* h,
                                       const char* path, int64_t* fd,
                                       dftu_task** t) {
    return io_of(h)->open(ctx, h->h, path, NULL, fd, t);
}

dftu_status dftu_test_io_pwrite(dftu_ctx* ctx, const dftu_plugin_host* h,
                                int64_t fd, const void* buf, uint64_t len,
                                uint64_t off, int64_t* n, dftu_task** t) {
    return io_of(h)->pwrite(ctx, h->h, fd, buf, len, off, n, t);
}

dftu_status dftu_test_io_pread(dftu_ctx* ctx, const dftu_plugin_host* h,
                               int64_t fd, void* buf, uint64_t len,
                               uint64_t off, int64_t* n, dftu_task** t) {
    return io_of(h)->pread(ctx, h->h, fd, buf, len, off, n, t);
}

dftu_status dftu_test_io_close(dftu_ctx* ctx, const dftu_plugin_host* h,
                               int64_t fd, dftu_task** t) {
    return io_of(h)->close(ctx, h->h, fd, t);
}

/* The scenarios below start an op, ask the harness to run its task and check
 * the status and the message. A call that is refused up front (no task) is
 * checked the same way. */
void dftu_test_io_fs_ops(dftu_ctx* ctx, const dftu_plugin_host* h,
                         const dftu_test_harness* hn, const char* dir) {
    scn sc = {ctx, h, hn, {0}};
    scn* s = &sc;
    const dftu_io* io = io_of(h);
    char a[512], b[512], c[512], l[512], missing[512];
    dftu_task* t = NULL;
    snprintf(a, sizeof a, "%s/fs_a", dir);
    snprintf(b, sizeof b, "%s/fs_b", dir);
    snprintf(c, sizeof c, "%s/fs_c", dir);
    snprintf(l, sizeof l, "%s/fs_link", dir);
    snprintf(missing, sizeof missing, "%s/fs_missing", dir);
    struct stat st;

    expect_status(s, "mkdir", finish(s, io->mkdir(ctx, h->h, a, 0755, &t), &t),
                  DFTU_OK, NULL);
    hn->expect("mkdir made a directory",
               stat(a, &st) == 0 && S_ISDIR(st.st_mode));
    expect_status(s, "mkdir twice fails",
                  finish(s, io->mkdir(ctx, h->h, a, 0755, &t), &t), DFTU_E_IO,
                  "mkdir");

    expect_status(s, "rename", finish(s, io->rename(ctx, h->h, a, b, &t), &t),
                  DFTU_OK, NULL);
    hn->expect("rename moved it", stat(a, &st) != 0 && stat(b, &st) == 0);
    expect_status(s, "rename of a missing path",
                  finish(s, io->rename(ctx, h->h, missing, c, &t), &t),
                  DFTU_E_NOT_FOUND, "rename");

#ifndef _WIN32
    expect_status(s, "symlinkat",
                  finish(s, io->symlinkat(ctx, h->h, b, AT_FDCWD, l, &t), &t),
                  DFTU_OK, NULL);
    hn->expect("symlinkat made a link",
               lstat(l, &st) == 0 && S_ISLNK(st.st_mode));
    expect_status(s, "symlinkat over an existing path",
                  finish(s, io->symlinkat(ctx, h->h, b, AT_FDCWD, l, &t), &t),
                  DFTU_E_IO, "symlinkat");
    expect_status(s, "unlink of the link",
                  finish(s, io->unlink(ctx, h->h, l, &t), &t), DFTU_OK, NULL);
#endif
    expect_status(s, "unlink of a missing path",
                  finish(s, io->unlink(ctx, h->h, missing, &t), &t),
                  DFTU_E_NOT_FOUND, "unlink");

#ifndef _WIN32
    int fd = open(c, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    hn->expect("setup file", fd >= 0);
    if (fd >= 0) close(fd);
    snprintf(l, sizeof l, "%s/fs_hard", dir);
    expect_status(
        s, "linkat",
        finish(s, io->linkat(ctx, h->h, AT_FDCWD, c, AT_FDCWD, l, 0, &t), &t),
        DFTU_OK, NULL);
    hn->expect("linkat made a second name",
               stat(l, &st) == 0 && st.st_nlink == 2);
    expect_status(
        s, "linkat of a missing path",
        finish(s, io->linkat(ctx, h->h, AT_FDCWD, missing, AT_FDCWD, a, 0, &t),
               &t),
        DFTU_E_NOT_FOUND, "linkat");
    unlink(l);

    fd = open(c, O_RDWR);
    expect_status(s, "fadvise",
                  finish(s, io->fadvise(ctx, h->h, fd, 0, 0, 0, &t), &t),
                  DFTU_OK, NULL);
#ifdef __linux__
    expect_status(s, "fadvise on a bad descriptor",
                  finish(s, io->fadvise(ctx, h->h, -1, 0, 0, 0, &t), &t),
                  DFTU_E_INVALID, "fadvise");
#endif
    if (fd >= 0) close(fd);
    unlink(c);
#endif

    expect_status(s, "rmdir", finish(s, io->rmdir(ctx, h->h, b, &t), &t),
                  DFTU_OK, NULL);
    expect_status(s, "rmdir of a missing path",
                  finish(s, io->rmdir(ctx, h->h, b, &t), &t), DFTU_E_NOT_FOUND,
                  "rmdir");
    expect_status(s, "unlink with a NULL path", io->unlink(ctx, h->h, NULL, &t),
                  DFTU_E_INVALID, NULL);
}

void dftu_test_io_socket_ops(dftu_ctx* ctx, const dftu_plugin_host* h,
                             const dftu_test_harness* hn) {
    scn sc = {ctx, h, hn, {0}};
    scn* s = &sc;
    const dftu_io* io = io_of(h);
    dftu_task* t = NULL;
    int64_t srv = -1, cli = -1, conn = -1;

    expect_status(s, "socket",
                  finish(s,
                         io->socket(ctx, h->h, DFTU_SOCKET_FAMILY_IPV4,
                                    DFTU_SOCKET_KIND_STREAM, &srv, &t),
                         &t),
                  DFTU_OK, NULL);
    expect_status(s, "socket",
                  finish(s,
                         io->socket(ctx, h->h, DFTU_SOCKET_FAMILY_IPV4,
                                    DFTU_SOCKET_KIND_STREAM, &cli, &t),
                         &t),
                  DFTU_OK, NULL);
    if (srv < 0 || cli < 0) return;

    dftu_socket_address addr = loopback();
    if (!expect_status(s, "bind",
                       finish(s, io->bind(ctx, h->h, srv, &addr, &t), &t),
                       DFTU_OK, NULL))
        return;
    expect_status(s, "bind on a bad descriptor",
                  finish(s, io->bind(ctx, h->h, -1, &addr, &t), &t),
                  DFTU_E_INVALID, "bind");
    if (!expect_status(s, "listen",
                       finish(s, io->listen(ctx, h->h, srv, 4, &t), &t),
                       DFTU_OK, NULL))
        return;
    expect_status(s, "listen on a bad descriptor",
                  finish(s, io->listen(ctx, h->h, -1, 4, &t), &t),
                  DFTU_E_INVALID, "listen");

    addr = name_of(srv);
    hn->expect("getsockname", addr.size != 0);
    if (!expect_status(s, "connect",
                       finish(s, io->connect(ctx, h->h, cli, &addr, &t), &t),
                       DFTU_OK, NULL))
        return;
    expect_status(s, "connect on a bad descriptor",
                  finish(s, io->connect(ctx, h->h, -1, &addr, &t), &t),
                  DFTU_E_INVALID, "connect");
    expect_status(s, "connect with a NULL address",
                  io->connect(ctx, h->h, cli, NULL, &t), DFTU_E_INVALID, NULL);
    expect_status(s, "accept",
                  finish(s, io->accept(ctx, h->h, srv, NULL, &conn, &t), &t),
                  DFTU_OK, NULL);
    if (conn < 0) return;

#ifndef _WIN32
    char out_buf[] = "ping";
    struct iovec out_iov = {out_buf, 4};
    struct msghdr out_msg;
    memset(&out_msg, 0, sizeof out_msg);
    out_msg.msg_iov = &out_iov;
    out_msg.msg_iovlen = 1;
    int64_t sent = 0;
    expect_status(
        s, "sendmsg",
        finish(s, io->sendmsg(ctx, h->h, cli, &out_msg, 0, &sent, &t), &t),
        DFTU_OK, NULL);
    hn->expect("sendmsg sent four bytes", sent == 4);
    expect_status(
        s, "sendmsg on a bad descriptor",
        finish(s, io->sendmsg(ctx, h->h, -1, &out_msg, 0, &sent, &t), &t),
        DFTU_E_INVALID, "sendmsg");

    uint32_t happened = 0;
    expect_status(
        s, "poll_add",
        finish(s, io->poll_add(ctx, h->h, conn, POLLIN, &happened, &t), &t),
        DFTU_OK, NULL);
    hn->expect("poll_add saw POLLIN", (happened & POLLIN) != 0);

    char in_buf[8] = {0};
    struct iovec in_iov = {in_buf, sizeof in_buf};
    struct msghdr in_msg;
    memset(&in_msg, 0, sizeof in_msg);
    in_msg.msg_iov = &in_iov;
    in_msg.msg_iovlen = 1;
    int64_t got = 0;
    expect_status(
        s, "recvmsg",
        finish(s, io->recvmsg(ctx, h->h, conn, &in_msg, 0, &got, &t), &t),
        DFTU_OK, NULL);
    hn->expect("recvmsg got the message",
               got == 4 && memcmp(in_buf, "ping", 4) == 0);
    expect_status(
        s, "recvmsg on a bad descriptor",
        finish(s, io->recvmsg(ctx, h->h, -1, &in_msg, 0, &got, &t), &t),
        DFTU_E_INVALID, "recvmsg");
#endif

    expect_status(
        s, "shutdown",
        finish(s, io->shutdown(ctx, h->h, cli, DFTU_SHUTDOWN_SEND, &t), &t),
        DFTU_OK, NULL);
    expect_status(
        s, "shutdown on a bad descriptor",
        finish(s, io->shutdown(ctx, h->h, -1, DFTU_SHUTDOWN_SEND, &t), &t),
        DFTU_E_INVALID, "shutdown");
#ifndef _WIN32
    expect_status(
        s, "poll_add on a bad descriptor",
        finish(s, io->poll_add(ctx, h->h, -1, POLLIN, &happened, &t), &t),
        DFTU_E_INVALID, "poll_add");
#endif

    for (int i = 0; i < 3; ++i) {
        const int64_t sock = i == 0 ? conn : i == 1 ? cli : srv;
        expect_status(s, "close_socket",
                      finish(s, io->close_socket(ctx, h->h, sock, &t), &t),
                      DFTU_OK, NULL);
    }
}

/* Opens `path` and gives the file, or -1 after a failure that `want` names. */
static int64_t open_as(scn* s, const char* what, const char* path,
                       dftu_access access, dftu_creation creation,
                       dftu_status want) {
    const dftu_open_options options = open_options(access, creation);
    dftu_task* t = NULL;
    int64_t file = -7;
    expect_status(s, what,
                  finish(s,
                         io_of(s->host)->open(s->ctx, s->host->h, path,
                                              &options, &file, &t),
                         &t),
                  want, "open");
    s->hn->expect(what, want == DFTU_OK ? file >= 0 : file == -7);
    return file;
}

static void check_written_and_close(scn* s, int64_t file, const char* text,
                                    int64_t n) {
    dftu_task* t = NULL;
    s->hn->expect("the write wrote it all", n == (int64_t)strlen(text));
    expect_status(
        s, "close",
        finish(s, io_of(s->host)->close(s->ctx, s->host->h, file, &t), &t),
        DFTU_OK, NULL);
    s->hn->expect("close closed it", !is_open(file));
}

static void write_and_close(scn* s, int64_t file, const char* text) {
    dftu_task* t = NULL;
    int64_t n = 0;
    expect_status(s, "pwrite",
                  finish(s,
                         io_of(s->host)->pwrite(s->ctx, s->host->h, file, text,
                                                strlen(text), 0, &n, &t),
                         &t),
                  DFTU_OK, NULL);
    check_written_and_close(s, file, text, n);
}

static void append_and_close(scn* s, int64_t file, const char* text) {
    dftu_task* t = NULL;
    int64_t n = 0;
    expect_status(s, "write",
                  finish(s,
                         io_of(s->host)->write(s->ctx, s->host->h, file, text,
                                               strlen(text), &n, &t),
                         &t),
                  DFTU_OK, NULL);
    check_written_and_close(s, file, text, n);
}

static int64_t size_of(const char* path) {
    struct stat st;
    return stat(path, &st) == 0 ? (int64_t)st.st_size : -1;
}

/* The calls on an open file that no other scenario runs. */
static void check_file_calls(scn* s, const char* path) {
    const dftu_io* io = io_of(s->host);
    dftu_ctx* ctx = s->ctx;
    void* h = s->host->h;
    dftu_task* t = NULL;
    char one[2] = {0}, two[4] = {0};
    const dftu_buffer pieces[2] = {{one, 2}, {two, 4}};
    int64_t n = 0;
    int64_t file = open_as(s, "always new", path, DFTU_ACCESS_READ_WRITE,
                           DFTU_CREATION_ALWAYS_NEW, DFTU_OK);
    expect_status(
        s, "pwrite",
        finish(s, io->pwrite(ctx, h, file, "abcdefgh", 8, 0, &n, &t), &t),
        DFTU_OK, NULL);
    expect_status(s, "fsync", finish(s, io->fsync(ctx, h, file, &t), &t),
                  DFTU_OK, NULL);
#ifdef _WIN32
    expect_status(s, "preadv",
                  finish(s, io->preadv(ctx, h, file, pieces, 2, 0, &n, &t), &t),
                  DFTU_OK, NULL);
#else
    expect_status(s, "readv",
                  finish(s, io->readv(ctx, h, file, pieces, 2, &n, &t), &t),
                  DFTU_OK, NULL);
#endif
    s->hn->expect("readv filled the pieces in order",
                  n == 6 && !memcmp(one, "ab", 2) && !memcmp(two, "cdef", 4));
    expect_status(s, "ftruncate",
                  finish(s, io->ftruncate(ctx, h, file, 3, &t), &t), DFTU_OK,
                  NULL);
    s->hn->expect("ftruncate cut it", size_of(path) == 3);

    write_and_close(s, file, "");
}

void dftu_test_io_open_modes(dftu_ctx* ctx, const dftu_plugin_host* h,
                             const dftu_test_harness* hn, const char* dir) {
    scn sc = {ctx, h, hn, {0}};
    scn* s = &sc;
    const dftu_io* io = io_of(h);
    dftu_task* t = NULL;
    char a[512], b[512];
    snprintf(a, sizeof a, "%s/open_a", dir);
    snprintf(b, sizeof b, "%s/open_b", dir);

    open_as(s, "open existing, missing", a, DFTU_ACCESS_READ,
            DFTU_CREATION_OPEN_EXISTING, DFTU_E_NOT_FOUND);
    open_as(s, "truncate existing, missing", a, DFTU_ACCESS_WRITE,
            DFTU_CREATION_TRUNCATE_EXISTING, DFTU_E_NOT_FOUND);
    hn->expect("neither made the file", size_of(a) == -1);

    int64_t file = open_as(s, "if needed, new", a, DFTU_ACCESS_READ_WRITE,
                           DFTU_CREATION_IF_NEEDED, DFTU_OK);
    hn->expect("no child process inherits it", !is_inherited(file));
    write_and_close(s, file, "four");
    file = open_as(s, "if needed, existing", a, DFTU_ACCESS_WRITE,
                   DFTU_CREATION_IF_NEEDED, DFTU_OK);
    hn->expect("if needed keeps the bytes", size_of(a) == 4);
    write_and_close(s, file, "FO");
    file = open_as(s, "append", a, DFTU_ACCESS_APPEND,
                   DFTU_CREATION_OPEN_EXISTING, DFTU_OK);
    append_and_close(s, file, "++");
    hn->expect("append wrote at the end", size_of(a) == 6);

    open_as(s, "only if new, existing", a, DFTU_ACCESS_WRITE,
            DFTU_CREATION_ONLY_IF_NEW, DFTU_E_IO);
    file = open_as(s, "only if new, new", b, DFTU_ACCESS_WRITE,
                   DFTU_CREATION_ONLY_IF_NEW, DFTU_OK);
    write_and_close(s, file, "new");

    file = open_as(s, "truncate existing, existing", a, DFTU_ACCESS_WRITE,
                   DFTU_CREATION_TRUNCATE_EXISTING, DFTU_OK);
    hn->expect("truncate existing cut it", size_of(a) == 0);
    write_and_close(s, file, "again");
    file = open_as(s, "always new, existing", a, DFTU_ACCESS_WRITE,
                   DFTU_CREATION_ALWAYS_NEW, DFTU_OK);
    hn->expect("always new cut it", size_of(a) == 0);
    write_and_close(s, file, "last");
    unlink(b);
    file = open_as(s, "always new, new", b, DFTU_ACCESS_WRITE,
                   DFTU_CREATION_ALWAYS_NEW, DFTU_OK);

    /* A number past the range of a descriptor names no file, not this one. */
    expect_status(
        s, "close of a number out of range",
        finish(s, io->close(ctx, h->h, file + ((int64_t)1 << 32), &t), &t),
        DFTU_E_INVALID, "close");
    hn->expect("the file is still open", is_open(file));
    write_and_close(s, file, "b");

    int64_t none = -1;
    expect_status(s, "NULL options open to read",
                  finish(s, io->open(ctx, h->h, a, NULL, &none, &t), &t),
                  DFTU_OK, NULL);
    hn->expect("read only", !takes_writes(none));
    close_file(none);

    check_file_calls(s, b);

    /* Options that are known but do not go together fail the task. */
    open_as(s, "a creation that needs write access", b, DFTU_ACCESS_READ,
            DFTU_CREATION_ALWAYS_NEW, DFTU_E_INVALID);
    dftu_open_options options =
        open_options(DFTU_ACCESS_READ, DFTU_CREATION_OPEN_EXISTING);
    options.caching = DFTU_CACHING_BYPASS;
    expect_status(s, "bypass",
                  finish(s, io->open(ctx, h->h, a, &options, &none, &t), &t),
                  DFTU_E_INVALID, "open");
    unlink(a);
    unlink(b);
}

void dftu_test_io_messages(dftu_ctx* ctx, const dftu_plugin_host* h,
                           const dftu_test_harness* hn) {
    scn sc = {ctx, h, hn, {0}};
    scn* s = &sc;
    const dftu_io* io = io_of(h);
    dftu_task* t = NULL;
    int64_t srv = -1, cli = -1, conn = -1, n = 0;
    dftu_socket_address addr = loopback();
    dftu_socket_address peer;
    char buf[16] = {0};

    expect_status(s, "socket",
                  finish(s,
                         io->socket(ctx, h->h, DFTU_SOCKET_FAMILY_IPV4,
                                    DFTU_SOCKET_KIND_STREAM, &srv, &t),
                         &t),
                  DFTU_OK, NULL);
    expect_status(s, "socket",
                  finish(s,
                         io->socket(ctx, h->h, DFTU_SOCKET_FAMILY_IPV4,
                                    DFTU_SOCKET_KIND_STREAM, &cli, &t),
                         &t),
                  DFTU_OK, NULL);
    expect_status(s, "bind", finish(s, io->bind(ctx, h->h, srv, &addr, &t), &t),
                  DFTU_OK, NULL);
    expect_status(s, "listen", finish(s, io->listen(ctx, h->h, srv, 1, &t), &t),
                  DFTU_OK, NULL);
    addr = name_of(srv);
    if (!expect_status(s, "connect",
                       finish(s, io->connect(ctx, h->h, cli, &addr, &t), &t),
                       DFTU_OK, NULL))
        return;
    memset(&peer, 0xff, sizeof peer);
    if (!expect_status(
            s, "accept",
            finish(s, io->accept(ctx, h->h, srv, &peer, &conn, &t), &t),
            DFTU_OK, NULL))
        return;
    addr = name_of(cli);
#ifndef _WIN32
    hn->expect("the new socket blocks, so a receive waits",
               (fcntl((int)conn, F_GETFL) & O_NONBLOCK) == 0);
#endif
    hn->expect("accept gave the address of the peer",
               peer.size == addr.size &&
                   memcmp(peer.u.bytes, addr.u.bytes, addr.size) == 0);

    char one[] = "one", two[] = "-two", three[] = "-three";
    const dftu_buffer pieces[3] = {{one, 3}, {two, 4}, {three, 6}};
    expect_status(
        s, "sendv",
        finish(s,
               io->sendv(ctx, h->h, cli, pieces, 3, DFTU_MESSAGE_NONE, &n, &t),
               &t),
        DFTU_OK, NULL);
    hn->expect("sendv sent every piece", n == 13);
    if (n != 13) return;
    expect_status(
        s, "recv with peek",
        finish(s, io->recv(ctx, h->h, conn, buf, 3, DFTU_MESSAGE_PEEK, &n, &t),
               &t),
        DFTU_OK, NULL);
    hn->expect("peek read the first bytes", n == 3 && !memcmp(buf, "one", 3));
    expect_status(s, "recv after peek",
                  finish(s,
                         io->recv(ctx, h->h, conn, buf, 13,
                                  DFTU_MESSAGE_WAIT_ALL, &n, &t),
                         &t),
                  DFTU_OK, NULL);
    hn->expect("peek left them in the socket, and the pieces are in order",
               n == 13 && !memcmp(buf, "one-two-three", 13));
    expect_status(
        s, "send",
        finish(s,
               io->send(ctx, h->h, conn, "back", 4, DFTU_MESSAGE_NONE, &n, &t),
               &t),
        DFTU_OK, NULL);
    hn->expect("send sent it all", n == 4);
    if (n != 4) return;
    expect_status(s, "recv",
                  finish(s,
                         io->recv(ctx, h->h, cli, buf, sizeof buf,
                                  DFTU_MESSAGE_NONE, &n, &t),
                         &t),
                  DFTU_OK, NULL);
    hn->expect("recv got it", n == 4 && !memcmp(buf, "back", 4));

    expect_status(s, "close_socket",
                  finish(s, io->close_socket(ctx, h->h, cli, &t), &t), DFTU_OK,
                  NULL);
    hn->expect("close_socket closed it", !is_socket(cli));
    expect_status(s, "recv from a closed peer",
                  finish(s,
                         io->recv(ctx, h->h, conn, buf, sizeof buf,
                                  DFTU_MESSAGE_NONE, &n, &t),
                         &t),
                  DFTU_OK, NULL);
    hn->expect("a closed peer sends no more", n == 0);
    expect_status(s, "close_socket on a bad descriptor",
                  finish(s, io->close_socket(ctx, h->h, -1, &t), &t),
                  DFTU_E_INVALID, "close_socket");
    expect_status(s, "close_socket",
                  finish(s, io->close_socket(ctx, h->h, conn, &t), &t), DFTU_OK,
                  NULL);
    expect_status(s, "close_socket",
                  finish(s, io->close_socket(ctx, h->h, srv, &t), &t), DFTU_OK,
                  NULL);
}

/* The call must fail at once and start nothing. */
#define EXPECT_REFUSED(what, call)                            \
    do {                                                      \
        t = NULL;                                             \
        expect_status(s, what, (call), DFTU_E_INVALID, NULL); \
        hn->expect(what " starts no task", t == NULL);        \
    } while (0)

void dftu_test_io_refusals(dftu_ctx* ctx, const dftu_plugin_host* h,
                           const dftu_test_harness* hn, const char* dir) {
    scn sc = {ctx, h, hn, {0}};
    scn* s = &sc;
    const dftu_io* io = io_of(h);
    dftu_task* t = NULL;
    char path[512];
    char text[] = "x";
    int64_t out = -7;
    int64_t n = -7;
    snprintf(path, sizeof path, "%s/refused", dir);
    dftu_buffer piece = {text, 1};
    dftu_open_options options =
        open_options(DFTU_ACCESS_WRITE, DFTU_CREATION_ALWAYS_NEW);
    dftu_socket_address address = loopback();

    hn->expect("the service has no old name",
               h->get_service(h->h, "dftu.svc.io") == NULL);
    const int before = open_count();

    EXPECT_REFUSED("open with no slot",
                   io->open(ctx, h->h, path, &options, NULL, &t));
    EXPECT_REFUSED("open with no path",
                   io->open(ctx, h->h, NULL, &options, &out, &t));
    dftu_open_options bad = options;
    bad.struct_size = 4;
    EXPECT_REFUSED("open with a short options struct",
                   io->open(ctx, h->h, path, &bad, &out, &t));
    bad.struct_size = sizeof bad + 1;
    EXPECT_REFUSED("open with a long options struct",
                   io->open(ctx, h->h, path, &bad, &out, &t));
    for (int i = 0; i < 2; ++i) {
        bad = options;
        bad.access = i == 0 ? -1 : DFTU_ACCESS_APPEND + 1;
        EXPECT_REFUSED("open with an unknown access",
                       io->open(ctx, h->h, path, &bad, &out, &t));
        bad = options;
        bad.creation = i == 0 ? -1 : DFTU_CREATION_ALWAYS_NEW + 1;
        EXPECT_REFUSED("open with an unknown creation",
                       io->open(ctx, h->h, path, &bad, &out, &t));
        bad = options;
        bad.caching = i == 0 ? -1 : DFTU_CACHING_BYPASS + 1;
        EXPECT_REFUSED("open with an unknown caching",
                       io->open(ctx, h->h, path, &bad, &out, &t));
        EXPECT_REFUSED(
            "socket with an unknown family",
            io->socket(ctx, h->h, i == 0 ? -1 : DFTU_SOCKET_FAMILY_UNIX + 1,
                       DFTU_SOCKET_KIND_STREAM, &out, &t));
        EXPECT_REFUSED(
            "socket with an unknown kind",
            io->socket(ctx, h->h, DFTU_SOCKET_FAMILY_IPV4,
                       i == 0 ? -1 : DFTU_SOCKET_KIND_DATAGRAM + 1, &out, &t));
        EXPECT_REFUSED("shutdown with an unknown side",
                       io->shutdown(ctx, h->h, -1,
                                    i == 0 ? -1 : DFTU_SHUTDOWN_BOTH + 1, &t));
        const dftu_message_flags flags = i == 0 ? -1 : DFTU_MESSAGE_PEEK | 4;
        EXPECT_REFUSED("recv with an unknown flag",
                       io->recv(ctx, h->h, -1, text, 1, flags, &n, &t));
        EXPECT_REFUSED("send with an unknown flag",
                       io->send(ctx, h->h, -1, text, 1, flags, &n, &t));
        EXPECT_REFUSED("sendv with an unknown flag",
                       io->sendv(ctx, h->h, -1, &piece, 1, flags, &n, &t));
    }
    EXPECT_REFUSED("socket with no slot",
                   io->socket(ctx, h->h, DFTU_SOCKET_FAMILY_IPV4,
                              DFTU_SOCKET_KIND_STREAM, NULL, &t));
    EXPECT_REFUSED("accept with no slot",
                   io->accept(ctx, h->h, -1, NULL, NULL, &t));
    EXPECT_REFUSED("bind with no address", io->bind(ctx, h->h, -1, NULL, &t));
    address.size = sizeof address.u.bytes + 1;
    EXPECT_REFUSED("connect with a long address",
                   io->connect(ctx, h->h, -1, &address, &t));

    dftu_gz_options gz_options;
    dftu_gz_writer* writer = NULL;
    memset(&gz_options, 0, sizeof gz_options);
    gz_options.struct_size = sizeof gz_options + 1;
    EXPECT_REFUSED(
        "gz_open with a long options struct",
        ((const dftu_svc_fileio*)h->get_service(h->h, DFTU_SVC_FILEIO))
            ->gz_open(ctx, h->h, path, &gz_options, &writer, &t));
    const uint64_t too_far = (uint64_t)INT64_MAX + 1;
    EXPECT_REFUSED("pread far away",
                   io->pread(ctx, h->h, -1, text, 1, too_far, &n, &t));
    EXPECT_REFUSED("pwrite far away",
                   io->pwrite(ctx, h->h, -1, text, 1, too_far, &n, &t));
    EXPECT_REFUSED("preadv far away",
                   io->preadv(ctx, h->h, -1, &piece, 1, too_far, &n, &t));
    EXPECT_REFUSED("pwritev far away",
                   io->pwritev(ctx, h->h, -1, &piece, 1, too_far, &n, &t));

    for (int i = 0; i < 2; ++i) {
        const dftu_buffer* buffers = i == 0 ? &piece : NULL;
        const int32_t count = i == 0 ? -1 : 1;
#ifndef _WIN32
        EXPECT_REFUSED("readv with bad buffers",
                       io->readv(ctx, h->h, -1, buffers, count, &n, &t));
        EXPECT_REFUSED("writev with bad buffers",
                       io->writev(ctx, h->h, -1, buffers, count, &n, &t));
#endif
        EXPECT_REFUSED("preadv with bad buffers",
                       io->preadv(ctx, h->h, -1, buffers, count, 0, &n, &t));
        EXPECT_REFUSED("pwritev with bad buffers",
                       io->pwritev(ctx, h->h, -1, buffers, count, 0, &n, &t));
        EXPECT_REFUSED("sendv with bad buffers",
                       io->sendv(ctx, h->h, -1, buffers, count,
                                 DFTU_MESSAGE_NONE, &n, &t));
    }
#ifdef __linux__
    const dftu_open_how how = {O_RDONLY, 0, 0};
    EXPECT_REFUSED("openat2 with no slot",
                   io->openat2(ctx, h->h, AT_FDCWD, dir, &how, NULL, &t));
    EXPECT_REFUSED("pipe with no slot", io->pipe(ctx, h->h, NULL, 0, &t));
#endif

    hn->expect("no slot was written", out == -7 && n == -7);
    hn->expect("no file was made", access(path, F_OK) != 0);
    /* A thread of the runtime may hold one for a moment. */
    int now = open_count();
    for (int i = 0; i < 6000 && now > before; ++i) {
        usleep(10000);
        now = open_count();
    }
    hn->expect("no descriptor was left open", now <= before);
}

/* Each Linux-only op: UNSUPPORTED with no task elsewhere, a real result on
 * Linux. `dir` is a directory the test owns. */
void dftu_test_io_linux_ops(dftu_ctx* ctx, const dftu_plugin_host* h,
                            const dftu_test_harness* hn, const char* dir) {
    scn sc = {ctx, h, hn, {0}};
    scn* s = &sc;
    const dftu_io* io = io_of(h);
    dftu_task* t = NULL;
    char path[512], missing[512];
    snprintf(path, sizeof path, "%s/linux_file", dir);
    snprintf(missing, sizeof missing, "%s/linux_missing", dir);
    int64_t fds[2] = {-1, -1};
    int64_t n = 0;
    dftu_statx sx;
    memset(&sx, 0, sizeof sx);
    dftu_open_how how = {O_RDONLY, 0, 0};
    int64_t fd = -1;
    char value[8] = {0};

#ifndef __linux__
    expect_status(s, "statx",
                  io->statx(ctx, h->h, AT_FDCWD, path, 0, 0xfff, &sx, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    hn->ctx_message(ctx, sc.msg, DFTRACER_UTILS_TEST_MSG_CAP);
    hn->expect("statx message",
               strstr(sc.msg, "statx: not supported on this platform") != NULL);
    expect_status(s, "fallocate", io->fallocate(ctx, h->h, 0, 0, 0, 1, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "sync_file_range",
                  io->sync_file_range(ctx, h->h, 0, 0, 1, 0, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "splice",
                  io->splice(ctx, h->h, 0, NULL, 1, NULL, 1, 0, &n, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "openat2",
                  io->openat2(ctx, h->h, AT_FDCWD, path, &how, &fd, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "getxattr",
                  io->getxattr(ctx, h->h, path, "user.a", value, 8, &n, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "setxattr",
                  io->setxattr(ctx, h->h, path, "user.a", "v", 1, 0, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "fgetxattr",
                  io->fgetxattr(ctx, h->h, 0, "user.a", value, 8, &n, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "fsetxattr",
                  io->fsetxattr(ctx, h->h, 0, "user.a", "v", 1, 0, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "tee", io->tee(ctx, h->h, 0, 1, 1, 0, &n, &t),
                  DFTU_E_UNSUPPORTED, NULL);
    expect_status(s, "pipe", io->pipe(ctx, h->h, fds, 0, &t),
                  DFTU_E_UNSUPPORTED, NULL);
#else
    int f = open(path, O_CREAT | O_RDWR | O_TRUNC, 0644);
    hn->expect("setup file", f >= 0 && write(f, "0123456789", 10) == 10);

    expect_status(
        s, "statx",
        finish(s, io->statx(ctx, h->h, AT_FDCWD, path, 0, 0xfff, &sx, &t), &t),
        DFTU_OK, NULL);
    hn->expect("statx size", sx.size == 10);
    expect_status(
        s, "statx of a missing path",
        finish(s, io->statx(ctx, h->h, AT_FDCWD, missing, 0, 0xfff, &sx, &t),
               &t),
        DFTU_E_NOT_FOUND, "statx");

    expect_status(s, "fallocate",
                  finish(s, io->fallocate(ctx, h->h, f, 0, 0, 4096, &t), &t),
                  DFTU_OK, NULL);
    expect_status(s, "fallocate on a bad descriptor",
                  finish(s, io->fallocate(ctx, h->h, -1, 0, 0, 4096, &t), &t),
                  DFTU_E_INVALID, "fallocate");
    expect_status(s, "sync_file_range",
                  finish(s, io->sync_file_range(ctx, h->h, f, 0, 0, 0, &t), &t),
                  DFTU_OK, NULL);
    expect_status(
        s, "sync_file_range on a bad descriptor",
        finish(s, io->sync_file_range(ctx, h->h, -1, 0, 0, 0, &t), &t),
        DFTU_E_INVALID, "sync_file_range");

    expect_status(s, "pipe", finish(s, io->pipe(ctx, h->h, fds, 0, &t), &t),
                  DFTU_OK, NULL);
    expect_status(s, "pipe with bad flags",
                  finish(s, io->pipe(ctx, h->h, fds, ~0, &t), &t),
                  DFTU_E_INVALID, "pipe");
    int64_t fds2[2] = {-1, -1};
    expect_status(s, "second pipe",
                  finish(s, io->pipe(ctx, h->h, fds2, 0, &t), &t), DFTU_OK,
                  NULL);
    if (fds[0] >= 0 && fds2[0] >= 0) {
        int64_t off = 2;
        expect_status(
            s, "splice file to pipe",
            finish(s,
                   io->splice(ctx, h->h, f, &off, fds[1], NULL, 4, 0, &n, &t),
                   &t),
            DFTU_OK, NULL);
        hn->expect("splice moved four bytes and advanced the offset",
                   n == 4 && off == 6);
        expect_status(
            s, "tee",
            finish(s, io->tee(ctx, h->h, fds[0], fds2[1], 4, 0, &n, &t), &t),
            DFTU_OK, NULL);
        hn->expect("tee copied four bytes", n == 4);
        char buf[8] = {0};
        hn->expect(
            "tee left the bytes in the source",
            read((int)fds[0], buf, 4) == 4 && memcmp(buf, "2345", 4) == 0);
        hn->expect("tee filled the target", read((int)fds2[0], buf, 4) == 4 &&
                                                memcmp(buf, "2345", 4) == 0);
    }
    expect_status(
        s, "splice on a bad descriptor",
        finish(s, io->splice(ctx, h->h, -1, NULL, -1, NULL, 4, 0, &n, &t), &t),
        DFTU_E_INVALID, "splice");
    expect_status(s, "tee on a bad descriptor",
                  finish(s, io->tee(ctx, h->h, -1, -1, 4, 0, &n, &t), &t),
                  DFTU_E_INVALID, "tee");

#ifndef DFTRACER_UTILS_VALGRIND_MODE
    /* Valgrind 3.22 does not handle syscall 437 and answers ENOSYS. */
    expect_status(
        s, "openat2",
        finish(s, io->openat2(ctx, h->h, AT_FDCWD, path, &how, &fd, &t), &t),
        DFTU_OK, NULL);
    expect_status(
        s, "openat2 of a missing path",
        finish(s, io->openat2(ctx, h->h, AT_FDCWD, missing, &how, &fd, &t), &t),
        DFTU_E_NOT_FOUND, "openat2");
#endif
    if (fd >= 0) close((int)fd);

    /* A file system without user xattrs gives ENOTSUP, which is UNSUPPORTED. */
    dftu_status set = finish(
        s, io->setxattr(ctx, h->h, path, "user.dftu", "val", 3, 0, &t), &t);
    hn->expect("setxattr", set == DFTU_OK || set == DFTU_E_UNSUPPORTED);
    if (set == DFTU_OK) {
        expect_status(
            s, "getxattr",
            finish(s,
                   io->getxattr(ctx, h->h, path, "user.dftu", value, 8, &n, &t),
                   &t),
            DFTU_OK, NULL);
        hn->expect("getxattr value", n == 3 && memcmp(value, "val", 3) == 0);
        expect_status(
            s, "fsetxattr",
            finish(s, io->fsetxattr(ctx, h->h, f, "user.dftu2", "xy", 2, 0, &t),
                   &t),
            DFTU_OK, NULL);
        expect_status(
            s, "fgetxattr",
            finish(s,
                   io->fgetxattr(ctx, h->h, f, "user.dftu2", value, 8, &n, &t),
                   &t),
            DFTU_OK, NULL);
        hn->expect("fgetxattr value", n == 2 && memcmp(value, "xy", 2) == 0);
    }
    expect_status(
        s, "getxattr of a missing path",
        finish(s,
               io->getxattr(ctx, h->h, missing, "user.dftu", value, 8, &n, &t),
               &t),
        DFTU_E_NOT_FOUND, "getxattr");
    expect_status(
        s, "setxattr of a missing path",
        finish(s, io->setxattr(ctx, h->h, missing, "user.dftu", "v", 1, 0, &t),
               &t),
        DFTU_E_NOT_FOUND, "setxattr");
    expect_status(
        s, "fgetxattr on a bad descriptor",
        finish(s, io->fgetxattr(ctx, h->h, -1, "user.dftu", value, 8, &n, &t),
               &t),
        DFTU_E_INVALID, "fgetxattr");
    expect_status(
        s, "fsetxattr on a bad descriptor",
        finish(s, io->fsetxattr(ctx, h->h, -1, "user.dftu", "v", 1, 0, &t), &t),
        DFTU_E_INVALID, "fsetxattr");

    if (f >= 0) close(f);
    for (int i = 0; i < 2; ++i) {
        if (fds[i] >= 0) close((int)fds[i]);
        if (fds2[i] >= 0) close((int)fds2[i]);
    }
    unlink(path);
#endif
    (void)missing;
    (void)fds;
    (void)n;
    (void)sx;
    (void)how;
    (void)fd;
    (void)value;
}
