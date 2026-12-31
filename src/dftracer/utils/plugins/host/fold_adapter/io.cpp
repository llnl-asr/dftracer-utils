// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/host/fold_adapter/ext.h>
#include <dftracer/utils/plugins/host/fold_adapter/io_start.h>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>

namespace dftracer::utils::plugins::host {

bool io_ok(plugins::AbiTask* task, dstd::StringView op, std::int64_t result) {
    if (result >= 0) return true;
    const int err = static_cast<int>(-result);
    dftu_status status = DFTU_E_IO;
    if (err == ENOENT) {
        status = DFTU_E_NOT_FOUND;
    } else if (err == EINVAL || err == EBADF) {
        status = DFTU_E_INVALID;
    } else if (err == ENOSYS || err == EOPNOTSUPP
#if ENOTSUP != EOPNOTSUPP
               || err == ENOTSUP
#endif
    ) {
        status = DFTU_E_UNSUPPORTED;
    }
    const dstd::String text = dstd::fmt<"{} (errno {})">(
        dstd::internal::errno_error(err, op).message(), err);
    task->fail(status, text);
    return false;
}

namespace {

template <class E>
constexpr std::int32_t code(E e) {
    return static_cast<std::int32_t>(e);
}

static_assert(code(dstd::Access::Read) == DFTU_ACCESS_READ);
static_assert(code(dstd::Access::Write) == DFTU_ACCESS_WRITE);
static_assert(code(dstd::Access::ReadWrite) == DFTU_ACCESS_READ_WRITE);
static_assert(code(dstd::Access::Append) == DFTU_ACCESS_APPEND);
static_assert(code(dstd::Creation::OpenExisting) ==
              DFTU_CREATION_OPEN_EXISTING);
static_assert(code(dstd::Creation::IfNeeded) == DFTU_CREATION_IF_NEEDED);
static_assert(code(dstd::Creation::OnlyIfNew) == DFTU_CREATION_ONLY_IF_NEW);
static_assert(code(dstd::Creation::TruncateExisting) ==
              DFTU_CREATION_TRUNCATE_EXISTING);
static_assert(code(dstd::Creation::AlwaysNew) == DFTU_CREATION_ALWAYS_NEW);
static_assert(code(dstd::Caching::Normal) == DFTU_CACHING_NORMAL);
static_assert(code(dstd::Caching::Bypass) == DFTU_CACHING_BYPASS);
static_assert(code(runtime::io::SocketFamily::Ipv4) == DFTU_SOCKET_FAMILY_IPV4);
static_assert(code(runtime::io::SocketFamily::Ipv6) == DFTU_SOCKET_FAMILY_IPV6);
static_assert(code(runtime::io::SocketFamily::Unix) == DFTU_SOCKET_FAMILY_UNIX);
static_assert(code(runtime::io::SocketKind::Stream) == DFTU_SOCKET_KIND_STREAM);
static_assert(code(runtime::io::SocketKind::Datagram) ==
              DFTU_SOCKET_KIND_DATAGRAM);
static_assert(code(runtime::io::ShutdownSide::Receive) ==
              DFTU_SHUTDOWN_RECEIVE);
static_assert(code(runtime::io::ShutdownSide::Send) == DFTU_SHUTDOWN_SEND);
static_assert(code(runtime::io::ShutdownSide::Both) == DFTU_SHUTDOWN_BOTH);
static_assert(code(runtime::io::MessageFlags::None) == DFTU_MESSAGE_NONE);
static_assert(code(runtime::io::MessageFlags::Peek) == DFTU_MESSAGE_PEEK);
static_assert(code(runtime::io::MessageFlags::WaitAll) ==
              DFTU_MESSAGE_WAIT_ALL);

static_assert(sizeof(dftu_buffer) == sizeof(runtime::io::Buffer) &&
              alignof(dftu_buffer) == alignof(runtime::io::Buffer) &&
              offsetof(dftu_buffer, data) ==
                  offsetof(runtime::io::Buffer, data) &&
              offsetof(dftu_buffer, size) ==
                  offsetof(runtime::io::Buffer, size) &&
              sizeof(dftu_buffer::size) == sizeof(runtime::io::Buffer::size));
static_assert(sizeof(dftu_socket_address::u) ==
              sizeof(runtime::io::SocketAddress::bytes));

// The enum of a C value, whose last value is `last`. The two have the same
// values, as checked above.
template <class E>
dstd::Optional<E> enum_of(std::int32_t value, E last) {
    if (value < 0 || value > code(last)) return dstd::nullopt;
    return static_cast<E>(value);
}

dstd::Optional<runtime::io::MessageFlags> message_flags_of(
    dftu_message_flags flags) {
    using runtime::io::MessageFlags;
    if ((flags & ~code(MessageFlags::Peek | MessageFlags::WaitAll)) != 0)
        return dstd::nullopt;
    return static_cast<MessageFlags>(flags);
}

// The ring takes a position below zero as the current one, so a larger one must
// not reach it.
bool is_position(std::uint64_t off) {
    return off <=
           static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
}

dftu_status io_open(::dftu_ctx* ctx, void*, const char* path,
                    const dftu_open_options* options, std::int64_t* out_file,
                    ::dftu_task** out) {
    if (path == nullptr) return refuse(ctx, "open", "path is NULL");
    dstd::OpenOptions how;
    if (options != nullptr) {
        dftu_open_options given{};
        if (options->struct_size > sizeof(given) ||
            !common::copy_struct(&given, sizeof(given), options,
                                 options->struct_size, sizeof(given)))
            return refuse(ctx, "open", "the options have a wrong struct_size");
        const auto access = enum_of(given.access, dstd::Access::Append);
        const auto creation =
            enum_of(given.creation, dstd::Creation::AlwaysNew);
        const auto caching = enum_of(given.caching, dstd::Caching::Bypass);
        if (!access || !creation || !caching)
            return refuse(ctx, "open", "unknown access, creation or caching");
        how = {*access, *creation, *caching, given.mode};
    }
    return new_handle_start(ctx, out, "open", out_file,
                            [how, copy = dstd::String(path)] {
                                return runtime::io::open(copy, how);
                            });
}

dftu_status io_close(::dftu_ctx* ctx, void*, std::int64_t file,
                     ::dftu_task** out) {
    return io_start(ctx, out, "close", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::close(file_of(file)); });
}

dftu_status io_read(::dftu_ctx* ctx, void*, std::int64_t file, void* buf,
                    std::uint64_t len, std::int64_t* out_n, ::dftu_task** out) {
    return io_start(ctx, out, "read", out_n, [=] {
        return runtime::io::read(file_of(file), buf,
                                 static_cast<std::size_t>(len));
    });
}

dftu_status io_write(::dftu_ctx* ctx, void*, std::int64_t file, const void* buf,
                     std::uint64_t len, std::int64_t* out_n,
                     ::dftu_task** out) {
    return io_start(ctx, out, "write", out_n, [=] {
        return runtime::io::write(file_of(file), buf,
                                  static_cast<std::size_t>(len));
    });
}

dftu_status io_pread(::dftu_ctx* ctx, void*, std::int64_t file, void* buf,
                     std::uint64_t len, std::uint64_t off, std::int64_t* out_n,
                     ::dftu_task** out) {
    if (!is_position(off)) return refuse(ctx, "pread", "off is too large");
    return io_start(ctx, out, "pread", out_n, [=] {
        return runtime::io::pread(file_of(file), buf,
                                  static_cast<std::size_t>(len), off);
    });
}

dftu_status io_pwrite(::dftu_ctx* ctx, void*, std::int64_t file,
                      const void* buf, std::uint64_t len, std::uint64_t off,
                      std::int64_t* out_n, ::dftu_task** out) {
    if (!is_position(off)) return refuse(ctx, "pwrite", "off is too large");
    return io_start(ctx, out, "pwrite", out_n, [=] {
        return runtime::io::pwrite(file_of(file), buf,
                                   static_cast<std::size_t>(len), off);
    });
}

dftu_status io_fsync(::dftu_ctx* ctx, void*, std::int64_t file,
                     ::dftu_task** out) {
    return io_start(ctx, out, "fsync", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::fsync(file_of(file)); });
}

dftu_status io_ftruncate(::dftu_ctx* ctx, void*, std::int64_t file,
                         std::uint64_t len, ::dftu_task** out) {
    return io_start(ctx, out, "ftruncate", static_cast<std::int64_t*>(nullptr),
                    [=] { return runtime::io::ftruncate(file_of(file), len); });
}

coro::CoroTask<void> fstat_body(plugins::AbiTask* task, std::int64_t file,
                                dftu_stat* out) {
    dstd::fs::FileStat st;
    const std::int64_t rc = co_await runtime::io::fstat(file_of(file), &st);
    if (!io_ok(task, "fstat", rc) || out == nullptr) co_return;
    out->size = st.size;
    out->mtime_ns = st.mtime_ns;
    out->mode = st.mode;
}

dftu_status io_fstat(::dftu_ctx* ctx, void*, std::int64_t file,
                     dftu_stat* out_st, ::dftu_task** out) {
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return fstat_body(task, file, out_st);
    });
}

dftu_status io_preadv(::dftu_ctx* ctx, void*, std::int64_t file,
                      const dftu_buffer* buffers, std::int32_t buffer_count,
                      std::uint64_t off, std::int64_t* out_n,
                      ::dftu_task** out) {
    if (!is_position(off)) return refuse(ctx, "preadv", "off is too large");
    return buffers_start(ctx, out, "preadv", buffers, buffer_count, out_n,
                         [=](dstd::Span<const runtime::io::Buffer> pieces) {
                             return runtime::io::preadv(file_of(file), pieces,
                                                        off);
                         });
}

dftu_status io_pwritev(::dftu_ctx* ctx, void*, std::int64_t file,
                       const dftu_buffer* buffers, std::int32_t buffer_count,
                       std::uint64_t off, std::int64_t* out_n,
                       ::dftu_task** out) {
    if (!is_position(off)) return refuse(ctx, "pwritev", "off is too large");
    return buffers_start(ctx, out, "pwritev", buffers, buffer_count, out_n,
                         [=](dstd::Span<const runtime::io::Buffer> pieces) {
                             return runtime::io::pwritev(file_of(file), pieces,
                                                         off);
                         });
}

dftu_status io_unlink(::dftu_ctx* ctx, void*, const char* path,
                      ::dftu_task** out) {
    return io_path_start(
        ctx, out, "unlink", view_of(path), static_cast<std::int64_t*>(nullptr),
        [](dstd::CStringView copy) { return runtime::io::unlink(copy); });
}

dftu_status io_rmdir(::dftu_ctx* ctx, void*, const char* path,
                     ::dftu_task** out) {
    return io_path_start(
        ctx, out, "rmdir", view_of(path), static_cast<std::int64_t*>(nullptr),
        [](dstd::CStringView copy) { return runtime::io::rmdir(copy); });
}

dftu_status io_rename(::dftu_ctx* ctx, void*, const char* from, const char* to,
                      ::dftu_task** out) {
    return io_paths_start(
        ctx, out, "rename", view_of(from), view_of(to),
        [](dstd::CStringView from_copy, dstd::CStringView to_copy) {
            return runtime::io::rename(from_copy, to_copy);
        });
}

dftu_status io_mkdir(::dftu_ctx* ctx, void*, const char* path,
                     std::int32_t mode, ::dftu_task** out) {
    return io_path_start(
        ctx, out, "mkdir", view_of(path), static_cast<std::int64_t*>(nullptr),
        [=](dstd::CStringView copy) {
            return runtime::io::mkdir(copy, static_cast<std::uint32_t>(mode));
        });
}

dftu_status io_socket(::dftu_ctx* ctx, void*, dftu_socket_family family,
                      dftu_socket_kind kind, std::int64_t* out_socket,
                      ::dftu_task** out) {
    const auto of_family = enum_of(family, runtime::io::SocketFamily::Unix);
    const auto of_kind = enum_of(kind, runtime::io::SocketKind::Datagram);
    if (!of_family || !of_kind)
        return refuse(ctx, "socket", "unknown family or kind");
    return new_handle_start(ctx, out, "socket", out_socket, [=] {
        return runtime::io::socket(*of_family, *of_kind);
    });
}

dftu_status io_close_socket(::dftu_ctx* ctx, void*, std::int64_t socket,
                            ::dftu_task** out) {
    return io_start(
        ctx, out, "close_socket", static_cast<std::int64_t*>(nullptr),
        [=] { return runtime::io::close_socket(socket_of(socket)); });
}

// The address is copied into the task: the plugin's struct need not outlive the
// call.
template <class Call>
dftu_status address_start(::dftu_ctx* ctx, ::dftu_task** out,
                          dstd::StringView op, std::int64_t socket,
                          const dftu_socket_address* address, Call call) {
    runtime::io::SocketAddress copy;
    if (address == nullptr || address->size > sizeof(copy.bytes))
        return refuse(ctx, op, "the socket address is NULL or too long");
    std::memcpy(copy.bytes, address->u.bytes, address->size);
    copy.size = address->size;
    return io_start(ctx, out, op, static_cast<std::int64_t*>(nullptr),
                    [=] { return call(socket_of(socket), copy); });
}

dftu_status io_connect(::dftu_ctx* ctx, void*, std::int64_t socket,
                       const dftu_socket_address* address, ::dftu_task** out) {
    return address_start(ctx, out, "connect", socket, address,
                         runtime::io::connect);
}

dftu_status io_bind(::dftu_ctx* ctx, void*, std::int64_t socket,
                    const dftu_socket_address* address, ::dftu_task** out) {
    return address_start(ctx, out, "bind", socket, address, runtime::io::bind);
}

dftu_status io_listen(::dftu_ctx* ctx, void*, std::int64_t socket,
                      std::int32_t backlog, ::dftu_task** out) {
    return io_start(
        ctx, out, "listen", static_cast<std::int64_t*>(nullptr),
        [=] { return runtime::io::listen(socket_of(socket), backlog); });
}

coro::CoroTask<void> accept_body(plugins::AbiTask* task, std::int64_t listener,
                                 dftu_socket_address* out_peer,
                                 std::int64_t* out_socket) {
    runtime::io::SocketAddress peer;
    auto accepting = runtime::io::accept(socket_of(listener),
                                         out_peer != nullptr ? &peer : nullptr);
    auto accepted = co_await accepting;
    if (accepted && out_peer != nullptr) {
        std::memcpy(out_peer->u.bytes, peer.bytes, peer.size);
        out_peer->size = peer.size;
    }
    end_io(task, "accept", std::move(accepted), out_socket);
}

dftu_status io_accept(::dftu_ctx* ctx, void*, std::int64_t listener,
                      dftu_socket_address* out_peer, std::int64_t* out_socket,
                      ::dftu_task** out) {
    if (out_socket == nullptr)
        return refuse(ctx, "accept", "the result slot is NULL");
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return accept_body(task, listener, out_peer, out_socket);
    });
}

dftu_status io_shutdown(::dftu_ctx* ctx, void*, std::int64_t socket,
                        dftu_shutdown_side side, ::dftu_task** out) {
    const auto of_side = enum_of(side, runtime::io::ShutdownSide::Both);
    if (!of_side) return refuse(ctx, "shutdown", "unknown side");
    return io_start(
        ctx, out, "shutdown", static_cast<std::int64_t*>(nullptr),
        [=] { return runtime::io::shutdown(socket_of(socket), *of_side); });
}

dftu_status io_recv(::dftu_ctx* ctx, void*, std::int64_t socket, void* buf,
                    std::uint64_t len, dftu_message_flags flags,
                    std::int64_t* out_n, ::dftu_task** out) {
    const auto of_flags = message_flags_of(flags);
    if (!of_flags) return refuse(ctx, "recv", "unknown message flag");
    return io_start(ctx, out, "recv", out_n, [=] {
        return runtime::io::recv(socket_of(socket), buf,
                                 static_cast<std::size_t>(len), *of_flags);
    });
}

dftu_status io_send(::dftu_ctx* ctx, void*, std::int64_t socket,
                    const void* buf, std::uint64_t len,
                    dftu_message_flags flags, std::int64_t* out_n,
                    ::dftu_task** out) {
    const auto of_flags = message_flags_of(flags);
    if (!of_flags) return refuse(ctx, "send", "unknown message flag");
    return io_start(ctx, out, "send", out_n, [=] {
        return runtime::io::send(socket_of(socket), buf,
                                 static_cast<std::size_t>(len), *of_flags);
    });
}

dftu_status io_sendv(::dftu_ctx* ctx, void*, std::int64_t socket,
                     const dftu_buffer* buffers, std::int32_t buffer_count,
                     dftu_message_flags flags, std::int64_t* out_n,
                     ::dftu_task** out) {
    const auto of_flags = message_flags_of(flags);
    if (!of_flags) return refuse(ctx, "sendv", "unknown message flag");
    return buffers_start(ctx, out, "sendv", buffers, buffer_count, out_n,
                         [=](dstd::Span<const runtime::io::Buffer> pieces) {
                             return runtime::io::sendv(socket_of(socket),
                                                       pieces, *of_flags);
                         });
}

// A call that this system does not have, for a slot of any signature.
template <dstd::FixedString Op>
struct Unsupported {
    template <class... Args>
    using Call = dftu_status (*)(::dftu_ctx*, void*, Args...);

    template <class... Args>
    operator Call<Args...>() const {
        return [](::dftu_ctx* ctx, void*, Args...) -> dftu_status {
            return host_fail(
                ctx, DFTU_E_UNSUPPORTED,
                dstd::fmt<"{}: not supported on this platform">(Op.v));
        };
    }
};

dftu_io make_table() {
    dftu_io table{};
    table.struct_size = sizeof(dftu_io);
    table.open = io_open;
    table.close = io_close;
    table.read = io_read;
    table.write = io_write;
    table.pread = io_pread;
    table.pwrite = io_pwrite;
    table.fsync = io_fsync;
    table.ftruncate = io_ftruncate;
    table.fstat = io_fstat;
    table.readv = Unsupported<"readv">{};
    table.writev = Unsupported<"writev">{};
    table.preadv = io_preadv;
    table.pwritev = io_pwritev;
    table.lseek = Unsupported<"lseek">{};
    table.sendfile = Unsupported<"sendfile">{};
    table.unlink = io_unlink;
    table.rmdir = io_rmdir;
    table.rename = io_rename;
    table.mkdir = io_mkdir;
    table.fadvise = Unsupported<"fadvise">{};
    table.linkat = Unsupported<"linkat">{};
    table.symlinkat = Unsupported<"symlinkat">{};
    table.socket = io_socket;
    table.close_socket = io_close_socket;
    table.connect = io_connect;
    table.bind = io_bind;
    table.listen = io_listen;
    table.accept = io_accept;
    table.shutdown = io_shutdown;
    table.recv = io_recv;
    table.send = io_send;
    table.sendv = io_sendv;
    table.sendmsg = Unsupported<"sendmsg">{};
    table.recvmsg = Unsupported<"recvmsg">{};
    table.poll_add = Unsupported<"poll_add">{};
    table.statx = Unsupported<"statx">{};
    table.fallocate = Unsupported<"fallocate">{};
    table.sync_file_range = Unsupported<"sync_file_range">{};
    table.splice = Unsupported<"splice">{};
    table.openat2 = Unsupported<"openat2">{};
    table.getxattr = Unsupported<"getxattr">{};
    table.setxattr = Unsupported<"setxattr">{};
    table.fgetxattr = Unsupported<"fgetxattr">{};
    table.fsetxattr = Unsupported<"fsetxattr">{};
    table.tee = Unsupported<"tee">{};
    table.pipe = Unsupported<"pipe">{};
    add_system_calls(table);
    return table;
}

}  // namespace

const void* detail::io_ext_vtable() {
    static const dftu_io TABLE = make_table();
    return &TABLE;
}

}  // namespace dftracer::utils::plugins::host
