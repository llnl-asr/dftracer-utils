// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/plugins/host/fold_adapter/io_start.h>
#include <dftracer/utils/runtime/io/ops_posix.h>

namespace dftracer::utils::plugins::host {

namespace {

dftu_status io_readv(::dftu_ctx* ctx, void*, std::int64_t file,
                     const dftu_buffer* buffers, std::int32_t buffer_count,
                     std::int64_t* out_n, ::dftu_task** out) {
    return buffers_start(ctx, out, "readv", buffers, buffer_count, out_n,
                         [=](dstd::Span<const runtime::io::Buffer> pieces) {
                             return runtime::io::readv(file_of(file), pieces);
                         });
}

dftu_status io_writev(::dftu_ctx* ctx, void*, std::int64_t file,
                      const dftu_buffer* buffers, std::int32_t buffer_count,
                      std::int64_t* out_n, ::dftu_task** out) {
    return buffers_start(ctx, out, "writev", buffers, buffer_count, out_n,
                         [=](dstd::Span<const runtime::io::Buffer> pieces) {
                             return runtime::io::writev(file_of(file), pieces);
                         });
}

dftu_status io_lseek(::dftu_ctx* ctx, void*, std::int64_t file,
                     std::int64_t off, std::int32_t whence,
                     std::int64_t* out_off, ::dftu_task** out) {
    return io_start(ctx, out, "lseek", out_off, [=] {
        return runtime::io::lseek(file_of(file), off, whence);
    });
}

dftu_status io_sendfile(::dftu_ctx* ctx, void*, std::int64_t out_file,
                        std::int64_t in_file, std::uint64_t off,
                        std::uint64_t count, std::int64_t* out_n,
                        ::dftu_task** out) {
    return io_start(ctx, out, "sendfile", out_n, [=] {
        return runtime::io::sendfile(file_of(out_file), file_of(in_file), off,
                                     static_cast<std::size_t>(count));
    });
}

dftu_status io_fadvise(::dftu_ctx* ctx, void*, std::int64_t file,
                       std::uint64_t off, std::uint64_t len,
                       std::int32_t advice, ::dftu_task** out) {
    return io_start(
        ctx, out, "fadvise", static_cast<std::int64_t*>(nullptr),
        [=] { return runtime::io::fadvise(file_of(file), off, len, advice); });
}

dftu_status io_linkat(::dftu_ctx* ctx, void*, std::int64_t from_dir,
                      const char* from, std::int64_t to_dir, const char* to,
                      std::int32_t flags, ::dftu_task** out) {
    return io_paths_start(
        ctx, out, "linkat", view_of(from), view_of(to),
        [=](dstd::CStringView from_copy, dstd::CStringView to_copy) {
            return runtime::io::linkat(file_of(from_dir), from_copy,
                                       file_of(to_dir), to_copy, flags);
        });
}

dftu_status io_symlinkat(::dftu_ctx* ctx, void*, const char* target,
                         std::int64_t dir, const char* link,
                         ::dftu_task** out) {
    return io_paths_start(
        ctx, out, "symlinkat", view_of(target), view_of(link),
        [=](dstd::CStringView target_copy, dstd::CStringView link_copy) {
            return runtime::io::symlinkat(target_copy, file_of(dir), link_copy);
        });
}

dftu_status io_sendmsg(::dftu_ctx* ctx, void*, std::int64_t socket,
                       const struct msghdr* msg, std::int32_t flags,
                       std::int64_t* out_n, ::dftu_task** out) {
    if (msg == nullptr) return refuse(ctx, "sendmsg", "msg is NULL");
    return io_start(ctx, out, "sendmsg", out_n, [=] {
        return runtime::io::sendmsg(socket_of(socket), msg, flags);
    });
}

dftu_status io_recvmsg(::dftu_ctx* ctx, void*, std::int64_t socket,
                       struct msghdr* msg, std::int32_t flags,
                       std::int64_t* out_n, ::dftu_task** out) {
    if (msg == nullptr) return refuse(ctx, "recvmsg", "msg is NULL");
    return io_start(ctx, out, "recvmsg", out_n, [=] {
        return runtime::io::recvmsg(socket_of(socket), msg, flags);
    });
}

dftu_status io_poll_add(::dftu_ctx* ctx, void*, std::int64_t file,
                        std::uint32_t events, std::uint32_t* out_events,
                        ::dftu_task** out) {
    return io_start(ctx, out, "poll_add", out_events, [=] {
        return runtime::io::poll_add(file_of(file), events);
    });
}

}  // namespace

void add_system_calls(dftu_io& table) {
    table.readv = io_readv;
    table.writev = io_writev;
    table.lseek = io_lseek;
    table.sendfile = io_sendfile;
    table.fadvise = io_fadvise;
    table.linkat = io_linkat;
    table.symlinkat = io_symlinkat;
    table.sendmsg = io_sendmsg;
    table.recvmsg = io_recvmsg;
    table.poll_add = io_poll_add;
#ifdef __linux__
    add_linux_calls(table);
#endif
}

}  // namespace dftracer::utils::plugins::host
