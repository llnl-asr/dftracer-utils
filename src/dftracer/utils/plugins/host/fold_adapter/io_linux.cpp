// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/plugins/host/fold_adapter/io_start.h>
#include <dftracer/utils/runtime/io/ops_posix.h>

namespace dftracer::utils::plugins::host {

namespace {

std::int64_t timestamp_ns(const runtime::io::StatxTimestamp& t) {
    return t.sec * 1000000000ll + static_cast<std::int64_t>(t.nsec);
}

coro::CoroTask<void> statx_body(plugins::AbiTask* task, std::int64_t dir,
                                dstd::String path, std::int32_t flags,
                                std::uint32_t mask, dftu_statx* out) {
    runtime::io::Statx st{};
    const std::int64_t rc =
        co_await runtime::io::statx(file_of(dir), path, flags, mask, &st);
    if (!io_ok(task, "statx", rc) || out == nullptr) co_return;
    out->attributes = st.attributes;
    out->ino = st.ino;
    out->size = st.size;
    out->blocks = st.blocks;
    out->attributes_mask = st.attributes_mask;
    out->atime_ns = timestamp_ns(st.atime);
    out->btime_ns = timestamp_ns(st.btime);
    out->ctime_ns = timestamp_ns(st.ctime);
    out->mtime_ns = timestamp_ns(st.mtime);
    out->mask = st.mask;
    out->blksize = st.blksize;
    out->nlink = st.nlink;
    out->uid = st.uid;
    out->gid = st.gid;
    out->mode = st.mode;
    out->rdev_major = st.rdev_major;
    out->rdev_minor = st.rdev_minor;
    out->dev_major = st.dev_major;
    out->dev_minor = st.dev_minor;
}

dftu_status io_statx(::dftu_ctx* ctx, void*, std::int64_t dir, const char* path,
                     std::int32_t flags, std::uint32_t mask, dftu_statx* out_st,
                     ::dftu_task** out) {
    if (path == nullptr) return refuse(ctx, "statx", "path is NULL");
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return statx_body(task, dir, dstd::String(path), flags, mask, out_st);
    });
}

dftu_status io_fallocate(::dftu_ctx* ctx, void*, std::int64_t file,
                         std::int32_t mode, std::uint64_t off,
                         std::uint64_t len, ::dftu_task** out) {
    return io_start(
        ctx, out, "fallocate", static_cast<std::int64_t*>(nullptr),
        [=] { return runtime::io::fallocate(file_of(file), mode, off, len); });
}

dftu_status io_sync_file_range(::dftu_ctx* ctx, void*, std::int64_t file,
                               std::uint64_t off, std::uint64_t len,
                               std::uint32_t flags, ::dftu_task** out) {
    return io_start(
        ctx, out, "sync_file_range", static_cast<std::int64_t*>(nullptr), [=] {
            return runtime::io::sync_file_range(file_of(file), off, len, flags);
        });
}

coro::CoroTask<void> splice_body(plugins::AbiTask* task, std::int64_t in_file,
                                 std::int64_t* in_off, std::int64_t out_file,
                                 std::int64_t* out_off, std::uint64_t len,
                                 std::uint32_t flags, std::int64_t* out_n) {
    const std::int64_t from = in_off != nullptr ? *in_off : -1;
    const std::int64_t to = out_off != nullptr ? *out_off : -1;
    const std::int64_t result =
        co_await runtime::io::splice(file_of(in_file), from, file_of(out_file),
                                     to, static_cast<std::size_t>(len), flags);
    if (!io_ok(task, "splice", result)) co_return;
    if (in_off != nullptr) *in_off += result;
    if (out_off != nullptr) *out_off += result;
    if (out_n != nullptr) *out_n = result;
}

dftu_status io_splice(::dftu_ctx* ctx, void*, std::int64_t in_file,
                      std::int64_t* in_off, std::int64_t out_file,
                      std::int64_t* out_off, std::uint64_t len,
                      std::uint32_t flags, std::int64_t* out_n,
                      ::dftu_task** out) {
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return splice_body(task, in_file, in_off, out_file, out_off, len, flags,
                           out_n);
    });
}

dftu_status io_openat2(::dftu_ctx* ctx, void*, std::int64_t dir,
                       const char* path, const dftu_open_how* how,
                       std::int64_t* out_file, ::dftu_task** out) {
    if (path == nullptr || how == nullptr)
        return refuse(ctx, "openat2", "path or how is NULL");
    const runtime::io::OpenHow how_copy{how->flags, how->mode, how->resolve};
    return new_handle_start(ctx, out, "openat2", out_file,
                            [dir, how_copy, copy = dstd::String(path)] {
                                return runtime::io::openat2(file_of(dir), copy,
                                                            how_copy);
                            });
}

enum class XattrKind { Get, Set, FGet, FSet };

// The name and the arguments live in the frame until the await ends.
coro::CoroTask<void> xattr_body(plugins::AbiTask* task, XattrKind kind,
                                dstd::StringView op, dstd::String path,
                                std::int64_t file, dstd::String name,
                                void* value, std::uint64_t size,
                                std::int32_t flags, std::int64_t* out_n) {
    const runtime::io::XattrArgs args{name.c_str(), value,
                                      static_cast<std::size_t>(size), flags};
    std::int64_t result = 0;
    switch (kind) {
        case XattrKind::Get:
            result = co_await runtime::io::getxattr(path, args);
            break;
        case XattrKind::Set:
            result = co_await runtime::io::setxattr(path, args);
            break;
        case XattrKind::FGet:
            result = co_await runtime::io::fgetxattr(file_of(file), args);
            break;
        case XattrKind::FSet:
            result = co_await runtime::io::fsetxattr(file_of(file), args);
            break;
    }
    if (io_ok(task, op, result) && out_n != nullptr) *out_n = result;
}

dftu_status xattr_null(::dftu_ctx* ctx, dstd::StringView op) {
    return refuse(ctx, op, "the path or name is NULL");
}

dftu_status xattr_start(::dftu_ctx* ctx, XattrKind kind, dstd::StringView op,
                        dstd::StringView path, std::int64_t file,
                        dstd::StringView name, void* value, std::uint64_t size,
                        std::int32_t flags, std::int64_t* out_n,
                        ::dftu_task** out) {
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return xattr_body(task, kind, op, dstd::String(path), file,
                          dstd::String(name), value, size, flags, out_n);
    });
}

dftu_status io_getxattr(::dftu_ctx* ctx, void*, const char* path,
                        const char* name, void* value, std::uint64_t size,
                        std::int64_t* out_n, ::dftu_task** out) {
    if (path == nullptr || name == nullptr) return xattr_null(ctx, "getxattr");
    return xattr_start(ctx, XattrKind::Get, "getxattr", path, -1, name, value,
                       size, 0, out_n, out);
}

dftu_status io_setxattr(::dftu_ctx* ctx, void*, const char* path,
                        const char* name, const void* value, std::uint64_t size,
                        std::int32_t flags, ::dftu_task** out) {
    if (path == nullptr || name == nullptr) return xattr_null(ctx, "setxattr");
    return xattr_start(ctx, XattrKind::Set, "setxattr", path, -1, name,
                       const_cast<void*>(value), size, flags, nullptr, out);
}

dftu_status io_fgetxattr(::dftu_ctx* ctx, void*, std::int64_t file,
                         const char* name, void* value, std::uint64_t size,
                         std::int64_t* out_n, ::dftu_task** out) {
    if (name == nullptr) return xattr_null(ctx, "fgetxattr");
    return xattr_start(ctx, XattrKind::FGet, "fgetxattr", {}, file, name, value,
                       size, 0, out_n, out);
}

dftu_status io_fsetxattr(::dftu_ctx* ctx, void*, std::int64_t file,
                         const char* name, const void* value,
                         std::uint64_t size, std::int32_t flags,
                         ::dftu_task** out) {
    if (name == nullptr) return xattr_null(ctx, "fsetxattr");
    return xattr_start(ctx, XattrKind::FSet, "fsetxattr", {}, file, name,
                       const_cast<void*>(value), size, flags, nullptr, out);
}

dftu_status io_tee(::dftu_ctx* ctx, void*, std::int64_t in_file,
                   std::int64_t out_file, std::uint64_t len,
                   std::uint32_t flags, std::int64_t* out_n,
                   ::dftu_task** out) {
    return io_start(ctx, out, "tee", out_n, [=] {
        return runtime::io::tee(file_of(in_file), file_of(out_file),
                                static_cast<std::size_t>(len), flags);
    });
}

coro::CoroTask<void> pipe_body(plugins::AbiTask* task, std::int64_t* files,
                               std::int32_t flags) {
    int ends[2] = {-1, -1};
    const std::int64_t rc = co_await runtime::io::pipe(ends, flags);
    if (!io_ok(task, "pipe", rc)) co_return;
    files[0] = ends[0];
    files[1] = ends[1];
}

dftu_status io_pipe(::dftu_ctx* ctx, void*, std::int64_t files[2],
                    std::int32_t flags, ::dftu_task** out) {
    if (files == nullptr) return refuse(ctx, "pipe", "files is NULL");
    return start_task(ctx, out, [=](plugins::AbiTask* task) {
        return pipe_body(task, files, flags);
    });
}

}  // namespace

void add_linux_calls(dftu_io& table) {
    table.statx = io_statx;
    table.fallocate = io_fallocate;
    table.sync_file_range = io_sync_file_range;
    table.splice = io_splice;
    table.openat2 = io_openat2;
    table.getxattr = io_getxattr;
    table.setxattr = io_setxattr;
    table.fgetxattr = io_fgetxattr;
    table.fsetxattr = io_fsetxattr;
    table.tee = io_tee;
    table.pipe = io_pipe;
}

}  // namespace dftracer::utils::plugins::host
