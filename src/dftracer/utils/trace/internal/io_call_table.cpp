// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/trace/internal/io_call_table.h>
#include <dftracer/utils/trace/internal/utils.h>

#include <algorithm>
#include <initializer_list>

namespace dftracer::utils::trace {

namespace internal {

namespace {

// The call of a kernel function: `sys_`, `ksys_` or `__<word>_sys_` stands in
// front of it, as in `__x64_sys_read`.
dstd::StringView without_kernel_prefix(dstd::StringView name) {
    for (const dstd::StringView prefix : {"sys_", "ksys_"})
        if (name.starts_with(prefix)) return name.substr(prefix.size());
    constexpr dstd::StringView BEFORE_WORD = "__";
    constexpr dstd::StringView AFTER_WORD = "_sys_";
    if (!name.starts_with(BEFORE_WORD)) return name;
    const auto end = name.find(AFTER_WORD, BEFORE_WORD.size() + 1);
    if (end == dstd::StringView::npos) return name;
    const auto word = name.substr(BEFORE_WORD.size(), end - BEFORE_WORD.size());
    const auto in_name = [](char c) {
        return c == '_' || dstd::is_ascii_alnum(c);
    };
    if (!std::ranges::all_of(word, in_name)) return name;
    return name.substr(end + AFTER_WORD.size());
}

}  // namespace

dstd::Optional<IoCall> io_call_of(dstd::StringView name) {
    static const dstd::HashMap<dstd::StringView, IoCall> calls = [] {
        dstd::HashMap<dstd::StringView, IoCall> m;
        const auto add = [&](IoCall call,
                             std::initializer_list<dstd::StringView> names) {
            for (auto n : names) m.emplace(n, call);
        };
        add({"read", MovedBytes::Ret},
            {"read", "pread", "pread64", "readv", "preadv", "preadv64",
             "preadv2", "preadv64v2", "__read_chk", "__pread_chk",
             "__pread64_chk", "getline", "getdelim", "copy_file_range"});
        add({"read", MovedBytes::RetTimesSize},
            {"fread", "fread_unlocked", "__fread_chk", "__fread_unlocked_chk"});
        add({"read", MovedBytes::One},
            {"fgetc", "fgetc_unlocked", "getc", "getc_unlocked", "_IO_getc"});
        add({"read", MovedBytes::RetLen},
            {"fgets", "fgets_unlocked", "__fgets_chk", "__fgets_unlocked_chk"});
        add({"read"}, {"fscanf", "vfscanf", "mmap", "mmap64"});
        add({"write", MovedBytes::Ret},
            {"write", "pwrite", "pwrite64", "writev", "pwritev", "pwritev64",
             "pwritev2", "pwritev64v2", "fprintf", "vfprintf", "dprintf",
             "vdprintf", "__fprintf_chk", "__vfprintf_chk", "__dprintf_chk",
             "__vdprintf_chk", "sendfile", "sendfile64"});
        add({"write", MovedBytes::RetTimesSize}, {"fwrite", "fwrite_unlocked"});
        add({"write", MovedBytes::One},
            {"fputc", "fputc_unlocked", "putc", "putc_unlocked", "_IO_putc"});
        add({"write", MovedBytes::StrLen}, {"fputs", "fputs_unlocked"});
        add({"write"}, {"ftruncate", "ftruncate64", "truncate", "truncate64"});
        add({"open"},
            {"open", "open64", "openat", "openat64", "__open_2", "__open64_2",
             "__openat_2", "__openat64_2", "creat", "creat64", "fopen",
             "fopen64", "fdopen", "freopen", "freopen64"});
        add({"delete"}, {"unlink", "unlinkat", "remove", "rmdir"});
        // A name that has a kind above keeps it.
        for (const auto n : posix_ops::METADATA) m.emplace(n, IoCall{"meta"});
        for (const auto n : posix_ops::SYNC) m.emplace(n, IoCall{"meta"});
        return m;
    }();
    const auto it = calls.find(without_kernel_prefix(name));
    if (it == calls.end()) return dstd::nullopt;
    return it->second;
}

std::uint64_t IoCall::bytes_moved(const IoCallArgs& args) const {
    const auto positive = [](dstd::Optional<std::int64_t> number) {
        return static_cast<std::uint64_t>(
            std::max<std::int64_t>(number.value_or(0), 0));
    };
    switch (bytes) {
        case MovedBytes::None:
            return 0;
        case MovedBytes::Ret:
            return positive(args.ret);
        case MovedBytes::RetTimesSize:
            return positive(args.ret) *
                   std::max<std::uint64_t>(positive(args.size), 1);
        case MovedBytes::One:
            return args.ret.value_or(-1) >= 0 ? 1 : 0;
        case MovedBytes::RetLen:
            return positive(args.ret_len);
        case MovedBytes::StrLen:
            // The length is that of the text, also when the call failed.
            return args.ret.value_or(0) >= 0 ? positive(args.str_len) : 0;
    }
    return 0;
}

}  // namespace internal

dstd::Optional<IoBytes> io_bytes(dstd::StringView name,
                                 const IoCallArgs& args) {
    const auto call = internal::io_call_of(name);
    if (!call) return dstd::nullopt;
    const std::uint64_t moved = call->bytes_moved(args);
    return call->op == "write" ? IoBytes{0, moved} : IoBytes{moved, 0};
}

}  // namespace dftracer::utils::trace
