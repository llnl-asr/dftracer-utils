// SPDX-License-Identifier: MIT
#include <backend.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/wasm/page_files.h>
#include <emscripten/em_js.h>
#include <emscripten/proxying.h>
#include <emscripten/threading.h>
#include <emscripten/wasmfs.h>
#include <errno.h>
#include <memory_backend.h>
#include <unistd.h>
#include <wasmfs.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

// clang-format off
EM_JS_DEPS(dftu_page_files, "emscripten_proxy_finish");

// Puts bytes of the file `id` at `to`, and how many in `got`, -1 for a failure.
EM_JS(void, dftu_page_file_read, (em_proxying_ctx* ctx, int id, void* to, double size, double offset, double* got), {
  const finish = (n) => {
    HEAPF64[Number(got) / 8] = n;
    _emscripten_proxy_finish(ctx);
  };
  Module["readFile"](id, offset, size).then((bytes) => {
    HEAPU8.set(bytes, Number(to));
    finish(bytes.length);
  }).then(null, () => finish(-1));
});
// clang-format on

namespace dftracer::utils::wasm {

namespace {

emscripten::ProxyingQueue& queue() {
    static emscripten::ProxyingQueue one;
    return one;
}

class PageFile final : public wasmfs::DataFile {
   public:
    PageFile(mode_t mode, wasmfs::backend_t backend, int id, off_t size)
        : DataFile(mode, backend), id_(id), size_(size) {}

   private:
    int open(wasmfs::oflags_t) override { return 0; }
    int close() override { return 0; }
    ssize_t read(std::uint8_t* to, std::size_t size, off_t offset) override {
        if (size == 0 || offset >= size_) return 0;
        const auto left = static_cast<std::size_t>(size_ - offset);
        double got = -1;
        const bool ran = queue().proxySyncWithCtx(
            emscripten_main_runtime_thread_id(), [&](auto ctx) {
                dftu_page_file_read(
                    ctx.ctx, id_, to,
                    static_cast<double>(size < left ? size : left),
                    static_cast<double>(offset), &got);
            });
        return ran && got >= 0 ? static_cast<ssize_t>(got) : -EIO;
    }
    ssize_t write(const std::uint8_t*, std::size_t, off_t) override {
        return -EROFS;
    }
    int flush() override { return 0; }
    off_t getSize() override { return size_; }
    int setSize(off_t) override { return -EROFS; }

    int id_;
    off_t size_;
};

/// Makes the one file that the caller described last.
class PageBackend final : public wasmfs::Backend {
   public:
    int id = 0;
    off_t size = 0;

    std::shared_ptr<wasmfs::DataFile> createFile(mode_t mode) override {
        return std::make_shared<PageFile>(mode, this, id, size);
    }
    std::shared_ptr<wasmfs::Directory> createDirectory(mode_t mode) override {
        return std::make_shared<wasmfs::MemoryDirectory>(mode, this);
    }
    std::shared_ptr<wasmfs::Symlink> createSymlink(
        std::string target) override {
        return std::make_shared<wasmfs::MemorySymlink>(target, this);
    }
};

PageBackend& backend() {
    static auto* const one = static_cast<PageBackend*>(
        wasmfs::wasmFS.addBackend(std::make_unique<PageBackend>()));
    return *one;
}

}  // namespace

dstd::Result<void> add_page_file(dstd::PathView path, int id,
                                 std::uint64_t size, std::uint64_t mtime_ns) {
    auto made = dstd::fs::create_directories(path.parent());
    if (!made.has_value()) return dstd::Unexpected(made.error());
    backend().id = id;
    backend().size = static_cast<off_t>(size);
    const dstd::Path name(path);
    const int fd = wasmfs_create_file(name.c_str(), 0444,
                                      reinterpret_cast<backend_t>(&backend()));
    if (fd < 0)
        return dstd::Unexpected(dstd::internal::errno_error(errno, path.str()));
    ::close(fd);
    return dstd::fs::set_mtime_ns(path, mtime_ns);
}

}  // namespace dftracer::utils::wasm
