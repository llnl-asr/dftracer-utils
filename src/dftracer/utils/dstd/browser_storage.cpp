// SPDX-License-Identifier: MIT
//
// The file and directory classes are adapted from the OPFS backend of WasmFS in
// Emscripten 7.0.5 (system/lib/wasmfs/backends/opfs_backend.cpp), MIT or
// University of Illinois/NCSA license,
// https://github.com/emscripten-core/emscripten
#include <backends/opfs_backend.h>
#include <dftracer/utils/dstd/browser_storage.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <emscripten/em_js.h>
#include <emscripten/threading.h>
#include <errno.h>
#include <memory_backend.h>
#include <paths.h>
#include <thread_utils.h>
#include <wasmfs.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

// The storage holds a folder dftracer-utils:
//   files/    what the program sees
//   removed/  files that lost their name while they were open
//   move      the rename that is running, as JSON {from, to, folder}

// clang-format off
EM_JS_DEPS(dftu_storage,
           "$UTF8ToString,$wasmfsOPFSDirectoryHandles,$wasmfsOPFSFileHandles,"
           "emscripten_proxy_finish");

// Takes the lock of the storage, which a page that reloads can hold for a moment
// longer, finishes a rename that did not end and empties removed/. `out` gets a
// StorageState, then the IDs of the folder, of files/ and of removed/.
EM_JS(void, dftu_storage_open, (em_proxying_ctx* ctx, int* out), {
  const finish = (state, ...handles) => {
    let at = Number(out) / 4;
    HEAP32[at++] = state;
    for (const h of handles) HEAP32[at++] = wasmfsOPFSDirectoryHandles.allocate(h);
    _emscripten_proxy_finish(ctx);
  };
  const all = async (iterator) => {
    const items = [];
    for (let i; !(i = await iterator.next()).done;) items.push(i.value);
    return items;
  };
  const orMissing = (promise) =>
    promise.then((v) => v, (e) => e.name === "NotFoundError" ? null : Promise.reject(e));
  const parentOf = async (top, path) => {
    for (const name of path.slice(0, -1)) top = await top.getDirectoryHandle(name);
    return top;
  };
  const moveInto = async (from, to) => {
    for (const [name, child] of await all(from.entries())) {
      if (child.kind === "file") {
        await child.move(to, name);
      } else {
        await moveInto(child, await to.getDirectoryHandle(name, {create: true}));
        await from.removeEntry(name);
      }
    }
  };
  const recover = async (top) => {
    const record = await orMissing(top.getFileHandle("move"));
    if (!record) return;
    const {from, to, folder} = JSON.parse(await (await record.getFile()).text());
    const source = await parentOf(top, from);
    const name = from.at(-1);
    const old = await orMissing(folder ? source.getDirectoryHandle(name) : source.getFileHandle(name));
    if (old) {
      const target = await parentOf(top, to);
      if (folder) {
        await moveInto(old, await target.getDirectoryHandle(to.at(-1), {create: true}));
        await source.removeEntry(name);
      } else if (!await orMissing(target.getFileHandle(to.at(-1)))) {
        // With both files there, nothing moved and the rename failed.
        await old.move(target, to.at(-1));
      }
    }
    await top.removeEntry("move");
  };
  const open = async () => {
    const root = await navigator.storage.getDirectory();
    const top = await root.getDirectoryHandle("dftracer-utils", {create: true});
    const files = await top.getDirectoryHandle("files", {create: true});
    const removed = await top.getDirectoryHandle("removed", {create: true});
    await recover(top);
    for (const name of await all(removed.keys())) await removed.removeEntry(name);
    finish(0, top, files, removed);
  };
  if (!globalThis.navigator?.storage?.getDirectory || !navigator.locks) {
    finish(1);
    return;
  }
  const hold = async (lock) => {
    if (!lock) return;
    await open();
    // The lock goes when this function ends, so an open storage never ends it.
    await {then() {}};
  };
  const request = async () => {
    for (let i = 0; i < 20; ++i) {
      await navigator.locks.request("dftracer-utils", {ifAvailable: true}, hold);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    finish(2);
  };
  request().then(() => {}, (e) => {
    console.error("dftracer-utils: cannot open the browser storage:", e);
    finish(3);
  });
});

// Writes the record of a rename of the file or folder `id` to `name` in the
// folder `parent`. It is there whole or not at all.
EM_JS(void, dftu_storage_begin_move, (em_proxying_ctx* ctx, int top, int id, int folder, int parent, const void* name, int* done), {
  const write = async () => {
    const dir = wasmfsOPFSDirectoryHandles.get(top);
    const source = (folder ? wasmfsOPFSDirectoryHandles : wasmfsOPFSFileHandles).get(id);
    const from = await dir.resolve(source);
    const target = wasmfsOPFSDirectoryHandles.get(parent);
    const to = await dir.resolve(target);
    to.push(UTF8ToString(Number(name)));
    // A name that the browser refuses would stop each later mount.
    await target.getFileHandle(to.at(-1)).then(
      () => {}, (e) => e instanceof TypeError ? Promise.reject(e) : null);
    const record = await dir.getFileHandle("move.new", {create: true});
    const out = await record.createWritable();
    await out.write(JSON.stringify({from, to, folder: !!folder}));
    await out.close();
    await record.move(dir, "move");
    return 1;
  };
  write().then((v) => v, (e) => {
    console.error("dftracer-utils: cannot record a rename:", e);
    return 0;
  }).then((ok) => {
    HEAP32[Number(done) / 4] = ok;
    _emscripten_proxy_finish(ctx);
  });
});

EM_JS(void, dftu_storage_mtime, (em_proxying_ctx* ctx, int file, double* ms), {
  wasmfsOPFSFileHandles.get(file).getFile().then((f) => f.lastModified, () => -1).then((t) => {
    HEAPF64[Number(ms) / 8] = t;
    _emscripten_proxy_finish(ctx);
  });
});
// clang-format on

namespace dftracer::utils::dstd {
namespace {

using wasmfs::Directory;
using wasmfs::oflags_t;

/// What dftu_storage_open reports.
enum class StorageState : int { Open = 0, Missing = 1, Held = 2, Failed = 3 };

/// What the files and folders of the storage share.
struct Storage {
    // Every call into the storage runs on this thread, which owns the handles.
    emscripten::ProxyWorker worker;
    int top = -1;
    int removed = -1;
    std::atomic<int> next_removed = 0;
    // A rename stopped halfway. Its record stays for the next mount, which
    // finishes it, so no name may change before that.
    std::atomic<bool> is_stuck = false;

    template <class F>
    void run(F func) {
        worker(func);
    }

    int remove(int dir, CStringView name) {
        int err = 0;
        run([&](auto ctx) {
            _wasmfs_opfs_remove_child(ctx.ctx, dir, name.c_str(), &err);
        });
        return err;
    }

    int begin_move(int id, bool is_folder, int parent, CStringView name) {
        int done = 0;
        run([&](auto ctx) {
            dftu_storage_begin_move(ctx.ctx, top, id, is_folder, parent,
                                    name.c_str(), &done);
        });
        return done ? 0 : -EIO;
    }

    /// Ends the rename that `begin_move` recorded and returns `err`.
    int end_move(int err) {
        if (err != 0 || remove(top, "move") != 0) is_stuck = true;
        return err;
    }

    /// Takes back the record of a rename that moved nothing and returns `err`.
    int cancel_move(int err) {
        end_move(0);
        return err;
    }
};

class StorageFile : public wasmfs::DataFile {
   public:
    StorageFile(mode_t mode, wasmfs::backend_t backend, int id,
                Storage& storage)
        : DataFile(mode, backend), storage_(storage), id_(id) {
        read_mtime();
    }

    ~StorageFile() override {
        storage_.run([&] { _wasmfs_opfs_free_file(id_); });
    }

    int id() const { return id_; }
    bool is_open() const { return open_count_ > 0; }

    /// The browser moves no file that is open, so this closes the file, moves
    /// it and opens it again. When only the last step fails, the name did
    /// change and the open descriptors report EIO until the next open.
    int move_to(int parent, CStringView name) {
        const bool was_open = access_ >= 0;
        int err = was_open ? close_access() : 0;
        if (err == 0) {
            storage_.run([&](auto ctx) {
                _wasmfs_opfs_move_file(ctx.ctx, id_, parent, name.c_str(),
                                       &err);
            });
        }
        if (was_open) open_access();
        return err;
    }

    /// Takes the name away. The file lives until its last close.
    int drop_name() {
        const int number = storage_.next_removed++;
        if (int err = move_to(storage_.removed, int_text(number))) return err;
        removed_number_ = number;
        return 0;
    }

   private:
    int open_access() {
        storage_.run([&](auto ctx) {
            _wasmfs_opfs_open_access(ctx.ctx, id_, &access_);
        });
        return access_ < 0 ? access_ : 0;
    }

    int close_access() {
        int err = 0;
        storage_.run([&](auto ctx) {
            _wasmfs_opfs_close_access(ctx.ctx, access_, &err);
        });
        access_ = -1;
        return err;
    }

    // WasmFS keeps times in memory, so a file would look new on each page load.
    void read_mtime() {
        double ms = -1;
        storage_.run([&](auto ctx) { dftu_storage_mtime(ctx.ctx, id_, &ms); });
        if (ms >= 0) mtime = ms;
    }

    int open(oflags_t) override {
        if (access_ < 0) {
            if (int err = open_access()) return err;
        }
        ++open_count_;
        return 0;
    }

    int close() override {
        if (--open_count_ > 0) return 0;
        const int err = access_ >= 0 ? close_access() : -EIO;
        if (removed_number_ >= 0) {
            storage_.remove(storage_.removed, int_text(removed_number_));
        } else if (is_written_) {
            read_mtime();
        }
        is_written_ = false;
        return err;
    }

    off_t getSize() override {
        off_t size = -EIO;
        if (open_count_ == 0) {
            storage_.run([&](auto ctx) {
                _wasmfs_opfs_get_size_file(ctx.ctx, id_, &size);
            });
        } else if (access_ >= 0) {
            storage_.run([&](auto ctx) {
                _wasmfs_opfs_get_size_access(ctx.ctx, access_, &size);
            });
        }
        return size;
    }

    int setSize(off_t size) override {
        const bool was_open = open_count_ > 0;
        if (!was_open) {
            if (int err = open_access()) return err;
        }
        if (access_ < 0) return -EIO;
        int err = 0;
        storage_.run([&](auto ctx) {
            _wasmfs_opfs_set_size_access(ctx.ctx, access_, size, &err);
        });
        err = write_error(err);
        is_written_ = was_open;
        if (!was_open) {
            const int closed = close_access();
            if (err == 0) err = closed;
            read_mtime();
        }
        return err;
    }

    ssize_t read(std::uint8_t* buf, std::size_t len, off_t offset) override {
        if (access_ < 0) return -EIO;
        int count = 0;
        storage_.run([&] {
            count =
                _wasmfs_opfs_read_access(access_, buf, io_size(len), offset);
        });
        return count;
    }

    ssize_t write(const std::uint8_t* buf, std::size_t len,
                  off_t offset) override {
        if (access_ < 0) return -EIO;
        int count = 0;
        storage_.run([&] {
            count =
                _wasmfs_opfs_write_access(access_, buf, io_size(len), offset);
        });
        is_written_ = true;
        return write_error(count);
    }

    int flush() override {
        if (open_count_ == 0) return 0;
        if (access_ < 0) return -EIO;
        int err = 0;
        storage_.run([&](auto ctx) {
            _wasmfs_opfs_flush_access(ctx.ctx, access_, &err);
        });
        return write_error(err);
    }

    // WasmFS drops the reason of the browser. An open file refuses a write only
    // when the storage is full.
    static int write_error(int result) {
        return result == -EIO ? -ENOSPC : result;
    }

    // One call moves less than 2 GiB, because it returns an int.
    static std::uint32_t io_size(std::size_t len) {
        constexpr std::size_t MAX_IO = std::size_t{1} << 30;
        return static_cast<std::uint32_t>(len < MAX_IO ? len : MAX_IO);
    }

    Storage& storage_;
    std::size_t open_count_ = 0;
    int id_;
    // All opens share one handle. It is -1 when the file is closed, or when it
    // did not open again after a move.
    int access_ = -1;
    // Its name in removed/, or -1 when it still has its own.
    int removed_number_ = -1;
    bool is_written_ = false;
};

class StorageDir : public Directory {
   public:
    StorageDir(mode_t mode, wasmfs::backend_t backend, int id, Storage& storage)
        : Directory(mode, backend), storage_(storage), id_(id) {}

    ~StorageDir() override {
        storage_.run([&] { _wasmfs_opfs_free_directory(id_); });
    }

   private:
    std::shared_ptr<wasmfs::File> getChild(const std::string& name) override {
        int kind = 0;
        int id = -1;
        storage_.run([&](auto ctx) {
            _wasmfs_opfs_get_child(ctx.ctx, id_, name.c_str(), &kind, &id);
        });
        if (id < 0) return nullptr;
        if (kind == 1) return make_file(0777, id);
        return make_dir(0777, id);
    }

    std::shared_ptr<wasmfs::DataFile> insertDataFile(const std::string& name,
                                                     mode_t mode) override {
        if (storage_.is_stuck) return nullptr;
        int id = -1;
        storage_.run([&](auto ctx) {
            _wasmfs_opfs_insert_file(ctx.ctx, id_, name.c_str(), &id);
        });
        return id < 0 ? nullptr : make_file(mode, id);
    }

    std::shared_ptr<Directory> insertDirectory(const std::string& name,
                                               mode_t mode) override {
        if (storage_.is_stuck) return nullptr;
        const int id = make_dir_id(id_, name);
        return id < 0 ? nullptr : make_dir(mode, id);
    }

    std::shared_ptr<wasmfs::Symlink> insertSymlink(
        const std::string&, const std::string&) override {
        return nullptr;
    }

    int insertMove(const std::string& name,
                   std::shared_ptr<wasmfs::File> file) override {
        if (storage_.is_stuck) return -EIO;
        if (name == "." || name == "..") return -EINVAL;
        auto old = locked().getChild(name);
        if (!file->is<DataFile>()) {
            auto dir = std::static_pointer_cast<StorageDir>(file);
            if (!old) return insert_dir(dir, name);
            // An open descriptor of the empty folder could still put an entry
            // in it. A folder with no parent takes none.
            auto locked_old = old->locked();
            auto entries = static_cast<StorageDir&>(*old).getEntries();
            if (int err = entries.getError()) return err;
            if (!entries->empty()) return -ENOTEMPTY;
            auto parent = locked_old.getParent();
            locked_old.setParent(nullptr);
            const int err = insert_dir(dir, name);
            if (err != 0) locked_old.setParent(parent);
            return err;
        }
        auto locked_file = file->locked();
        auto& source = static_cast<StorageFile&>(*file);
        if (!old) return source.move_to(id_, name);
        auto locked_old = old->locked();
        auto& target = static_cast<StorageFile&>(*old);
        if (!target.is_open()) return source.move_to(id_, name);
        // Two moves, and a page that closes between them would lose the name.
        if (int err = storage_.begin_move(source.id(), false, id_, name))
            return err;
        if (int err = target.drop_name()) return storage_.cancel_move(err);
        return storage_.end_move(source.move_to(id_, name));
    }

    int removeChild(const std::string& name) override {
        if (storage_.is_stuck) return -EIO;
        auto child = locked().getChild(name);
        if (child && child->is<DataFile>()) {
            auto locked_file = child->locked();
            auto& file = static_cast<StorageFile&>(*child);
            if (file.is_open()) return file.drop_name();
        }
        return storage_.remove(id_, name);
    }

    ssize_t getNumEntries() override {
        auto entries = getEntries();
        if (int err = entries.getError()) return err;
        return static_cast<ssize_t>(entries->size());
    }

    Directory::MaybeEntries getEntries() override {
        std::vector<Directory::Entry> entries;
        int err = 0;
        storage_.run([&](auto ctx) {
            _wasmfs_opfs_get_entries(ctx.ctx, id_, &entries, &err);
        });
        if (err != 0) return {err};
        return {entries};
    }

    using DataFile = wasmfs::DataFile;

    std::shared_ptr<StorageFile> make_file(mode_t mode, int id) {
        return std::make_shared<StorageFile>(mode, getBackend(), id, storage_);
    }

    std::shared_ptr<StorageDir> make_dir(mode_t mode, int id) {
        return std::make_shared<StorageDir>(mode, getBackend(), id, storage_);
    }

    int make_dir_id(int parent, CStringView name) {
        int id = -1;
        storage_.run([&](auto ctx) {
            _wasmfs_opfs_insert_directory(ctx.ctx, parent, name.c_str(), &id);
        });
        return id;
    }

    int insert_dir(const std::shared_ptr<StorageDir>& dir, CStringView name) {
        auto parent =
            std::static_pointer_cast<StorageDir>(dir->locked().getParent());
        if (int err = storage_.begin_move(dir->id_, true, id_, name))
            return err;
        return storage_.end_move(dir->move_to(id_, name, parent->id_,
                                              parent->locked().getName(dir)));
    }

    /// The browser moves no folder, so this moves the entries one by one, and
    /// the handles of the known files and folders with them.
    int move_to(int new_parent, CStringView name, int old_parent,
                CStringView old_name) {
        auto self = locked();
        const int id = make_dir_id(new_parent, name);
        if (id < 0) return id;
        auto entries = getEntries();
        int err = entries.getError();
        for (std::size_t i = 0; err == 0 && i < entries->size(); ++i) {
            const std::string& entry = (*entries)[i].name;
            auto child = self.getChild(entry);
            if (!child) {
                err = -EIO;
            } else if (child->is<DataFile>()) {
                auto locked_file = child->locked();
                err = static_cast<StorageFile&>(*child).move_to(id, entry);
            } else {
                err = static_cast<StorageDir&>(*child).move_to(id, entry, id_,
                                                               entry);
            }
        }
        if (err == 0) err = storage_.remove(old_parent, old_name);
        const int unused = err == 0 ? std::exchange(id_, id) : id;
        storage_.run([&] { _wasmfs_opfs_free_directory(unused); });
        return err;
    }

    Storage& storage_;
    int id_;
};

class StorageBackend : public wasmfs::Backend {
   public:
    StorageState open() {
        int out[4] = {static_cast<int>(StorageState::Failed), -1, -1, -1};
        storage_.run([&](auto ctx) { dftu_storage_open(ctx.ctx, out); });
        storage_.top = out[1];
        files_ = out[2];
        storage_.removed = out[3];
        return static_cast<StorageState>(out[0]);
    }

    std::shared_ptr<wasmfs::DataFile> createFile(mode_t) override {
        return nullptr;
    }

    std::shared_ptr<Directory> createDirectory(mode_t mode) override {
        return std::make_shared<StorageDir>(mode, this, files_, storage_);
    }

    std::shared_ptr<wasmfs::Symlink> createSymlink(std::string) override {
        return nullptr;
    }

   private:
    Storage storage_;
    int files_ = -1;
};

// WasmFS keeps a mounted folder in a cache that getName() of a folder in memory
// does not read, so getcwd() would lose the name of the mount.
struct MemoryDirAccess : wasmfs::MemoryDirectory {
    static constexpr auto INSERT = &MemoryDirAccess::insertChild;
};

}  // namespace

Expected<void, Error> mount_browser_storage(PathView at) {
    const auto fail = [&](int error) {
        return Unexpected(
            internal::errno_error(error, "mount_browser_storage", at.str()));
    };
    if (emscripten_is_main_browser_thread()) return fail(EDEADLK);
    const String path(at.str());
    auto parsed = wasmfs::path::parseParent(path.c_str());
    if (const long err = parsed.getError()) return fail(static_cast<int>(-err));
    auto& [parent, name_view] = parsed.getParentChild();
    const std::string name(name_view);
    // Deeper, a lookup that locks the folder above and then the mount could
    // block a plain rename() in the mount, which locks the folders above it.
    if (parent != wasmfs::wasmFS.getRootDirectory()) return fail(EINVAL);
    // The thread of a ProxyWorker that ends keeps a timer of Emscripten, which
    // uses the freed queue. So a backend that is not mounted waits here.
    static std::mutex mutex;
    static NoDestructor<std::unique_ptr<StorageBackend>> spare;
    const std::lock_guard lock(mutex);
    std::unique_ptr<StorageBackend>& backend = *spare;
    if (!backend) backend = std::make_unique<StorageBackend>();
    auto locked = parent->locked();
    if (locked.getChild(name)) return fail(EEXIST);
    switch (backend->open()) {
        case StorageState::Open:
            break;
        case StorageState::Missing:
            return fail(ENOTSUP);
        case StorageState::Held:
            return Unexpected(
                Error::from_format<"mount_browser_storage -> {}: another "
                                   "program holds the storage">(
                    Condition::Timeout, at.str()));
        case StorageState::Failed:
            return fail(EIO);
    }
    auto dir =
        wasmfs::wasmFS.addBackend(std::move(backend))->createDirectory(0777);
    (static_cast<wasmfs::MemoryDirectory&>(*parent).*MemoryDirAccess::INSERT)(
        name, dir);
    // The lookup tells the folder its parent.
    locked.getChild(name);
    return {};
}

}  // namespace dftracer::utils::dstd
