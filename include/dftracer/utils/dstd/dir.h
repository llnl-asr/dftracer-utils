// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_DIR_H
#define DFTRACER_UTILS_DSTD_DIR_H
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/native_handle.h>

#include <cstddef>
#include <iterator>
#include <utility>

namespace dftracer::utils::dstd {
/// One entry of a listing, from the listing alone. name is a view of the entry
/// name only, and it stays valid until the iterator that produced it is
/// incremented or the @ref DirEntries is destroyed. kind is Unknown when the
/// file system does not list it, so a caller that needs it must ask
/// @ref Dir::lstat.
struct DirEntry {
    StringView name;
    fs::FileKind kind;
};

/// A directory handle. Every lookup by name is relative to it, so it works on a
/// directory the process cannot open by full path, and a rename of an ancestor
/// does not change what it names.
class Dir;

/// An input range over the entries of a directory, opened by Dir::entries. It
/// holds its own listing handle, so two of them, or one beside a still open
/// Dir, do not disturb each other.
class DirEntries {
   public:
    class iterator;

    DirEntries() noexcept = default;
    DirEntries(DirEntries&& other) noexcept;
    DirEntries& operator=(DirEntries&& other) noexcept;
    DirEntries(const DirEntries&) = delete;
    DirEntries& operator=(const DirEntries&) = delete;
    ~DirEntries();

    iterator begin();
    iterator end() noexcept;

    /// The errno that ended the listing early, 0 when it ended normally.
    int error() const noexcept { return error_; }

   private:
    friend class Dir;
    explicit DirEntries(void* listing) noexcept;
    void advance();

    void* listing_ = nullptr;
    DirEntry current_{};
    int error_ = 0;
};

class DirEntries::iterator {
   public:
    using iterator_category = std::input_iterator_tag;
    using value_type = DirEntry;
    using difference_type = std::ptrdiff_t;
    using pointer = const DirEntry*;
    using reference = const DirEntry&;

    iterator() noexcept = default;

    reference operator*() const noexcept { return owner_->current_; }
    pointer operator->() const noexcept { return &owner_->current_; }

    iterator& operator++();

    void operator++(int) { ++*this; }

    friend bool operator==(const iterator& a, const iterator& b) noexcept {
        return a.owner_ == b.owner_;
    }

   private:
    friend class DirEntries;
    explicit iterator(DirEntries* owner) noexcept : owner_(owner) {}

    DirEntries* owner_ = nullptr;
};

class Dir {
   public:
    Dir() noexcept = default;
    /// Takes over a file that holds an open directory.
    explicit Dir(File directory) noexcept : file_(std::move(directory)) {}

    static Expected<Dir, Error> open(PathView path);
    /// Opens the directory that @p handle holds once more. The handle stays
    /// the caller's.
    static Expected<Dir, Error> open_handle(NativeHandle handle);

    /// The handle stays owned by this Dir and is valid until it closes.
    NativeHandle native_handle() const noexcept {
        return file_.native_handle();
    }
    bool is_open() const noexcept { return file_.is_open(); }

    /// The metadata of the entry name, following a symlink. "." is this
    /// directory.
    Expected<fs::FileStat, Error> stat(StringView name) const;
    /// The metadata of the entry name itself, not following a symlink.
    Expected<fs::FileStat, Error> lstat(StringView name) const;
    Expected<Dir, Error> open_dir(StringView name) const;
    /// open_dir() that fails on a symlink at name instead of following it.
    Expected<Dir, Error> open_dir_nofollow(StringView name) const;
    /// @ref File::open_at of name in this directory.
    Expected<File, Error> open_file(StringView name, OpenOptions options) const;
    /// True when the directory was made, false when name exists. Windows takes
    /// the access rules of this directory in place of the mode.
    Expected<bool, Error> make_dir(StringView name, int mode = 0777) const;
    /// Makes a new directory named prefix and 6 random letters or digits,
    /// mode 0700, and returns its name. On Windows it takes the access rules of
    /// this directory instead.
    Expected<String, Error> make_unique_dir(StringView prefix) const;
    /// Renames name to to_name in the directory to, replacing an entry there.
    Expected<void, Error> rename(StringView name, const Dir& to,
                                 StringView to_name) const;
    /// Renames name to to_name in to only when to_name does not exist, in one
    /// step. True when renamed, false when to_name exists, an error with
    /// Condition::Unsupported when the file system cannot do it. In
    /// WebAssembly it has the limit of @ref fs::rename_no_replace.
    Expected<bool, Error> rename_no_replace(StringView name, const Dir& to,
                                            StringView to_name) const;
    /// Makes to_name in to a hard link to name, never following a symlink.
    /// True when linked, false when to_name exists, an error with
    /// Condition::Unsupported when the file system has no hard links there.
    Expected<bool, Error> link(StringView name, const Dir& to,
                               StringView to_name) const;
    /// Removes the file or symlink name.
    Expected<void, Error> unlink(StringView name) const;
    /// Removes the directory name, in one step: true when removed, false when
    /// it is not empty.
    Expected<bool, Error> remove_dir(StringView name) const;
    /// Opens the directory again for the listing, so the caller may keep using
    /// *this and may list it again.
    Expected<DirEntries, Error> entries() const;

   private:
    File file_;
};

namespace fs {

/// walk() of the entries below the open directory dir, shown as shown in
/// the paths handed to fn. A child that leaves the tree while it is read is
/// an error, so a walk that ends well saw every entry.
Expected<std::uint64_t, Error> walk_strict(
    const Dir& dir, PathView shown,
    FunctionRef<WalkAction(PathView path, FileKind kind)> fn);

}  // namespace fs

}  // namespace dftracer::utils::dstd
#endif
