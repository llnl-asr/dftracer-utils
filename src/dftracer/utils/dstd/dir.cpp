// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/dir_internal.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/random.h>

#include <cerrno>
#include <cstdint>
#include <utility>

namespace dftracer::utils::dstd {

DirEntries::DirEntries(void* listing) noexcept : listing_(listing) {
    advance();
}

DirEntries::DirEntries(DirEntries&& other) noexcept
    : listing_(std::exchange(other.listing_, nullptr)),
      current_(std::exchange(other.current_, {})),
      error_(other.error_) {}

DirEntries& DirEntries::operator=(DirEntries&& other) noexcept {
    if (this != &other) {
        if (listing_ != nullptr) internal::close_listing(listing_);
        listing_ = std::exchange(other.listing_, nullptr);
        current_ = std::exchange(other.current_, {});
        error_ = other.error_;
    }
    return *this;
}

DirEntries::~DirEntries() {
    if (listing_ != nullptr) internal::close_listing(listing_);
}

void DirEntries::advance() {
    current_ = {};
    error_ = listing_ != nullptr ? internal::next_entry(listing_, current_) : 0;
}

DirEntries::iterator& DirEntries::iterator::operator++() {
    owner_->advance();
    if (owner_->current_.name.data() == nullptr) owner_ = nullptr;
    return *this;
}

DirEntries::iterator DirEntries::begin() {
    if (current_.name.data() == nullptr) return end();
    return iterator(this);
}

DirEntries::iterator DirEntries::end() noexcept { return iterator(); }

Expected<fs::FileStat, Error> Dir::lstat(StringView name) const {
    return file_.stat_at(name);
}

Expected<File, Error> Dir::open_file(StringView name,
                                     OpenOptions options) const {
    return File::open_at(file_, name, options);
}

String internal::unique_name(StringView prefix) {
    static constexpr StringView LETTERS =
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    static constexpr std::size_t SUFFIX_CHARS = 6;
    std::uint64_t bits = unique_bits();
    String name(prefix);
    for (std::size_t i = 0; i < SUFFIX_CHARS; ++i) {
        name.push_back(LETTERS[bits % LETTERS.size()]);
        bits /= LETTERS.size();
    }
    return name;
}

Expected<String, Error> Dir::make_unique_dir(StringView prefix) const {
    return internal::make_unique(
        prefix, [&](StringView name) { return make_dir(name, 0700); });
}

Expected<void, Error> Dir::unlink(StringView name) const {
    return file_.remove_at(name);
}

}  // namespace dftracer::utils::dstd
