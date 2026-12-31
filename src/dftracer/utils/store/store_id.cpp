// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/dir.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/random.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/store/store_id.h>

#include <algorithm>
#include <chrono>
#include <thread>

namespace dftracer::utils::store::detail {

namespace {

/// How long a reader waits for the creator of a short store.id, on its own
/// clock: the file times come from another machine's clock on a shared file
/// system, so they say nothing about how long a creator took.
constexpr std::uint64_t CREATOR_LIMIT_NS = 2'000'000'000ULL;
constexpr std::chrono::milliseconds LONGEST_PAUSE{16};

/// True when `text` is made of hex digits only, and so is an id or the start
/// of one.
bool is_hex_prefix(dstd::StringView text, std::uint64_t& value) {
    value = 0;
    for (const char c : text) {
        std::uint64_t digit = 0;
        if (c >= '0' && c <= '9') {
            digit = static_cast<std::uint64_t>(c - '0');
        } else if (c >= 'a' && c <= 'f') {
            digit = static_cast<std::uint64_t>(c - 'a' + 10);
        } else {
            return false;
        }
        value = (value << 4U) | digit;
    }
    return true;
}

/// The whole content of the file `name` in the open directory `dir`.
dstd::Expected<dstd::String, dstd::Error> read_at(const dstd::File& dir,
                                                  dstd::StringView name) {
    auto file = dstd::File::open_at(dir, name, dstd::OpenOptions{});
    if (!file) return dstd::Unexpected<dstd::Error>(file.error());
    auto size = file->size();
    if (!size) return dstd::Unexpected<dstd::Error>(size.error());
    dstd::String text(static_cast<std::size_t>(*size), '\0');
    auto read = file->read_at(
        0, dstd::Span<std::uint8_t>(
               reinterpret_cast<std::uint8_t*>(text.data()), text.size()));
    if (!read) return dstd::Unexpected<dstd::Error>(read.error());
    text.resize(*read);
    return text;
}

/// Names the whole file `name` store.id when there is none. False when there is
/// one, and on an error. A file system without a rename that does not replace
/// takes a hard link.
bool name_new_store_id(const dstd::Dir& dir, dstd::StringView name) {
    auto named = dir.rename_no_replace(name, dir, STORE_ID_FILE);
    if (!named.has_value() && named.error().is(dstd::Condition::Unsupported))
        named = dir.link(name, dir, STORE_ID_FILE);
    return named.has_value() && *named;
}

enum class OldId { Keep, Replace };

/// Writes a new id to a file of its own name and then gives that file the name
/// store.id, so no reader sees a short one. Returns the id, or none when
/// store.id is not the file made here.
dstd::Optional<std::uint64_t> make_store_id(const dstd::File& dir, OldId old) {
    const auto id = dstd::random_bits();
    if (!id) return dstd::nullopt;
    const auto temp_id = dstd::random_bits();
    if (!temp_id) return dstd::nullopt;
    const dstd::String name =
        dstd::fmt<"{}.{:016x}.tmp">(STORE_ID_FILE, *temp_id);
    const dstd::String text = dstd::fmt<"{:016x}">(*id);
    {
        auto temp =
            dstd::File::open_at(dir, name,
                                {.access = dstd::Access::Write,
                                 .creation = dstd::Creation::OnlyIfNew});
        if (!temp) return dstd::nullopt;
        const bool written =
            temp->write_all_at(0, {text.data(), text.size()}).has_value();
        const bool closed = temp->close().has_value();
        if (!written || !closed) {
            dir.remove_at(name).discard();
            return dstd::nullopt;
        }
    }
    bool is_named = false;
    if (old == OldId::Replace) {
        is_named = dir.rename_at(name, STORE_ID_FILE).has_value();
    } else if (const auto opened =
                   dstd::Dir::open_handle(dir.native_handle())) {
        is_named = name_new_store_id(*opened, name);
    }
    // A hard link leaves the first name too.
    if (!is_named || old == OldId::Keep) dir.remove_at(name).discard();
    if (!is_named) return dstd::nullopt;
    return *id;
}

}  // namespace

dstd::String marker_file_name(std::uint64_t id) {
    return dstd::fmt<"id-{:016x}.mark">(id);
}

bool path_is_gone(const dstd::Error& error) {
    return error.is(dstd::Condition::NotFound);
}

StoreIdRead read_store_id(const dstd::File& dir) {
    const std::uint64_t started = dstd::steady_now_ns();
    std::chrono::milliseconds pause{1};
    for (;;) {
        const auto text = read_at(dir, STORE_ID_FILE);
        if (!text) {
            return {path_is_gone(text.error()) ? IdFile::Missing
                                               : IdFile::Unreadable,
                    0};
        }
        std::uint64_t id = 0;
        const bool hex = is_hex_prefix(*text, id);
        if (hex && text->size() == STORE_ID_DIGITS) {
            return {IdFile::Found, id};
        }
        // A creator of an older version writes the id into store.id itself,
        // so the start of an id can be a write in progress. Anything else was
        // not written by a creator, and is replaced at once.
        if (!hex || text->size() > STORE_ID_DIGITS) {
            return {IdFile::Invalid, 0};
        }
        if (dstd::steady_now_ns() - started > CREATOR_LIMIT_NS) {
            return {IdFile::Invalid, 0};
        }
        std::this_thread::sleep_for(pause);
        pause = std::min(pause * 2, LONGEST_PAUSE);
    }
}

bool ensure_marker_file(const dstd::File& dir, std::uint64_t id) {
    const dstd::String marker = marker_file_name(id);
    if (dir.stat_at(marker)) return true;
    auto made = dstd::File::open_at(
        dir, marker,
        {.access = dstd::Access::Write, .creation = dstd::Creation::OnlyIfNew});
    if (made) made->close().discard();
    return dir.stat_at(marker).has_value();
}

std::uint64_t ensure_store_id(const dstd::File& dir, IdFile* seen) {
    StoreIdRead found = read_store_id(dir);
    if (seen) *seen = found.state;
    if (found.state == IdFile::Missing) {
        // It fails too when another process made the file first, whose id the
        // read gives.
        if (const auto id = make_store_id(dir, OldId::Keep))
            found = {IdFile::Found, *id};
        else
            found = read_store_id(dir);
        if (seen) *seen = found.state;
    }
    if (found.state == IdFile::Invalid) {
        // The creator died before it wrote the id. Racing repairs each rename
        // a whole file, and every one of them reads the winner's.
        if (!make_store_id(dir, OldId::Replace).has_value()) return 0;
        found = read_store_id(dir);
        if (seen) *seen = found.state;
    }
    if (found.state == IdFile::Found && ensure_marker_file(dir, found.id)) {
        return found.id;
    }
    return 0;
}

}  // namespace dftracer::utils::store::detail
