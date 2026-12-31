// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_ERROR_H
#define DFTRACER_UTILS_DSTD_ERROR_H

#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/fnv1a.h>
#include <dftracer/utils/dstd/string.h>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <string_view>
#include <type_traits>

namespace dftracer::utils::dstd {

enum class Condition : std::uint16_t {
    Unknown,
    Internal,
    InvalidArgument,
    NotFound,
    Io,
    Parse,
    Compression,
    Timeout,
    Unsupported,
    Cancelled,
    ForkedHandle,
    OutOfMemory,
    NoSpace,
};

struct ErrorDomain {
    StringView name;
    std::uint64_t id;
};

constexpr ErrorDomain make_error_domain(StringView name) noexcept {
    return {name, hash::fnv1a_hash(name)};
}

struct ErrorCodeInfo {
    const ErrorDomain* domain;
    std::int32_t code;
    Condition condition;
    StringView name;
};

inline constexpr ErrorDomain CORE_ERROR_DOMAIN =
    make_error_domain("dftracer.utils.core");

namespace detail {

struct ErrorRow {
    Condition condition;
    StringView name;
};

/// The infos of the codes of one enum.
template <std::size_t N>
struct ErrorTable {
    ErrorCodeInfo rows[N];

    static constexpr std::size_t size() noexcept { return N; }

    /// A value outside the enum gets the first row.
    template <class E>
    constexpr const ErrorCodeInfo& operator[](E code) const noexcept {
        const auto at = static_cast<std::size_t>(code);
        return rows[at < N ? at : 0];
    }
};

/// The table of an enum whose values count up from 0. @p rows has one row for
/// each value, in their order. @p domain must live as long as the program.
template <std::size_t N>
constexpr ErrorTable<N> make_error_table(const ErrorDomain& domain,
                                         const ErrorRow (&rows)[N]) noexcept {
    ErrorTable<N> table{};
    for (std::size_t i = 0; i < N; ++i) {
        table.rows[i] = {&domain, static_cast<std::int32_t>(i),
                         rows[i].condition, rows[i].name};
    }
    return table;
}

}  // namespace detail

inline constexpr auto CORE_ERROR_INFOS = detail::make_error_table(
    CORE_ERROR_DOMAIN, {
                           {Condition::Unknown, "UNKNOWN"},
                           {Condition::Internal, "INTERNAL"},
                           {Condition::InvalidArgument, "INVALID_ARGUMENT"},
                           {Condition::NotFound, "NOT_FOUND"},
                           {Condition::Io, "IO"},
                           {Condition::Parse, "PARSE"},
                           {Condition::Compression, "COMPRESSION"},
                           {Condition::Timeout, "TIMEOUT"},
                           {Condition::Unsupported, "UNSUPPORTED"},
                           {Condition::Cancelled, "CANCELLED"},
                           {Condition::ForkedHandle, "FORKED_HANDLE"},
                           {Condition::OutOfMemory, "OUT_OF_MEMORY"},
                           {Condition::NoSpace, "NO_SPACE"},
                       });

constexpr const ErrorCodeInfo& error_info(Condition condition) noexcept {
    return CORE_ERROR_INFOS[condition];
}

constexpr StringView condition_name(Condition condition) noexcept {
    return error_info(condition).name;
}

template <class E>
concept ErrorEnum = std::is_enum_v<E> && requires(E value) {
    { error_info(value) } -> std::same_as<const ErrorCodeInfo&>;
};

/// A message that lives for the whole program: `text` has `length` bytes and a
/// terminating NUL. An @ref Error points at one without allocating.
struct StaticMessage {
    std::size_t length;
    const char* text;
};
static_assert(alignof(StaticMessage) >= 2,
              "an Error tags a static message in the low pointer bit");

/// The text of the format `S` when it has no holes, with `{{}}` unescaped.
template <FixedString S>
inline constexpr StaticMessage STATIC_FORMAT_MESSAGE{
    fmt_detail::PIECES<S>.total, fmt_detail::PIECES<S>.text};

/// Something that lives as long as the message of an @ref Error, such as the
/// Python exception behind it. `release` gets it when the last copy of the
/// error goes, on the thread that drops that copy.
struct ErrorAttachment {
    void (*release)(ErrorAttachment* self) noexcept;
};

class [[nodiscard]] Error {
   public:
    Error() noexcept;
    template <ErrorEnum E>
    Error(E code) noexcept : info_(&error_info(code)) {}
    /// When a message of more than about 1 KiB cannot be stored for lack of
    /// memory, the error has the name of its condition as message, so only an
    /// error made without a text has none.
    template <ErrorEnum E>
    Error(E code, StringView message) noexcept : info_(&error_info(code)) {
        if (!message.empty()) context_ = make_context(message);
    }
    /// An error whose message is the format `S` filled with `a...`, written
    /// straight into the one block that holds the message, or the name of the
    /// condition when that block cannot be allocated. A format with no holes
    /// allocates nothing: the error points at the constant text.
    template <FixedString S, ErrorEnum E, class... A>
    static Error from_format(E code, const A&... a) noexcept {
        static_assert(fmt_detail::Check<S, A...>::OK);
        if constexpr (fmt_detail::COUNTED<S>.holes == 0) {
            Error error(code);
            if constexpr (fmt_detail::PIECES<S>.total != 0)
                error.context_ = make_static_context(&STATIC_FORMAT_MESSAGE<S>);
            return error;
        } else {
            constexpr fmt_detail::Static<S> FORMAT{};
            Error error(code);
            const std::size_t bound =
                fmt_detail::bound<fmt_detail::PlainEscape>(FORMAT, a...);
            error.context_ = make_context_buffer(bound);
            if (error.context_ != nullptr) {
                char* const text = context_text(error.context_);
                char* const end = fmt_detail::write<fmt_detail::PlainEscape>(
                    FORMAT, text, a...);
                finish_context(error.context_,
                               static_cast<std::size_t>(end - text));
            } else {
                error.context_ = lost_message();
            }
            return error;
        }
    }
    template <FixedString S, ErrorEnum E, class... A>
    static Error from_format(E code, Format<S>, const A&... a) noexcept {
        return from_format<S>(code, a...);
    }

    Error(const Error&) noexcept;
    Error& operator=(const Error&) noexcept;
    Error(Error&&) noexcept;
    Error& operator=(Error&&) noexcept;
    ~Error();

    std::int32_t code() const noexcept { return info_->code; }
    Condition condition() const noexcept { return info_->condition; }
    bool is(Condition value) const noexcept { return condition() == value; }
    template <ErrorEnum E>
    bool is_code(E code) const noexcept {
        // A module that is linked on its own has its own copy of the tables.
        const ErrorCodeInfo& other = error_info(code);
        return info_ == &other || (info_->code == other.code &&
                                   info_->domain->id == other.domain->id &&
                                   info_->name == other.name);
    }
    bool in_domain(const ErrorDomain& domain) const noexcept {
        return info_->domain->id == domain.id;
    }
    const ErrorDomain& domain() const noexcept { return *info_->domain; }
    StringView name() const noexcept { return info_->name; }
    StringView message() const noexcept;
    /// The message with a terminating NUL, "" when there is none.
    const char* c_str() const noexcept;
    String format() const;

    /// Ties `attachment` to the message, for this error and each copy of it.
    /// False, and nothing is tied, when the message has no block of its own
    /// (no message, or constant text) or has an attachment already. Call it
    /// before the error is copied: it does not lock.
    bool attach(ErrorAttachment* attachment) noexcept;
    /// What @ref attach tied to the message, null when there is nothing.
    ErrorAttachment* attachment() const noexcept;

   private:
    struct Context;

    static Context* make_context(StringView message) noexcept;
    static Context* make_context_buffer(std::size_t capacity) noexcept;
    static char* context_text(Context* context) noexcept;
    static void finish_context(Context* context, std::size_t length) noexcept;
    static Context* make_static_context(const StaticMessage* message) noexcept;
    static Context* lost_message() noexcept;
    static void retain_context(Context* context) noexcept;
    static void release_context(Context* context) noexcept;

    const ErrorCodeInfo* info_;
    Context* context_ = nullptr;
};

static_assert(sizeof(Error) == 16);

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_ERROR_H
