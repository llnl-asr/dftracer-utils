// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/canonical.h>
#include <dftracer/utils/json/json_escape.h>
#include <dftracer/utils/json/record_parser.h>

#include <cstddef>
#include <utility>

namespace dftracer::utils::json {

namespace {

struct Member {
    dstd::StringView key;
    simdjson::dom::element value;
};

// Writes to `out`. A LIMITED writer first asks for the room of each piece it
// writes and of each list of members, and stops with `error` at a refusal.
template <bool LIMITED>
class CanonicalWriter {
   public:
    CanonicalWriter(dstd::String& out, dstd::StringView step)
        : out_(out), step_(step) {}

    dstd::Optional<dstd::Error> error;

    bool write(simdjson::dom::element v) {
        using T = simdjson::dom::element_type;
        switch (v.type()) {
            case T::OBJECT:
                return write_object(v.get_object().value_unsafe());
            case T::ARRAY: {
                if (!has_room(out_, 1)) return false;
                out_ += '[';
                bool first = true;
                const simdjson::dom::array arr = v.get_array().value_unsafe();
                for (auto el : arr) {
                    if (!first) {
                        if (!has_room(out_, 1)) return false;
                        out_ += ',';
                    }
                    first = false;
                    if (!write(el)) return false;
                }
                if (!has_room(out_, 1)) return false;
                out_ += ']';
                return true;
            }
            case T::STRING:
                return write_string(v.get_string().value_unsafe());
            case T::INT64:
                return write_number(dstd::to_chars_i64,
                                    v.get_int64().value_unsafe());
            case T::UINT64:
                return write_number(dstd::to_chars_u64,
                                    v.get_uint64().value_unsafe());
            case T::BIGINT:
                return write_text(v.get_bigint().value_unsafe());
            case T::DOUBLE:
                return write_number(dstd::to_chars_double,
                                    v.get_double().value_unsafe());
            case T::BOOL:
                return write_text(v.get_bool().value_unsafe() ? "true"
                                                              : "false");
            case T::NULL_VALUE:
                return write_text("null");
        }
        return true;
    }

   private:
    template <class Items>
    bool has_room(Items& items, std::size_t extra) {
        if constexpr (LIMITED) {
            auto grown = dstd::grow(items, extra, step_);
            if (!grown) error = std::move(grown).error();
            return !error;
        }
        return true;
    }

    bool write_text(dstd::StringView text) {
        if (!has_room(out_, text.size())) return false;
        out_ += text;
        return true;
    }

    template <class T>
    bool write_number(char* (*format)(char*, char*, T), T value) {
        char buf[32];
        const char* end = format(buf, buf + sizeof(buf), value);
        return !end || write_text({buf, static_cast<std::size_t>(end - buf)});
    }

    bool write_string(dstd::StringView text) {
        if constexpr (LIMITED)
            if (!has_room(out_, escaped_json_size(text) + 2)) return false;
        out_ += '"';
        append_json_escaped(out_, text);
        out_ += '"';
        return true;
    }

    bool write_object(simdjson::dom::object object) {
        dstd::Vector<Member> members;
        // Exact, but for more than 2^24 members.
        if constexpr (LIMITED)
            if (!has_room(members, object.size())) return false;
        for (auto kv : object) {
            if (!has_room(members, 1)) return false;
            members.push_back({kv.key, kv.value});
        }
        {
            memory::Reservation room;
            if constexpr (LIMITED) {
                auto admitted = dstd::admit(
                    room,
                    dstd::stable_sort_buffer(members.size()) * sizeof(Member),
                    step_);
                if (!admitted) {
                    error = std::move(admitted).error();
                    return false;
                }
            }
            dstd::stable_sort(
                members.begin(), members.end(),
                [](const auto& a, const auto& b) { return a.key < b.key; });
        }
        if (!has_room(out_, 1)) return false;
        out_ += '{';
        for (std::size_t i = 0; i < members.size(); ++i) {
            if (i) {
                if (!has_room(out_, 1)) return false;
                out_ += ',';
            }
            if (!write_string(members[i].key) || !has_room(out_, 1))
                return false;
            out_ += ':';
            if (!write(members[i].value)) return false;
        }
        if (!has_room(out_, 1)) return false;
        out_ += '}';
        return true;
    }

    dstd::String& out_;
    dstd::StringView step_;
};

}  // namespace

void append_canonical_json(dstd::String& out, simdjson::dom::element v) {
    CanonicalWriter<false>(out, {}).write(v);
}

dstd::Result<void> try_append_canonical_json(dstd::String& out,
                                             simdjson::dom::element v,
                                             dstd::StringView step) {
    if (!dstd::has_hard_limit()) {
        append_canonical_json(out, v);
        return {};
    }
    CanonicalWriter<true> writer(out, step);
    if (!writer.write(v)) return std::move(*writer.error);
    return {};
}

dstd::String canonical_json_text(dstd::StringView text) {
    thread_local dftracer::utils::json::RecordParser parser;
    simdjson::dom::element root;
    if (parser.parse(simdjson::padded_string(text)).get(root) !=
        simdjson::SUCCESS)
        return dstd::String(text);
    dstd::String out;
    append_canonical_json(out, root);
    return out;
}

}  // namespace dftracer::utils::json
