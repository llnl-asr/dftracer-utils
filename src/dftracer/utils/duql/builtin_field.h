// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DUQL_BUILTIN_FIELD_H
#define DFTRACER_UTILS_DUQL_BUILTIN_FIELD_H

#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/duql/types.h>
#include <simdjson.h>

#include <cstdint>

namespace dftracer::utils::duql {

/// The fields of a dftracer record that have a fixed type.
enum class BuiltinField : std::uint8_t {
    None,
    Pid,
    Tid,
    Ts,
    Dur,
    Name,
    Cat,
    Fhash,
    Hhash,
    Ph
};

BuiltinField builtin_field(dstd::StringView path);
dstd::StringView builtin_name(BuiltinField field);

/// Where a record holds a built-in field: its own member, else the member of
/// its args, else a member of its own that spells the arg, as "args.pid" does.
/// Only the first holds a `ph`.
enum class BuiltinPlace : std::uint8_t { Record, Args, ArgKey };

/// The member of a record that spells `field` as an arg.
dstd::StringView arg_key(BuiltinField field);
/// The field that the member `key` of `place` holds.
BuiltinField field_at(BuiltinPlace place, dstd::StringView key);

/// Whether `field` is a whole number: pid, tid, ts or dur.
inline bool is_number_field(BuiltinField field) {
    return field >= BuiltinField::Pid && field <= BuiltinField::Dur;
}

/// The bit of `field` in a set of fields.
constexpr std::uint16_t field_bit(BuiltinField field) {
    return static_cast<std::uint16_t>(1U << static_cast<unsigned>(field));
}

/// The bits of each built-in field but `ph`, whose values all fit it.
inline constexpr std::uint16_t VALUE_FIELDS = static_cast<std::uint16_t>(
    field_bit(BuiltinField::Ph) - field_bit(BuiltinField::Pid));

/// Whether the JSON text `record` may hold a member of the name of one of
/// `fields`, a set of pid, tid, ts, dur, name and cat. Never false for one
/// that does.
bool may_hold_any(dstd::StringView record, std::uint16_t fields);

/// Whether the JSON text `record` may hold an "fhash" or "hhash" that is no
/// text. Never false for one that does.
bool may_hold_odd_hash(dstd::StringView record);

/// The code of a phase letter, "X", "C", "A", "M" or their digits "1" to "4";
/// 0 for any other text.
constexpr std::uint8_t phase_code(dstd::StringView text) {
    if (text.size() != 1) return 0;
    switch (text[0]) {
        case 'X':
        case '1':
            return 1;
        case 'C':
        case '2':
            return 2;
        case 'A':
        case '3':
            return 3;
        case 'M':
        case '4':
            return 4;
        default:
            return 0;
    }
}

/// What a record holds for a built-in field, at the first BuiltinPlace that has
/// it.
struct BuiltinValue {
    enum class Kind : std::uint8_t {
        /// Missing, null, {} or [].
        Null,
        /// A value the field cannot hold, read as null. For `ph`, a list or an
        /// object with items, which is a phase nobody knows.
        Unfit,
        /// The value of a number field, or a known phase, 1 to 4.
        Whole,
        /// The value of a text field, or the spelling of an unknown phase.
        Text
    };
    Kind kind = Kind::Null;
    std::uint64_t number = 0;
    dstd::StringView text;
};

/// The value of `field` spelled by `json`, the text of a line from the first
/// byte of the value on. `text` borrows from the line or from `strings`.
BuiltinValue read_builtin(BuiltinField field, dstd::StringView json,
                          dstd::StringArena& strings);

/// As above, for a value the DOM parser read from `line` at `place`. A number
/// that a double may round reads its digits from `line`, which may be empty
/// when nobody has it.
BuiltinValue read_builtin(BuiltinField field, simdjson::dom::element value,
                          dstd::StringArena& strings, dstd::StringView line,
                          BuiltinPlace place = BuiltinPlace::Record);

struct FoundBuiltin {
    simdjson::dom::element value;
    BuiltinPlace place = BuiltinPlace::Record;
};

/// The member that holds `field` in the record `root`.
dstd::Optional<FoundBuiltin> find_builtin(BuiltinField field,
                                          simdjson::dom::object root);

/// The value of `field` in the record `root` of `line`.
BuiltinValue read_builtin(BuiltinField field, simdjson::dom::object root,
                          dstd::StringArena& strings, dstd::StringView line);

/// The number that all of `text` spells times 10^`shift`, or nothing. A whole
/// one is an int64, else a uint64, while one of them holds it.
dstd::Optional<LiteralValue> number_from_text(dstd::StringView text,
                                              int shift = 0);

}  // namespace dftracer::utils::duql

#endif  // DFTRACER_UTILS_DUQL_BUILTIN_FIELD_H
