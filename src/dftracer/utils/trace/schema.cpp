// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/trace/schema.h>

namespace dftracer::utils::trace {

namespace {

constexpr RecordKind kind_of(RecordPhase known) {
    return known == RecordPhase::Metadata ? RecordKind::Metadata
                                          : RecordKind::Row;
}

dstd::StringArena& phase_text() {
    static thread_local dstd::StringArena strings(256);
    strings.clear();
    return strings;
}

}  // namespace

RecordKind record_kind(const duql::BuiltinValue& ph) {
    using Kind = duql::BuiltinValue::Kind;
    if (ph.kind == Kind::Null) return RecordKind::NoPhase;
    return ph.kind == Kind::Whole ? kind_of(phase_from_int(ph.number))
                                  : RecordKind::Row;
}

RecordKind record_kind(json::Value& event, bool plain) {
    auto ph = plain ? event.find("ph") : event.find_first("ph");
    if (!ph) return RecordKind::NoPhase;
    const RecordPhase known = read_phase(*ph);
    if (known != RecordPhase::Unknown) [[likely]]
        return kind_of(known);
    return record_kind(
        duql::read_builtin(duql::BuiltinField::Ph, ph->raw(), phase_text()));
}

RecordKind record_kind(simdjson::dom::object record, dstd::StringView line) {
    simdjson::dom::element ph;
    if (record.at_key("ph").get(ph)) return RecordKind::NoPhase;
    const RecordPhase known = read_phase(ph);
    if (known != RecordPhase::Unknown) [[likely]]
        return kind_of(known);
    return record_kind(
        duql::read_builtin(duql::BuiltinField::Ph, ph, phase_text(), line));
}

}  // namespace dftracer::utils::trace
