// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/builtin_field.h>
#include <dftracer/utils/trace/args_map.h>
#include <dftracer/utils/trace/event.h>
#include <dftracer/utils/trace/internal/key_owners.h>

#include <cmath>
#include <cstdint>
#include <utility>

namespace dftracer::utils::trace::detail {

namespace {

// A value at a key, with the sizes of the names on its path; an object or a
// list with no member has no value.
struct Waiting {
    dstd::String key;
    dstd::Vector<std::uint32_t> trail;
    dstd::Optional<ArgsValue> value;
};

// A member name with a dot read before the values wait: its key is the `size`
// bytes at `offset` of the dotted text, and the name starts at `start`.
struct Dotted {
    std::size_t offset;
    std::size_t size;
    std::size_t start;
};

// A key on the path of the member read last: its size and where its last name
// starts.
struct Link {
    std::size_t size;
    std::size_t start;
};

// The state of the args object a thread reads now; its buffers stay from
// record to record.
struct Pending {
    dstd::Vector<std::uint32_t> trail;
    dstd::Vector<Waiting> waiting;
    std::size_t used = 0;
    dstd::Vector<dstd::String> empties;
    std::size_t empty_count = 0;
    dstd::Vector<FlatArgs::Note> notes;
    dstd::String dotted_text;
    dstd::Vector<Dotted> dotted;
    dstd::String key;
    dstd::Vector<Link> chain;
    dstd::Vector<std::uint32_t> scratch;
    internal::KeyOwners owners;
};

Pending& pending() {
    static thread_local Pending p;
    return p;
}

// Whether `b` is `a`, a dot and more.
bool extends(dstd::StringView a, dstd::StringView b) {
    return b.size() > a.size() && b[a.size()] == '.' && b.starts_with(a);
}

enum class Sibling { Other, Same, Clash };

// How the member `name` at `start` relates to the noted name `n`.
Sibling sibling(const FlatArgs::Note& n, std::size_t start,
                dstd::StringView name) {
    if (n.data == nullptr || n.start != start) return Sibling::Other;
    const dstd::StringView other(n.data, n.size);
    if (other.size() == name.size())
        return other == name ? Sibling::Same : Sibling::Other;
    const bool clash = other.size() < name.size() ? extends(other, name)
                                                  : extends(name, other);
    return clash ? Sibling::Clash : Sibling::Other;
}

void put(Pending& p, dstd::StringView key,
         dstd::Span<const std::uint32_t> trail,
         dstd::Optional<ArgsValue>&& value) {
    if (p.used == p.waiting.size()) p.waiting.emplace_back();
    Waiting& w = p.waiting[p.used++];
    w.key.assign(key.data(), key.size());
    w.trail.assign(trail.begin(), trail.end());
    w.value = std::move(value);
}

}  // namespace

FlatArgs::Note FlatArgs::note_at(std::size_t i) const {
    return i < LOCAL_NOTES ? notes_[i] : pending().notes[i - LOCAL_NOTES];
}

// Start the thread-local state of this args object, once.
void FlatArgs::spill_start() {
    if (spilled_) return;
    Pending& p = pending();
    p.empty_count = 0;
    p.notes.clear();
    spilled_ = true;
}

void FlatArgs::spill_note(Note n) {
    spill_start();
    pending().notes.push_back(n);
}

bool FlatArgs::repeats_slow(ArgNames& names, dstd::StringView name) {
    bool clash = false;
    const std::size_t local_end = count_ < LOCAL_NOTES ? count_ : LOCAL_NOTES;
    for (std::size_t i = names.first_; i < local_end; ++i) {
        const Sibling s = sibling(notes_[i], names.start_, name);
        if (s == Sibling::Same) return true;
        clash = clash || s == Sibling::Clash;
    }
    if (clash || slow_ || count_ >= LOCAL_NOTES)
        return repeats_rest(names, name, clash);
    notes_[count_++] = {name.data(), static_cast<std::uint32_t>(name.size()),
                        static_cast<std::uint32_t>(names.start_)};
    return false;
}

// The rest of repeats_slow, apart so that its common path stays small: the
// spilled notes, then the note of `name` and the switch to the slow walk.
bool FlatArgs::repeats_rest(ArgNames& names, dstd::StringView name,
                            bool clash) {
    if (count_ > LOCAL_NOTES) {
        const dstd::Vector<Note>& spilled = pending().notes;
        const std::size_t from =
            names.first_ > LOCAL_NOTES ? names.first_ - LOCAL_NOTES : 0;
        for (std::size_t i = from; i < spilled.size(); ++i) {
            const Sibling s = sibling(spilled[i], names.start_, name);
            if (s == Sibling::Same) return true;
            clash = clash || s == Sibling::Clash;
        }
    }
    note(Note{name.data(), static_cast<std::uint32_t>(name.size()),
              static_cast<std::uint32_t>(names.start_)});
    if (slow_)
        push(name.size());
    else if (clash)
        engage();
    return false;
}

// The sizes of the member names of `key`, a path read before the values wait.
// Up to then no two paths share a key, so a dotted name noted at a start of
// `key` is the name there; any other name holds no dot.
void FlatArgs::name_sizes(dstd::StringView key,
                          dstd::Vector<std::uint32_t>& out) const {
    const Pending& p = pending();
    out.clear();
    std::size_t start = 0;
    for (;;) {
        std::size_t end = dstd::StringView::npos;
        for (const Dotted& d : p.dotted) {
            if (d.start != start || d.size > key.size()) continue;
            const dstd::StringView path(p.dotted_text.data() + d.offset,
                                        d.size);
            if (key.starts_with(path) &&
                (d.size == key.size() || key[d.size] == '.')) {
                end = d.size;
                break;
            }
        }
        if (end == dstd::StringView::npos) {
            end = key.find('.', start);
            if (end == dstd::StringView::npos) end = key.size();
        }
        out.push_back(static_cast<std::uint32_t>(end - start));
        if (end == key.size()) return;
        start = end + 1;
    }
}

// Put a value read before the values wait at `key`.
void FlatArgs::put_plain(dstd::StringView key,
                         dstd::Optional<ArgsValue>&& value) const {
    Pending& p = pending();
    name_sizes(key, p.scratch);
    put(p, key,
        dstd::Span<const std::uint32_t>(p.scratch.data(), p.scratch.size()),
        std::move(value));
}

void FlatArgs::engage() {
    spill_start();
    Pending& p = pending();
    slow_ = true;
    // Rebuild the key of each note in walk order: the parent of a note is the
    // last key on the path that ends just before its start. The dotted names
    // before the last note, the member read now, split the keys read so far.
    p.dotted.clear();
    p.dotted_text.clear();
    p.chain.clear();
    p.key.clear();
    for (std::size_t i = 0; i < count_; ++i) {
        const Note n = note_at(i);
        while (!p.chain.empty() && p.chain.back().size + 1 != n.start)
            p.chain.pop_back();
        p.key.resize(p.chain.empty() ? 0 : p.chain.back().size);
        if (!p.chain.empty()) p.key += '.';
        if (n.data != nullptr)
            p.key.append(n.data, n.size);
        else
            append_index(p.key, n.size);
        p.chain.push_back(Link{p.key.size(), n.start});
        if (i + 1 < count_ && n.data != nullptr &&
            dstd::StringView(n.data, n.size).find('.') !=
                dstd::StringView::npos) {
            p.dotted.push_back(Dotted{p.dotted_text.size(), p.key.size(),
                                      static_cast<std::size_t>(n.start)});
            p.dotted_text.append(p.key);
        }
    }
    p.used = 0;
    args_->drain(
        [&](dstd::StringView k, ArgsValue& v) { put_plain(k, std::move(v)); });
    for (std::size_t i = 0; i < p.empty_count; ++i)
        put_plain(p.empties[i], dstd::nullopt);
    args_->set_valid(true);
    // The path of the member read now, from its notes.
    p.trail.clear();
    for (const Link& link : p.chain)
        p.trail.push_back(static_cast<std::uint32_t>(link.size - link.start));
}

void FlatArgs::push(std::size_t size) {
    pending().trail.push_back(static_cast<std::uint32_t>(size));
}

void FlatArgs::pop() { pending().trail.pop_back(); }

void FlatArgs::add(dstd::StringView key, dstd::Optional<ArgsValue>&& value) {
    Pending& p = pending();
    put(p, key, dstd::Span<const std::uint32_t>(p.trail.data(), p.trail.size()),
        std::move(value));
}

void FlatArgs::note_empty(dstd::StringView key) {
    spill_start();
    Pending& p = pending();
    if (p.empty_count == p.empties.size()) p.empties.emplace_back();
    p.empties[p.empty_count++].assign(key.data(), key.size());
}

void FlatArgs::settle() {
    Pending& p = pending();
    if (slow_) {
        p.owners.clear();
        for (std::size_t i = 0; i < p.used; ++i) {
            p.owners.add(p.waiting[i].key);
            std::size_t end = 0;
            for (const std::uint32_t size : p.waiting[i].trail) {
                p.owners.step(end + size);
                end += size + 1;
            }
        }
        for (const std::size_t i : p.owners.settle())
            p.waiting[i].value.reset();
        for (std::size_t i = 0; i < p.used; ++i) {
            Waiting& w = p.waiting[i];
            if (w.value) args_->insert(w.key, std::move(*w.value));
        }
        p.used = 0;
        slow_ = false;
    }
    p.empty_count = 0;
    p.notes.clear();
    spilled_ = false;
    count_ = 0;
}

}  // namespace dftracer::utils::trace::detail

namespace dftracer::utils::trace {

bool whole_unsigned(simdjson::dom::element v, std::uint64_t& out,
                    dstd::StringView line, dstd::StringView key) {
    double d;
    if (v.get_double().get(d)) return false;
    // A double off an integer spells none; one on an integer may round one.
    if (line.empty() || std::trunc(d) != d || !(d >= 0.0) ||
        d > 18446744073709551616.0)
        return whole_unsigned(d, out);
    static thread_local json::JsonParser parser;
    if (!parser.parse(line)) return whole_unsigned(d, out);
    dstd::Optional<simdjson::ondemand::value> value = parser.get_value(key);
    if (!value) return whole_unsigned(d, out);
    return whole_unsigned(*value, out);
}

void settle_fields(DFTracerEvent& ev, simdjson::dom::object root,
                   dstd::StringView line) {
    using duql::BuiltinField;
    static thread_local dstd::StringArena strings(256);
    strings.clear();
    const auto read = [&](BuiltinField field) {
        return duql::read_builtin(field, root, strings, line);
    };
    const auto number = [&](BuiltinField field, detail::TopMember member,
                            LooseAxis axis, std::uint64_t& slot) {
        if ((ev.members & member) != 0 && !is_loose(ev.loose, axis))
            return true;
        const auto value = read(field);
        const bool is_whole = value.kind == duql::BuiltinValue::Kind::Whole;
        slot = is_whole ? value.number : 0;
        return is_whole;
    };
    using enum detail::TopMember;
    number(BuiltinField::Pid, TopPid, LooseAxis::Pid, ev.pid);
    number(BuiltinField::Tid, TopTid, LooseAxis::Tid, ev.tid);
    number(BuiltinField::Ts, TopTs, LooseAxis::Ts, ev.ts);
    ev.has_dur = number(BuiltinField::Dur, TopDur, LooseAxis::Dur, ev.dur);
    if (!ev.name.data()) ev.name = read(BuiltinField::Name).text;
    if (!ev.cat.data()) ev.cat = read(BuiltinField::Cat).text;
}

}  // namespace dftracer::utils::trace
