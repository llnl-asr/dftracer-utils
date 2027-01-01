// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/named.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/frame_native.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/lazy/common.h>
#include <dftracer/utils/dataframe/query/keyed_rows.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/cache/lookup_store.h>
#include <dftracer/utils/trace/index/plan/rowsets.h>
#include <dftracer/utils/trace/views/stream_rows.h>
#include <dftracer/utils/trace/views/view_duql_internal.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <mutex>
#include <utility>

namespace dftracer::utils::trace::views::duql_detail {

std::unique_lock<std::mutex> lock_side(std::mutex& mu) {
    std::unique_lock<std::mutex> lock(mu, std::try_to_lock);
    if (!lock.owns_lock()) {
        // The owner can be waiting for its scan on this same worker pool.
        coro::BlockingRegion waiting;
        lock.lock();
    }
    return lock;
}

namespace {

constexpr std::uint64_t LOOKUP_MAX_ROWS = 1'000'000;
constexpr std::int64_t TYPE_PROBE_ROWS = 65'536;
// Keys a side's distinct rows in the lookup cache apart from its rows.
constexpr std::uint64_t DISTINCT_CACHE_SALT = 0x64697374696e6374ULL;
constexpr std::uint64_t LOOKUP_MAX_BYTES = std::uint64_t{256} << 20;

struct LookupCaps {
    std::uint64_t rows;
    std::uint64_t bytes;

    static LookupCaps read() {
        return {common::Env::get<std::uint64_t>("DUQL_LOOKUP_MAX_ROWS")
                    .value_or(LOOKUP_MAX_ROWS),
                common::Env::get<std::uint64_t>("DUQL_LOOKUP_MAX_BYTES")
                    .value_or(LOOKUP_MAX_BYTES)};
    }

    bool over(std::uint64_t n_rows, std::uint64_t n_bytes) const {
        return n_rows > rows || n_bytes > bytes;
    }

    Status check_rows(dstd::StringView name, std::uint64_t n) const {
        if (n > rows)
            return refuse<
                "'{}' gives {} rows or more, over DUQL_LOOKUP_MAX_ROWS ({}); "
                "a lookup reads a small row set: narrow it with 'where' or "
                "'select'">(name, n, rows);
        return {};
    }

    Status check_bytes(dstd::StringView name, std::uint64_t n) const {
        if (n > bytes)
            return refuse<
                "'{}' holds {} bytes, over DUQL_LOOKUP_MAX_BYTES ({}); a "
                "lookup reads a small row set: narrow it with 'select'">(
                name, n, bytes);
        return {};
    }
};

// The rows the lookup cache holds under `key`; a cache that cannot be read
// holds none.
dstd::Optional<dataframe::DataFrame> cached_rows(const CacheKey& key) {
    const auto db = trace::index::cache::open_lookup_db(
        key.path, trace::index::cache::CacheStore::Mode::ReadOnly);
    if (!db) return dstd::nullopt;
    auto bytes = trace::index::cache::read_lookup(*db, key.sig);
    if (!bytes || !*bytes) return dstd::nullopt;
    auto cached = dataframe::frame_from_native(**bytes);
    if (!cached) return dstd::nullopt;
    auto flat = dataframe::query::flat_frame(std::move(*cached));
    if (!flat) return dstd::nullopt;
    return std::move(*flat);
}

dstd::Result<dstd::RawBuffer<char>> native_bytes(
    dstd::Span<const dataframe::DataFrame> parts) {
    if (parts.size() == 1) return dataframe::frame_to_native(parts.front());
    dstd::Vector<const dataframe::DataFrame*> ptrs;
    for (const auto& p : parts) ptrs.push_back(&p);
    auto all = dataframe::concat(ptrs, dataframe::ConcatHow::Diagonal);
    if (!all) return all.error();
    return dataframe::frame_to_native(*all);
}

// Stores a side's rows in the lookup cache; a store that fails keeps none.
void persist(const CacheKey& key,
             dstd::Span<const dataframe::DataFrame> parts) {
    if (parts.empty()) return;
    const auto db = trace::index::cache::open_lookup_db(
        key.path, trace::index::cache::CacheStore::Mode::ReadWrite);
    if (!db) return;
    const auto bytes = native_bytes(parts);
    if (!bytes) return;
    trace::index::cache::persist_lookup(*db, key.sig,
                                        {bytes->data(), bytes->size()})
        .discard();
}

// The frame in `slot`, computed once under `mu`.
template <class Compute>
dstd::Result<dstd::SharedPtr<const dataframe::DataFrame>> cached(
    std::mutex& mu, dstd::SharedPtr<const dataframe::DataFrame>& slot,
    Compute compute) {
    const auto lock = lock_side(mu);
    if (!slot) {
        auto rows = compute();
        if (!rows) return rows.error();
        slot = std::move(*rows);
    }
    return slot;
}

}  // namespace

Sides::Sides(duql::Program p)
    : program(std::move(p)),
      views(program.sides.size()),
      columns(program.sides.size()),
      keys(program.sides.size()),
      files(program.sides.size()),
      stored(program.sides.size(), 0),
      frames_(program.sides.size()),
      frame_mu_(program.sides.size()),
      key_frames_(program.sides.size()),
      key_frame_mu_(program.sides.size()) {}

dstd::Result<dstd::SharedPtr<const dataframe::DataFrame>> Sides::frame(
    std::size_t i) {
    return cached(frame_mu_[i], frames_[i], [&] { return run(i); });
}

dstd::Result<dstd::SharedPtr<const dataframe::DataFrame>> Sides::probe(
    std::size_t i) const {
    const dataframe::LazyFrame plan = views[i]->head(TYPE_PROBE_ROWS).lazy();
    auto f = dftracer::utils::default_runtime().block_on(
        coro::named("duql_side_types", plan.collect()));
    if (!f) return f.error();
    return dstd::make_shared<const dataframe::DataFrame>(std::move(*f));
}

dstd::Result<dstd::SharedPtr<const dataframe::DataFrame>> Sides::key_frame(
    std::size_t i) {
    return cached(key_frame_mu_[i], key_frames_[i],
                  [&] { return distinct(i); });
}

dstd::Result<Pushdown> Sides::prepare(const duql::Pipeline& p) {
    dstd::Vector<std::size_t> reads;
    term_reads(p, reads);
    for (const auto i : reads)
        if (auto rows = frame(i); !rows) return rows.error();
    dstd::Vector<std::size_t> sets;
    set_reads(p, sets);
    for (const auto i : sets)
        if (std::find(reads.begin(), reads.end(), i) == reads.end())
            if (auto rows = key_frame(i); !rows) return rows.error();
    {
        const std::lock_guard<std::mutex> lock(bind_);
        dstd::Vector<const duql::TLookup*> unbound;
        duql::for_each_pipeline_term(p, [&](const duql::Term& t) {
            const auto* l = std::get_if<duql::TLookup>(&t.node);
            if (!l || duql::joined(*l) || l->slot->table) return;
            unbound.push_back(l);
        });
        for (const duql::TLookup* l : unbound) {
            if (l->slot->table) continue;
            // Read only the slot this preparation waited for. Another
            // pipeline can still be filling the other slot of the same side.
            const auto& rows =
                std::binary_search(reads.begin(), reads.end(), l->side)
                    ? frames_[l->side]
                    : key_frames_[l->side];
            auto table = dataframe::query::make_lookup_table(*l, rows);
            if (!table) return table.error();
            l->slot->table = std::move(*table);
        }
    }
    return key_sets(p);
}

// The rows of the FLAT frame `f` whose key over all columns is not in `seen`,
// which gets it.
static dstd::Result<dataframe::RowVector> unseen_rows(
    const dataframe::DataFrame& f, dataframe::lazy_internal::HashArena& seen) {
    dstd::Vector<const dataframe::Series*> columns;
    for (const dataframe::Series& c : f.columns) columns.push_back(&c);
    dataframe::RowVector out;
    dstd::String key;
    for (std::int64_t r = 0; r < f.num_rows(); ++r) {
        DFTRACER_UTILS_TRY(const bool has_key,
                           dataframe::query::set_row_key(key, columns, r));
        if (!has_key) continue;
        const std::int32_t id =
            seen.insert(dftracer::utils::dstd::hash::xxh3_64(key), key);
        if (id == seen.REFUSED) return dstd::no_memory(key.size());
        if (id == seen.NEW) DFTRACER_UTILS_TRY_VOID(out.try_push_back(r));
    }
    return out;
}

dstd::Result<dstd::SharedPtr<const dataframe::DataFrame>> Sides::distinct(
    std::size_t i) {
    const dstd::String& name = dstd::String(program.sides[i].name);
    dstd::Optional<CacheKey> key = keys[i];
    if (key) {
        key->sig = dftracer::utils::dstd::hash::splitmix64(key->sig ^
                                                           DISTINCT_CACHE_SALT);
        if (auto cached = cached_rows(*key))
            return dstd::make_shared<const dataframe::DataFrame>(
                std::move(*cached));
    }
    const std::uint64_t budget = dftracer::utils::memory::resolve_spill_budget(
        views[i]->memory_budget_bytes());
    dataframe::lazy_internal::HashArena seen;
    dstd::Vector<dataframe::DataFrame> parts;
    std::uint64_t bytes = 0;
    const dataframe::LazyFrame plan = views[i]->lazy();
    const Status ran = dftracer::utils::default_runtime().block_on(
        coro::named("duql_key_set", [&]() -> coro::CoroTask<Status> {
            auto gen =
                dataframe::lazy_internal::stream_unordered(plan, 0, false);
            for (;;) {
                auto f = co_await gen.next();
                if (!f) break;
                if (!*f) co_return f->error();
                auto flat = dataframe::query::flat_frame(std::move(**f));
                if (!flat) co_return flat.error();
                const dataframe::DataFrame& part = *flat;
                const auto take = unseen_rows(part, seen);
                if (!take) co_return take.error();
                if (take->empty()) continue;
                auto taken = dataframe::try_take_all(
                    part.columns, take->data(),
                    static_cast<std::int64_t>(take->size()));
                if (!taken) co_return taken.error();
                dataframe::DataFrame kept;
                kept.names = part.names;
                kept.columns = std::move(*taken);
                bytes += dataframe::query::frame_bytes(kept);
                if (bytes + seen.bytes() > budget)
                    co_return refuse<
                        "'{}' holds more distinct rows than the memory "
                        "budget ({} bytes); a top-level 'in' reads them into "
                        "memory: raise the budget, or write the test under "
                        "'not' or in a later 'where' to join it">(name, budget);
                parts.push_back(std::move(kept));
            }
            co_return Status{};
        }()));
    if (!ran) return ran.error();
    if (parts.empty()) {
        dataframe::DataFrame none;
        for (const auto& c : columns[i]) {
            none.names.emplace_back(c.name);
            none.columns.push_back(
                dataframe::Series::nulls(c.type.id == dataframe::TypeId::Unknown
                                             ? dataframe::TypeId::String
                                             : c.type.id,
                                         0));
        }
        return dstd::make_shared<const dataframe::DataFrame>(std::move(none));
    }
    if (key) persist(*key, parts);
    dstd::Vector<const dataframe::DataFrame*> ptrs;
    for (const auto& part : parts) ptrs.push_back(&part);
    auto all =
        dataframe::try_concat("lookup", ptrs, dataframe::ConcatHow::Diagonal);
    if (!all) return all.error();
    return dstd::make_shared<const dataframe::DataFrame>(std::move(*all));
}

dstd::Result<dstd::SharedPtr<const dataframe::DataFrame>> Sides::run(
    std::size_t i) {
    const dstd::String& name = dstd::String(program.sides[i].name);
    const LookupCaps caps = LookupCaps::read();
    const auto limit = static_cast<std::int64_t>(std::min<std::uint64_t>(
        caps.rows, std::numeric_limits<std::int64_t>::max() - 1));
    if (stored[i])
        if (auto f = trace::index::plan::stored_rowset(files[i], name)) {
            if (auto ok = caps.check_rows(
                    name, static_cast<std::uint64_t>(f->num_rows()));
                !ok)
                return ok.error();
            DFTRACER_UTILS_TRY(dataframe::DataFrame flat,
                               dataframe::query::flat_frame(std::move(*f)));
            if (auto ok =
                    caps.check_bytes(name, dataframe::query::frame_bytes(flat));
                !ok)
                return ok.error();
            return dstd::make_shared<const dataframe::DataFrame>(
                std::move(flat));
        }
    if (keys[i])
        if (auto cached = cached_rows(*keys[i]))
            return dstd::make_shared<const dataframe::DataFrame>(
                std::move(*cached));
    const dataframe::LazyFrame plan = views[i]->head(limit + 1).lazy();
    auto collected = dftracer::utils::default_runtime().block_on(
        coro::named("duql_lookup_side", plan.collect()));
    if (!collected) return collected.error();
    dataframe::DataFrame f = std::move(*collected);
    if (auto ok =
            caps.check_rows(name, static_cast<std::uint64_t>(f.num_rows()));
        !ok)
        return ok.error();
    DFTRACER_UTILS_TRY(f, dataframe::query::flat_frame(std::move(f)));
    if (auto ok = caps.check_bytes(name, dataframe::query::frame_bytes(f)); !ok)
        return ok.error();
    if (keys[i]) {
        auto selected = f.select(dstd::to_strings(f.names));
        if (!selected) return selected.error();
        dstd::Vector<dataframe::DataFrame> parts;
        parts.push_back(std::move(*selected));
        persist(*keys[i], parts);
    }
    return dstd::make_shared<const dataframe::DataFrame>(std::move(f));
}

dstd::Result<dstd::SharedPtr<Sides>> owner(const dstd::WeakPtr<Sides>& sides) {
    auto s = sides.lock();
    if (!s)
        return refuse(
            "a row set ran after the query that reads it was released");
    return s;
}

namespace {

class SideSource final : public dataframe::Source {
   public:
    SideSource(dstd::SharedPtr<Sides> strong, dstd::WeakPtr<Sides> weak,
               std::size_t side, dataframe::Schema schema)
        : strong_(std::move(strong)),
          weak_(std::move(weak)),
          side_(side),
          schema_(std::move(schema)) {}

    dataframe::Schema schema() const override { return schema_; }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        dataframe::ScanResult r;
        dstd::SharedPtr<Sides> sides = strong_;
        if (!sides) {
            auto owned = owner(weak_);
            if (!owned) return owned.error();
            sides = std::move(*owned);
        }
        r.cursor =
            dstd::make_unique<Rows>(std::move(sides), side_, req.projection);
        r.filters.assign(req.filters.size(), dataframe::Pushed::No);
        return r;
    }

    coro::CoroTask<dstd::Result<dstd::Optional<dataframe::DataFrame>>> no_rows()
        const override {
        dstd::SharedPtr<Sides> sides = strong_;
        if (!sides) {
            auto owned = owner(weak_);
            if (!owned) co_return owned.error();
            sides = std::move(*owned);
        }
        if (!sides->views[side_]) {
            auto declared = dataframe::Source::no_rows();
            co_return co_await std::move(declared);
        }
        auto reading = sides->views[side_]->lazy().no_rows();
        co_return co_await std::move(reading);
    }

   private:
    class Rows final : public dataframe::Cursor {
       public:
        Rows(dstd::SharedPtr<Sides> sides, std::size_t side,
             // types
             dstd::Vector<dstd::String> projection)
            : sides_(std::move(sides)),
              side_(side),
              projection_(std::move(projection)) {}

        coro::CoroTask<dataframe::MorselResult> next(
            std::int64_t max_rows) override {
            if (!rows_) {
                const auto frame = sides_->frame(side_);
                if (!frame) co_return frame.error();
                dataframe::DataFrame f;
                f.names = (*frame)->names;
                for (const auto& c : (*frame)->columns)
                    f.columns.push_back(c.share());
                auto scanned =
                    detail::scan_projected(std::move(f), projection_);
                if (!scanned) co_return scanned.error();
                rows_ = std::move(*scanned);
            }
            auto next_task = rows_->next(max_rows);
            co_return co_await std::move(next_task);
        }

       private:
        dstd::SharedPtr<Sides> sides_;
        std::size_t side_;
        dstd::Vector<dstd::String> projection_;
        dstd::UniquePtr<dataframe::Cursor> rows_;
    };

    dstd::SharedPtr<Sides> strong_;
    dstd::WeakPtr<Sides> weak_;
    std::size_t side_;
    dataframe::Schema schema_;
};

}  // namespace

dataframe::LazyFrame side_source(dstd::SharedPtr<Sides> strong,
                                 dstd::WeakPtr<Sides> weak, std::size_t side,
                                 dataframe::Schema schema) {
    return dataframe::LazyFrame::scan(dstd::make_shared<SideSource>(
        std::move(strong), std::move(weak), side, std::move(schema)));
}

dstd::SharedPtr<const dataframe::detail::Tap> side_tap(
    dstd::SharedPtr<Sides> strong, dstd::WeakPtr<Sides> weak,
    std::size_t side) {
    auto tap = dstd::make_shared<dataframe::detail::Tap>();
    tap->open = [strong = std::move(strong), weak = std::move(weak), side] {
        struct State {
            std::uint64_t rows = 0;
            std::uint64_t bytes = 0;
            bool over = false;
            dstd::Vector<dstd::Pair<std::int64_t, dataframe::DataFrame>> parts;
        };
        auto state = dstd::make_shared<State>();
        dstd::SharedPtr<Sides> s = strong;
        if (!s) {
            auto owned = owner(weak);
            if (owned)
                s = std::move(*owned);
            else {
                const dstd::Error error = owned.error();
                dataframe::detail::TapRun failed;
                failed.rows = [error](const dataframe::DataFrame&,
                                      std::int64_t) {
                    return dstd::Result<void>(error);
                };
                failed.end = [error] { return dstd::Result<void>(error); };
                return failed;
            }
        }
        const dstd::Optional<CacheKey> key = s->keys[side];
        const LookupCaps caps = LookupCaps::read();
        dataframe::detail::TapRun run;
        run.rows = [state, key, caps](
                       const dataframe::DataFrame& f,
                       std::int64_t place) -> dstd::Result<void> {
            if (state->over) return {};
            state->rows += static_cast<std::uint64_t>(f.num_rows());
            dataframe::DataFrame part;
            part.names = f.names;
            for (const auto& c : f.columns) part.columns.push_back(c.share());
            DFTRACER_UTILS_TRY(part,
                               dataframe::query::flat_frame(std::move(part)));
            state->bytes += dataframe::query::frame_bytes(part);
            if (caps.over(state->rows, state->bytes)) {
                state->over = true;
                state->parts.clear();
                return {};
            }
            if (key) state->parts.emplace_back(place, std::move(part));
            return {};
        };
        run.end = [state, key]() -> dstd::Result<void> {
            if (!key || state->over) return {};
            dstd::stable_sort(
                state->parts.begin(), state->parts.end(),
                [](const auto& a, const auto& b) { return a.first < b.first; });
            dstd::Vector<dataframe::DataFrame> parts;
            parts.reserve(state->parts.size());
            for (auto& [place, part] : state->parts)
                parts.push_back(std::move(part));
            persist(*key, parts);
            return {};
        };
        return run;
    };
    return tap;
}

dstd::Result<dstd::String> cache_state(const dstd::Optional<CacheKey>& key) {
    if (!key) return dstd::String("not cached");
    const auto db = trace::index::cache::open_lookup_db(
        key->path, trace::index::cache::CacheStore::Mode::ReadOnly);
    if (!db) return dstd::String("not cached");
    const auto exists = trace::index::cache::lookup_exists(*db, key->sig);
    if (!exists.has_value()) return exists.error();
    if (!*exists) return dstd::String("not cached");
    if (const auto bytes = trace::index::cache::read_lookup(*db, key->sig);
        bytes && *bytes)
        if (auto f = dataframe::frame_from_native(**bytes))
            return dstd::fmt<"cached, {} rows">(f->num_rows());
    return dstd::String("cached");
}

}  // namespace dftracer::utils::trace::views::duql_detail
