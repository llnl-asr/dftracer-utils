// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/data_file.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/io_fault.h>
#include <dftracer/utils/store/open_extent.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/writer.h>
#include <dftracer/utils/store/writer_extents.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <store/test_support.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <utility>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;
using namespace dftracer::utils::store::test_support;

constexpr std::uint32_t EXTENT_BYTES = 64 * 1024;
/// A segment of one raw batch: two fit an extent, so an extent can stay open
/// with segments of two commits in it and nothing writing them.
constexpr std::size_t RAW_KEYS = 3;
constexpr std::size_t RAW_VALUE_BYTES = 8000;
constexpr std::size_t FOLD_KEYS = 1600;
constexpr int SCOPES = 4;
constexpr int RETRY_ATTEMPTS = 4000;
constexpr int BATCH_ATTEMPTS = 64;
constexpr std::chrono::seconds TASK_LIMIT{60};
constexpr std::chrono::seconds WAIT_LIMIT{30};

// A sanitizer, Valgrind or coverage build makes a commit tens of times
// slower, so the thread and batch counts of the concurrent cases shrink there.
// Each case keeps its shape and every assertion. Only the number of commits
// differs.
#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__) || \
    defined(DFTRACER_UTILS_COVERAGE_BUILD) ||                        \
    defined(DFTRACER_UTILS_VALGRIND_MODE)
constexpr bool SANITIZED = true;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
constexpr bool SANITIZED = true;
#else
constexpr bool SANITIZED = false;
#endif
#else
constexpr bool SANITIZED = false;
#endif

memory::PoolHandle child_pool(dstd::StringView name, std::size_t limit) {
    return memory::detail::current_pool().child(name, memory::PoolKind::Scratch,
                                                memory::Limits{limit});
}

dstd::String scope_path(int index) {
    return dstd::fmt<"/data/backpressure-{}.dft">(index);
}

/// Options that commit only when asked: neither the size nor the interval ever
/// fires, so a commit is the only thing that seals an extent.
engine::WriterOptions manual_options(std::uint64_t quota) {
    engine::WriterOptions options;
    options.extent_size = EXTENT_BYTES;
    options.extent_quota_bytes = quota;
    options.commit_bytes = std::uint64_t{1} << 40;
    options.commit_interval = std::chrono::hours(1);
    options.host = dstd::String("host");
    options.label = dstd::String("label");
    return options;
}

template <class Handle>
void await_handle(Handle& handle, std::chrono::seconds limit) {
    // Wait on even past the limit: the tasks use the test's writer, so
    // leaving early frees it under them.
    CHECK(handle.future.wait_for(limit) == std::future_status::ready);
    handle.wait().discard();
}

template <class Body>
void run_coros(int count, Body& body, dstd::StringView tag) {
    TaskHandle handle = store_runtime().submit(
        coro::with_scope(
            [&body, count](coro::Scope& scope) -> coro::CoroTask<void> {
                for (int t = 0; t < count; ++t) scope.spawn(body(t));
                co_return;
            }),
        tag);
    await_handle(handle, TASK_LIMIT);
}

void await_space(engine::Writer& writer) {
    TaskHandle handle = store_runtime().submit(writer.space(), "writer-space");
    await_handle(handle, WAIT_LIMIT);
}

template <class KeyFn, class ValueFn>
Batch raw_batch(engine::Writer& writer, engine::NamespaceId space,
                const ScopeKey& scope, std::size_t keys,
                std::size_t value_bytes, KeyFn key_of, ValueFn value_of) {
    Batch batch = writer.batch(space, scope, 0);
    for (std::size_t k = 0; k < keys; ++k) {
        const dstd::String value = padded(value_of(k), value_bytes);
        batch.put(view_of(key_of(k)), view_of(value));
    }
    return batch;
}

Batch fold_batch(engine::Writer& writer, engine::NamespaceId space,
                 const ScopeKey& scope, std::int64_t value, std::size_t keys) {
    Batch batch = writer.batch(space, scope, 0);
    for (std::size_t k = 0; k < keys; ++k) {
        const dstd::String key = dstd::fmt<"m{}{}">(
            dstd::String(4 - dstd::to_string(k).size(), '0'), k);
        const dstd::String bytes = i64_bytes(value);
        batch.fold(view_of(key), view_of(bytes));
    }
    return batch;
}

dstd::String raw_key(int thread, int round, std::size_t k) {
    return dstd::fmt<"t{}-b{}-k{}">(thread, round, k);
}

dstd::String raw_value(dstd::StringView tag, int thread, int round,
                       std::size_t k) {
    return dstd::fmt<"{}-{}-{}-{}">(tag, thread, round, k);
}

dstd::String fold_key(std::size_t k) {
    return dstd::fmt<"m{}{}">(dstd::String(4 - dstd::to_string(k).size(), '0'),
                              k);
}

struct CopyRow {
    dstd::String scope;
    std::uint32_t id = 0;
    std::uint64_t generation = 0;
};

dstd::Vector<CopyRow> read_copies(dstd::StringView path) {
    auto reader = engine::DataFileReader::open(dstd::String(path));
    REQUIRE(reader.has_value());
    dstd::Map<std::uint32_t, dstd::String> scope_paths;
    for (const store::engine::ScopeItem& scope : reader->index().scopes) {
        REQUIRE_FALSE(scope.paths.empty());
        scope_paths[scope.local_id] = dstd::String(scope.paths[0]);
    }
    dstd::Vector<CopyRow> out;
    for (const store::engine::CopyItem& copy : reader->index().copies) {
        out.push_back(
            {scope_paths[copy.scope_id], copy.local_id, copy.generation});
    }
    return out;
}

std::uint32_t copy_id_of(dstd::Span<const CopyRow> copies,
                         dstd::StringView scope) {
    for (const CopyRow& copy : copies) {
        if (copy.scope == scope) return copy.id;
    }
    return 0;
}

template <class KeyFn, class ValueFn>
RowsByScope expected_batches(const ScopeKey& scope, int batches, KeyFn key_of,
                             ValueFn value_of) {
    RowsByScope expected;
    for (int b = 0; b < batches; ++b) {
        for (std::size_t k = 0; k < RAW_KEYS; ++k) {
            expected[{dstd::String(scope.paths[0]), key_of(b, k)}] =
                padded(value_of(b, k), RAW_VALUE_BYTES);
        }
    }
    return expected;
}

/// One coroutine commits `batches` raw batches of one scope with the retry the
/// writer documents, and none of them fails.
template <class KeyFn, class ValueFn>
void commit_from_one_coroutine(engine::Writer& writer,
                               engine::NamespaceId space, const ScopeKey& scope,
                               int batches, KeyFn key_of, ValueFn value_of,
                               dstd::StringView name) {
    std::atomic<int> errors{0};
    TaskHandle handle = store_runtime().submit(
        coro::with_scope([&](coro::Scope& scope_runner)
                             -> coro::CoroTask<void> {
            scope_runner.spawn([&]() -> coro::CoroTask<void> {
                for (int b = 0; b < batches; ++b) {
                    auto op = commit_retrying(
                        writer,
                        raw_batch(
                            writer, space, scope, RAW_KEYS, RAW_VALUE_BYTES,
                            [&, b](std::size_t k) { return key_of(b, k); },
                            [&, b](std::size_t k) { return value_of(b, k); }),
                        RETRY_ATTEMPTS);
                    auto done = co_await op;
                    if (!done.has_value()) errors.fetch_add(1);
                }
            });
            co_return;
        }),
        name);
    await_handle(handle, TASK_LIMIT);
    CHECK(errors.load() == 0);
}

dstd::UniquePtr<engine::Writer> make_pooled_writer(
    const dftu_utils_test::ScopedTestDir& dir,
    const memory::PoolHandle& budget_pool, std::uint64_t quota) {
    memory::detail::Scope pool_scope(*budget_pool.get());
    return make_writer(dir, manual_options(quota));
}

}  // namespace

TEST_CASE("back pressure: 64 coroutines commit over a two extent quota") {
    constexpr int COROS = SANITIZED ? 6 : 64;
    constexpr int ROUNDS = SANITIZED ? 4 : 20;
    constexpr std::uint64_t QUOTA = 2 * EXTENT_BYTES;

    dftu_utils_test::ScopedTestDir dir("store_backpressure_many");
    auto writer = make_writer(dir, manual_options(QUOTA));

    const engine::NamespaceId raw_a = require_ns(*writer, put_spec("raw-a", 0));
    const engine::NamespaceId raw_b = require_ns(*writer, put_spec("raw-b", 1));
    const engine::NamespaceId sums =
        require_ns(*writer, fold_spec("sums", FoldKind::SumI64));

    const auto scope_of = [](int thread, int round) {
        return scope_path((thread * 31 + round * 7) % SCOPES);
    };

    RowsByScope expected_a;
    RowsByScope expected_b;
    // A scan of a fold namespace folds the scopes together, so the sums are
    // keyed by key alone.
    dstd::Map<dstd::String, std::int64_t> expected_sum;
    for (int t = 0; t < COROS; ++t) {
        for (int r = 0; r < ROUNDS; ++r) {
            const dstd::String scope = scope_of(t, r);
            for (std::size_t k = 0; k < RAW_KEYS; ++k) {
                expected_a[{scope, raw_key(t, r, k)}] =
                    padded(raw_value("a", t, r, k), RAW_VALUE_BYTES);
                expected_b[{scope, raw_key(t, r, k)}] =
                    padded(raw_value("b", t, r, k), RAW_VALUE_BYTES);
            }
            for (std::size_t k = 0; k < FOLD_KEYS; ++k) {
                expected_sum[fold_key(k)] += t + 1;
            }
        }
    }

    std::atomic<int> errors{0};
    auto body = [&](int t) -> coro::CoroTask<void> {
        for (int r = 0; r < ROUNDS; ++r) {
            const ScopeKey scope_key = file_scope(scope_of(t, r));
            const auto key_of = [t, r](std::size_t k) {
                return raw_key(t, r, k);
            };
            auto op_a = commit_retrying(
                *writer,
                raw_batch(
                    *writer, raw_a, scope_key, RAW_KEYS, RAW_VALUE_BYTES,
                    key_of,
                    [t, r](std::size_t k) { return raw_value("a", t, r, k); }),
                RETRY_ATTEMPTS);
            auto a = co_await op_a;
            if (!a.has_value()) errors.fetch_add(1);
            auto op_b = commit_retrying(
                *writer,
                raw_batch(
                    *writer, raw_b, scope_key, RAW_KEYS, RAW_VALUE_BYTES,
                    key_of,
                    [t, r](std::size_t k) { return raw_value("b", t, r, k); }),
                RETRY_ATTEMPTS);
            auto b = co_await op_b;
            if (!b.has_value()) errors.fetch_add(1);
            auto sum = co_await commit_retrying(
                *writer, fold_batch(*writer, sums, scope_key, t + 1, FOLD_KEYS),
                RETRY_ATTEMPTS);
            if (!sum.has_value()) errors.fetch_add(1);
        }
    };
    run_coros(COROS, body, "backpressure");
    CHECK(errors.load() == 0);

    close_ok(*writer);

    const engine::WriterExtentsCounters counters =
        engine::WriterTestHook::extents(*writer);
    CHECK(counters.quota == QUOTA);
    CHECK(counters.busy > 0);
    CHECK(counters.over_quota == 0);
    CHECK(counters.peak_held <= counters.quota + EXTENT_BYTES);
    CHECK(counters.held == 0);
    CHECK(counters.reserved == 0);

    auto snapshot = open_snapshot(dir.str());

    check_rows(*snapshot, put_spec("raw-a", 0), expected_a);

    check_rows(*snapshot, put_spec("raw-b", 1), expected_b);

    check_sums(*snapshot, fold_spec("sums", FoldKind::SumI64), expected_sum);
}

TEST_CASE("back pressure: a one extent quota holds one extent at a time") {
    constexpr int BATCHES = SANITIZED ? 8 : 40;

    dftu_utils_test::ScopedTestDir dir("store_backpressure_quota");
    auto writer = make_writer(dir, manual_options(EXTENT_BYTES));

    const engine::NamespaceId space = require_ns(*writer, put_spec("quota", 0));
    const ScopeKey scope = file_scope(scope_path(0));

    const auto key_of = [](int batch, std::size_t k) {
        return dstd::fmt<"q{}-k{}">(batch, k);
    };
    const auto value_of = [](int batch, std::size_t k) {
        return dstd::fmt<"v{}-{}">(batch, k);
    };

    const RowsByScope expected =
        expected_batches(scope, BATCHES, key_of, value_of);
    commit_from_one_coroutine(*writer, space, scope, BATCHES, key_of, value_of,
                              "quota");

    const engine::WriterExtentsCounters before =
        engine::WriterTestHook::extents(*writer);
    CHECK(before.quota == EXTENT_BYTES);
    CHECK(before.busy > 0);
    CHECK(before.over_quota == 0);
    CHECK(before.peak_held <= before.quota);

    close_ok(*writer);

    const engine::WriterExtentsCounters after =
        engine::WriterTestHook::extents(*writer);
    CHECK(after.held == 0);
    CHECK(after.reserved == 0);

    auto snapshot = open_snapshot(dir.str());
    auto cursor = snapshot->scan_all(put_spec("quota", 0), {}, {});
    const RowsByScope got = index_rows(collect_scoped(cursor));
    CHECK(got.size() == expected.size());
    CHECK(got == expected);

    dftu_utils_test::ScopedTestDir other("store_backpressure_zero_quota");
    auto refused = engine::Writer::create(
        other.str(), *store_runtime().executor(), manual_options(0));
    REQUIRE_FALSE(refused.has_value());
    CHECK(refused.error().is(dstd::Condition::InvalidArgument));
}

TEST_CASE("back pressure: a Busy commit assigns no copy id or generation") {
    dftu_utils_test::ScopedTestDir dir("store_backpressure_busy");
    auto writer = make_writer(dir, manual_options(EXTENT_BYTES));

    const engine::NamespaceId space = require_ns(*writer, put_spec("busy", 0));
    // The refused commit names the second scope, so its copy id only shows
    // whether the commit that was Busy consumed one.
    const ScopeKey refused_scope = file_scope(scope_path(0));
    const ScopeKey first_scope = file_scope(scope_path(1));
    const ScopeKey third_scope = file_scope(scope_path(2));

    // Two of these do not fit the one extent quota, and one leaves its extent
    // open with room for the small third batch.
    constexpr std::size_t BUSY_KEYS = 6;
    constexpr std::size_t BUSY_VALUE_BYTES = 8000;
    const auto one = [&](const ScopeKey& scope, dstd::StringView tag) {
        return raw_batch(
            *writer, space, scope, BUSY_KEYS, BUSY_VALUE_BYTES,
            [&tag](std::size_t k) { return dstd::fmt<"{}-k{}">(tag, k); },
            [&tag](std::size_t k) { return dstd::fmt<"{}-{}">(tag, k); });
    };

    REQUIRE(writer->commit(one(first_scope, "first")).has_value());

    Batch refused = one(refused_scope, "refused");
    auto blocked = writer->commit(std::move(refused));
    REQUIRE_FALSE(blocked.has_value());
    REQUIRE(is_busy(blocked.error()));

    REQUIRE(writer
                ->commit(raw_batch(
                    *writer, space, third_scope, 1, 64,
                    [](std::size_t) { return dstd::String("third"); },
                    [](std::size_t) { return dstd::String("third"); }))
                .has_value());

    await_space(*writer);

    auto retried = writer->commit(std::move(refused));
    REQUIRE(retried.has_value());

    close_ok(*writer);

    const dstd::Vector<CopyRow> copies =
        read_copies(dstd::String(writer->path()));
    REQUIRE(copies.size() == 3);
    CHECK(copy_id_of(copies, scope_path(1)) == 1);
    CHECK(copy_id_of(copies, scope_path(2)) == 2);
    CHECK(copy_id_of(copies, scope_path(0)) == 3);
    for (const CopyRow& copy : copies) CHECK(copy.generation == 1);

    auto snapshot = open_snapshot(dir.str());
    REQUIRE(snapshot->state(put_spec("busy", 0), refused_scope) ==
            ScopeState::Ready);
    for (const ScopeKey& scope : {first_scope, refused_scope}) {
        const dstd::String tag = scope == first_scope ? "first" : "refused";
        for (std::size_t k = 0; k < BUSY_KEYS; ++k) {
            const dstd::String key = dstd::fmt<"{}-k{}">(tag, k);
            const dstd::String expected =
                padded(dstd::fmt<"{}-{}">(tag, k), BUSY_VALUE_BYTES);
            check_text(*snapshot, put_spec("busy", 0), scope, key, expected);
        }
    }
    check_text(*snapshot, put_spec("busy", 0), third_scope, "third",
               padded("third", 64));
}

TEST_CASE("back pressure: a batch larger than the quota is taken over it") {
    constexpr std::size_t BIG_KEYS = 8;
    constexpr std::size_t BIG_VALUE_BYTES = 9000;

    dftu_utils_test::ScopedTestDir dir("store_backpressure_over");
    auto writer = make_writer(dir, manual_options(EXTENT_BYTES));

    const engine::NamespaceId space = require_ns(*writer, put_spec("over", 0));
    const ScopeKey scope = file_scope(scope_path(0));

    const auto key_of = [](std::size_t k) { return dstd::fmt<"big-k{}">(k); };
    const auto value_of = [](std::size_t k) { return dstd::fmt<"big-{}">(k); };

    // Nothing is held, so no write can free room: the batch is taken past the
    // quota rather than refused for a wait nobody can end.
    auto taken = writer->commit(raw_batch(*writer, space, scope, BIG_KEYS,
                                          BIG_VALUE_BYTES, key_of, value_of));
    REQUIRE(taken.has_value());

    const engine::WriterExtentsCounters counters =
        engine::WriterTestHook::extents(*writer);
    CHECK(counters.quota == EXTENT_BYTES);
    CHECK(counters.over_quota == 1);
    CHECK(counters.peak_held > counters.quota);
    CHECK(counters.busy == 0);

    std::atomic<int> errors{0};
    TaskHandle handle = store_runtime().submit(
        coro::with_scope(
            [&](coro::Scope& scope_runner) -> coro::CoroTask<void> {
                scope_runner.spawn([&]() -> coro::CoroTask<void> {
                    auto small = co_await commit_retrying(
                        *writer,
                        raw_batch(
                            *writer, space, scope, 1, 64,
                            [](std::size_t) { return dstd::String("after"); },
                            [](std::size_t) { return dstd::String("after"); }),
                        BATCH_ATTEMPTS);
                    if (!small.has_value()) errors.fetch_add(1);
                });
                co_return;
            }),
        "over");
    await_handle(handle, TASK_LIMIT);
    CHECK(errors.load() == 0);

    close_ok(*writer);

    auto snapshot = open_snapshot(dir.str());
    for (std::size_t k = 0; k < BIG_KEYS; ++k) {
        check_text(*snapshot, put_spec("over", 0), scope, key_of(k),
                   padded(value_of(k), BIG_VALUE_BYTES));
    }
    check_text(*snapshot, put_spec("over", 0), scope, "after",
               padded("after", 64));
}

TEST_CASE("back pressure: the held extent bytes are reserved in the pool") {
    constexpr int COROS = SANITIZED ? 4 : 16;
    constexpr int BATCHES = SANITIZED ? 2 : 8;
    constexpr std::uint64_t QUOTA = 8 * EXTENT_BYTES;

    dftu_utils_test::ScopedTestDir dir("store_backpressure_budget");
    memory::PoolHandle budget_pool = child_pool("backpressure budget", 0);
    REQUIRE(static_cast<bool>(budget_pool));

    auto writer = make_pooled_writer(dir, budget_pool, QUOTA);

    const engine::NamespaceId space =
        require_ns(*writer, put_spec("budget", 0));
    const auto scope_of = [](int thread) {
        return scope_path(thread % SCOPES);
    };
    const auto key_of = [](int thread, int batch, std::size_t k) {
        return dstd::fmt<"t{}-b{}-k{}">(thread, batch, k);
    };
    const auto value_of = [](int thread, int batch, std::size_t k) {
        return dstd::fmt<"v{}-{}-{}">(thread, batch, k);
    };

    RowsByScope expected;
    for (int t = 0; t < COROS; ++t) {
        for (int b = 0; b < BATCHES; ++b) {
            for (std::size_t k = 0; k < RAW_KEYS; ++k) {
                expected[{scope_of(t), key_of(t, b, k)}] =
                    padded(value_of(t, b, k), RAW_VALUE_BYTES);
            }
        }
    }

    std::atomic<int> errors{0};
    std::atomic<int> charged_while_held{0};
    std::atomic<int> uncharged_while_held{0};
    auto body = [&](int t) -> coro::CoroTask<void> {
        for (int b = 0; b < BATCHES; ++b) {
            auto op = commit_retrying(
                *writer,
                raw_batch(
                    *writer, space, file_scope(scope_of(t)), RAW_KEYS,
                    RAW_VALUE_BYTES,
                    [&, t, b](std::size_t k) { return key_of(t, b, k); },
                    [&, t, b](std::size_t k) { return value_of(t, b, k); }),
                RETRY_ATTEMPTS);
            auto done = co_await op;
            if (!done.has_value()) errors.fetch_add(1);
            const engine::WriterExtentsCounters counters =
                engine::WriterTestHook::extents(*writer);
            if (counters.held == 0) continue;
            if (counters.reserved >= counters.held) {
                charged_while_held.fetch_add(1);
            } else {
                uncharged_while_held.fetch_add(1);
            }
        }
    };
    run_coros(COROS, body, "budget");
    CHECK(errors.load() == 0);
    CHECK(charged_while_held.load() > 0);
    CHECK(uncharged_while_held.load() == 0);

    const engine::WriterExtentsCounters held =
        engine::WriterTestHook::extents(*writer);
    CHECK(held.over_quota == 0);
    CHECK(held.peak_held <= held.quota);

    close_ok(*writer);

    const engine::WriterExtentsCounters after =
        engine::WriterTestHook::extents(*writer);
    CHECK(after.held == 0);
    CHECK(after.reserved == 0);

    auto snapshot = open_snapshot(dir.str());
    auto cursor = snapshot->scan_all(put_spec("budget", 0), {}, {});
    const RowsByScope got = index_rows(collect_scoped(cursor));
    CHECK(got.size() == expected.size());
    CHECK(got == expected);
}

TEST_CASE("back pressure: a pool that refuses every charge still completes") {
    constexpr int BATCHES = 4;
    constexpr std::uint64_t QUOTA = 8 * EXTENT_BYTES;
    // Every charge of a child pool is counted against the pool above it in
    // whole mebibytes (PoolAccess::settle), the smallest of them as one: a
    // three extent limit is below that, so it refuses every charge.
    constexpr std::size_t LIMIT_BYTES = 3 * EXTENT_BYTES;

    dftu_utils_test::ScopedTestDir dir("store_backpressure_refused");
    memory::PoolHandle budget_pool = child_pool("refused budget", LIMIT_BYTES);
    REQUIRE(static_cast<bool>(budget_pool));

    auto writer = make_pooled_writer(dir, budget_pool, QUOTA);

    const engine::NamespaceId space =
        require_ns(*writer, put_spec("refused", 0));
    const ScopeKey scope = file_scope(scope_path(0));
    const auto key_of = [](int batch, std::size_t k) {
        return dstd::fmt<"r{}-k{}">(batch, k);
    };
    const auto value_of = [](int batch, std::size_t k) {
        return dstd::fmt<"v{}-{}">(batch, k);
    };

    const RowsByScope expected =
        expected_batches(scope, BATCHES, key_of, value_of);
    commit_from_one_coroutine(*writer, space, scope, BATCHES, key_of, value_of,
                              "refused");

    const engine::WriterExtentsCounters counters =
        engine::WriterTestHook::extents(*writer);
    CHECK(counters.over_quota == BATCHES);
    CHECK(counters.busy > 0);
    CHECK(counters.reserved == 0);

    close_ok(*writer);
    CHECK(engine::WriterTestHook::extents(*writer).held == 0);

    auto snapshot = open_snapshot(dir.str());
    auto cursor = snapshot->scan_all(put_spec("refused", 0), {}, {});
    const RowsByScope got = index_rows(collect_scoped(cursor));
    CHECK(got.size() == expected.size());
    CHECK(got == expected);
}

TEST_CASE("back pressure: a latched extent error ends space() and commit") {
    dftu_utils_test::ScopedTestDir dir("store_backpressure_latched");
    auto writer = make_writer(dir, manual_options(8 * EXTENT_BYTES));

    const engine::NamespaceId space =
        require_ns(*writer, put_spec("latched", 0));
    const ScopeKey scope = file_scope(scope_path(0));

    const auto one = [&](dstd::StringView tag) {
        return raw_batch(
            *writer, space, scope, RAW_KEYS, RAW_VALUE_BYTES,
            [&tag](std::size_t k) { return dstd::fmt<"{}-k{}">(tag, k); },
            [&tag](std::size_t k) { return dstd::fmt<"{}-{}">(tag, k); });
    };

    REQUIRE(writer->commit(one("held")).has_value());
    const engine::WriterExtentsCounters before =
        engine::WriterTestHook::extents(*writer);
    CHECK(before.held > 0);

    store::engine::DataFileWriterTestHook::reopen_read_only(
        engine::WriterTestHook::file(*writer), dstd::String(writer->path()));

    auto flushed = store_runtime().submit(writer->flush());
    await_handle(flushed, WAIT_LIMIT);
    const auto flush_result = flushed.get();
    REQUIRE_FALSE(flush_result.has_value());
    CHECK(flush_result.error().is(dstd::Condition::Io));

    const engine::WriterExtentsCounters failed =
        engine::WriterTestHook::extents(*writer);
    CHECK(failed.held == 0);
    CHECK(failed.reservation == 0);

    auto refused = writer->commit(one("second"));
    REQUIRE_FALSE(refused.has_value());
    CHECK_FALSE(is_busy(refused.error()));
    CHECK(refused.error().is(dstd::Condition::Io));

    await_space(*writer);
    await_space(*writer);

    auto closed = store_runtime().submit(writer->close());
    await_handle(closed, WAIT_LIMIT);
    CHECK_FALSE(closed.get().has_value());
}

TEST_CASE(
    "back pressure: an extent write that fails ends a wait already parked") {
    dftu_utils_test::ScopedTestDir dir("store_backpressure_parked");
    auto writer = make_writer(dir, manual_options(8 * EXTENT_BYTES));

    const engine::NamespaceId space =
        require_ns(*writer, put_spec("parked", 0));
    const ScopeKey scope = file_scope(scope_path(0));

    REQUIRE(writer
                ->commit(raw_batch(
                    *writer, space, scope, RAW_KEYS, RAW_VALUE_BYTES,
                    [](std::size_t k) { return dstd::fmt<"k{}">(k); },
                    [](std::size_t k) { return dstd::fmt<"v{}">(k); }))
                .has_value());
    CHECK(engine::WriterTestHook::extents(*writer).held > 0);

    // space() seals the open extent and parks before its write fails. Nothing
    // else touches the writer, so only the failed write can end the wait.
    store::engine::DataFileWriterTestHook::reopen_read_only(
        engine::WriterTestHook::file(*writer), dstd::String(writer->path()));
    await_space(*writer);

    const engine::WriterExtentsCounters after =
        engine::WriterTestHook::extents(*writer);
    CHECK(after.held == 0);
    CHECK(after.reservation == 0);

    auto closed = store_runtime().submit(writer->close());
    await_handle(closed, WAIT_LIMIT);
    CHECK_FALSE(closed.get().has_value());
}

TEST_CASE("back pressure: a pool limit below the quota refuses some charges") {
    // 24 KiB segments in many namespaces stay in their open extents (two fit a
    // extent and nothing seals them), so the held bytes grow with nothing in
    // flight until the pool limit, not the quota, refuses a charge.
    constexpr std::size_t LIMIT_BYTES = std::size_t{1} << 20;
    constexpr int NAMESPACES = 40;
    constexpr int SEGMENTS_PER_NAMESPACE = 2;

    dftu_utils_test::ScopedTestDir dir("store_backpressure_limit");
    memory::PoolHandle budget_pool = child_pool("limit budget", LIMIT_BYTES);
    REQUIRE(static_cast<bool>(budget_pool));

    dstd::UniquePtr<engine::Writer> writer;
    {
        memory::detail::Scope pool_scope(*budget_pool.get());
        auto created =
            engine::Writer::create(dir.str(), *store_runtime().executor(),
                                   manual_options(16 * LIMIT_BYTES));
        REQUIRE(created.has_value());
        writer = std::move(*created);
    }

    dstd::Vector<engine::NamespaceId> spaces;
    for (int n = 0; n < NAMESPACES; ++n) {
        auto created = add_ns(*writer, put_spec(dstd::fmt<"limit-{}">(n), 0));
        spaces.push_back(*created);
    }
    const ScopeKey scope = file_scope(scope_path(0));
    const auto key_of = [](int n, int s, std::size_t k) {
        return dstd::fmt<"n{}-s{}-k{}">(n, s, k);
    };
    const auto make = [&](int n, int s) {
        return raw_batch(
            *writer, spaces[static_cast<std::size_t>(n)], scope, RAW_KEYS,
            RAW_VALUE_BYTES,
            [&, n, s](std::size_t k) { return key_of(n, s, k); },
            [&, n, s](std::size_t k) {
                return dstd::fmt<"{}-v">(key_of(n, s, k));
            });
    };

    int taken = 0;
    bool refused = false;
    for (int s = 0; s < SEGMENTS_PER_NAMESPACE && !refused; ++s) {
        for (int n = 0; n < NAMESPACES && !refused; ++n) {
            auto committed = writer->commit(make(n, s));
            if (committed.has_value()) {
                ++taken;
                continue;
            }
            REQUIRE(is_busy(committed.error()));
            refused = true;
        }
    }
    const engine::WriterExtentsCounters at_refusal =
        engine::WriterTestHook::extents(*writer);
    CHECK(refused);
    CHECK(taken > 0);
    CHECK(at_refusal.busy == 1);
    CHECK(at_refusal.over_quota == 0);
    CHECK(at_refusal.held <= LIMIT_BYTES);
    CHECK(at_refusal.reservation == at_refusal.held);

    std::atomic<int> errors{0};
    TaskHandle handle = store_runtime().submit(
        coro::with_scope([&](coro::Scope& runner) -> coro::CoroTask<void> {
            runner.spawn([&]() -> coro::CoroTask<void> {
                int index = 0;
                for (int s = 0; s < SEGMENTS_PER_NAMESPACE; ++s) {
                    for (int n = 0; n < NAMESPACES; ++n, ++index) {
                        if (index < taken) continue;
                        auto done = co_await commit_retrying(
                            *writer, make(n, s), RETRY_ATTEMPTS);
                        if (!done.has_value()) errors.fetch_add(1);
                    }
                }
            });
            co_return;
        }),
        "limit");
    await_handle(handle, TASK_LIMIT);
    CHECK(errors.load() == 0);

    close_ok(*writer);
    const engine::WriterExtentsCounters after =
        engine::WriterTestHook::extents(*writer);
    CHECK(after.held == 0);
    CHECK(after.over_released == 0);

    auto snapshot = open_snapshot(dir.str());
    for (int n = 0; n < NAMESPACES; ++n) {
        auto cursor =
            snapshot->scan_all(put_spec(dstd::fmt<"limit-{}">(n), 0), {}, {});
        CHECK(collect_scoped(cursor).size() ==
              SEGMENTS_PER_NAMESPACE * RAW_KEYS);
    }
}

TEST_CASE("back pressure: a Busy commit writes none of its big values") {
    dftu_utils_test::ScopedTestDir dir("store_backpressure_big");
    auto writer = make_writer(dir, manual_options(EXTENT_BYTES / 2));

    const engine::NamespaceId space = require_ns(*writer, put_spec("big", 0));
    const ScopeKey scope = file_scope(scope_path(0));

    // A 40 KiB segment is past the half-extent quota and stays in its open
    // extent: it is taken past the quota and holds bytes nothing writes yet.
    Batch fill = writer->batch(space, scope, 0);
    const dstd::String fill_value(40 * 1024, 'f');
    fill.put(view_of(dstd::String("fill")), view_of(fill_value));
    commit_ok(*writer, std::move(fill));
    CHECK(engine::WriterTestHook::extents(*writer).over_quota == 1);

    const dstd::String path = dstd::String(writer->path());
    const auto size_before = dstd::fs::file_size(path).value();
    Batch big = writer->batch(space, scope, 0);
    const dstd::String big_value(std::size_t{2} << 20, 'b');
    big.put(view_of(dstd::String("big")), view_of(big_value));
    auto busy = writer->commit(std::move(big));
    REQUIRE_FALSE(busy.has_value());
    CHECK(is_busy(busy.error()));
    // The big value goes to the file as the segment is sealed. A Busy commit
    // sealed nothing, so the file did not grow by it.
    CHECK(dstd::fs::file_size(path).value() < size_before + big_value.size());

    auto retried = store_runtime().submit(
        commit_retrying(*writer, std::move(big), RETRY_ATTEMPTS));
    await_handle(retried, WAIT_LIMIT);
    CHECK(retried.get().has_value());
    close_ok(*writer);

    auto snapshot = open_snapshot(dir.str());
    auto cursor = snapshot->scan_all(put_spec("big", 0), {}, {});
    const dstd::Vector<ScopedRow> rows = collect_scoped(cursor);
    REQUIRE(rows.size() == 2);
    CHECK(rows[0].key == "big");
    CHECK(rows[0].value == big_value);
}

TEST_CASE(
    "back pressure: an append between a waiter's seal and its park is sealed") {
    dftu_utils_test::ScopedTestDir dir("store_backpressure_announce");
    auto writer = make_writer(dir, manual_options(4 * EXTENT_BYTES));

    const engine::NamespaceId space =
        require_ns(*writer, put_spec("announce", 0));
    const ScopeKey scope = file_scope(scope_path(0));

    static engine::Writer* hooked = nullptr;
    static engine::NamespaceId hooked_space;
    static const ScopeKey* hooked_scope = nullptr;
    static bool appended = false;
    hooked = writer.get();
    hooked_space = space;
    hooked_scope = &scope;
    appended = false;

    // Nothing is held when space() seals, so its seal writes nothing. The hook
    // then commits a batch that stays in an open extent. Only the commit's own
    // seal, done because a wait is announced, writes it and wakes the waiter.
    engine::WriterTestHook::set_space_sealed([](engine::Writer& w) {
        if (&w != hooked || appended) return;
        Batch batch = w.batch(hooked_space, *hooked_scope, 0);
        const dstd::String value(RAW_VALUE_BYTES, 'a');
        batch.put(view_of(dstd::String("late")), view_of(value));
        appended = w.commit(std::move(batch)).has_value();
    });
    await_space(*writer);
    engine::WriterTestHook::set_space_sealed(nullptr);
    CHECK(appended);
    CHECK(engine::WriterTestHook::extents(*writer).held == 0);

    close_ok(*writer);
    auto snapshot = open_snapshot(dir.str());
    auto cursor = snapshot->scan_all(put_spec("announce", 0), {}, {});
    CHECK(collect_scoped(cursor).size() == 1);
}

TEST_CASE("back pressure keeps extents full under steady load") {
    // Many coroutines on one writer keep a waiter announced most of the time.
    // Sealing on every Busy or every announced wait writes extents that are
    // mostly empty. Sealing only when no write is in flight keeps them full.
    constexpr int COROS = SANITIZED ? 4 : 16;
    constexpr int ROUNDS = SANITIZED ? 10 : 40;
    dftu_utils_test::ScopedTestDir dir("store_backpressure_full_extents");
    auto writer = make_writer(dir, manual_options(4 * EXTENT_BYTES));
    const engine::NamespaceId space = require_ns(*writer, put_spec("full", 0));

    engine::io_fault::start_counting();
    std::atomic<int> errors{0};
    auto body = [&](int t) -> coro::CoroTask<void> {
        for (int r = 0; r < ROUNDS; ++r) {
            const ScopeKey scope_key = file_scope(scope_path(t));
            Batch batch = raw_batch(
                *writer, space, scope_key, RAW_KEYS, RAW_VALUE_BYTES,
                [t, r](std::size_t k) { return raw_key(t, r, k); },
                [t, r](std::size_t k) { return raw_value("f", t, r, k); });
            auto done = co_await commit_retrying(*writer, std::move(batch),
                                                 RETRY_ATTEMPTS);
            if (!done.has_value()) errors.fetch_add(1);
        }
    };
    run_coros(COROS, body, "full extents");
    close_ok(*writer);
    const engine::io_fault::Counts counts = engine::io_fault::stop_counting();
    CHECK(errors.load() == 0);

    const auto extent =
        static_cast<std::size_t>(engine::io_fault::WriteKind::Extent);
    const std::uint64_t extents = counts.writes[extent];
    const std::uint64_t bytes = counts.bytes[extent];
    const std::uint64_t busy = engine::WriterTestHook::extents(*writer).busy;
    INFO("extents " << extents << " bytes " << bytes << " busy " << busy);
    REQUIRE(extents > 0);
    if (!SANITIZED) CHECK(busy > 0);
    // Extents hold at least half an extent of raw segment bytes on average. The
    // stored extents are smaller, since they are compressed.
    auto reader = store::engine::DataFileReader::open(
        dstd::String(writer->path().data(), writer->path().size()));
    REQUIRE(reader.has_value());
    auto refs = reader->all_extent_refs();
    REQUIRE(refs.has_value());
    std::uint64_t raw = 0;
    std::uint64_t written = 0;
    for (const store::engine::IndexedExtentRef& indexed : *refs) {
        if (indexed.ref.segments.empty()) continue;
        ++written;
        for (const store::engine::ExtentSegment& segment :
             indexed.ref.segments) {
            raw += segment.length;
        }
    }
    REQUIRE(written > 0);
    CHECK(raw / written >= EXTENT_BYTES / 2);
}
