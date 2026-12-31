// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <child_process.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/fold.h>
#include <dftracer/utils/store/snapshot.h>
#include <dftracer/utils/store/writer.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <store/test_support.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <utility>

using namespace dftracer::utils;

namespace {

using namespace dftracer::utils::store;
using namespace dftracer::utils::store::test_support;

constexpr int CHILDREN = 8;
constexpr int CHILD_THREADS = 4;
constexpr int RAW_SCOPES = 20;
constexpr int FOLD_SCOPES = 20;
constexpr std::uint32_t EXTENT_BYTES = 16 * 1024;
/// One extent, so a commit whose segment would cross the extent is Busy and the
/// retry loop runs.
constexpr std::uint64_t EXTENT_QUOTA_BYTES = EXTENT_BYTES;
constexpr int RETRY_ATTEMPTS = 4000;
constexpr std::chrono::seconds CHILD_LIMIT{90};
constexpr int REAP_LIMIT_MS = 120000;
constexpr const char* ROOT_ENV = "DFTU_TEST_ROOT";
constexpr const char* NUMBERS_ENV = "DFTU_TEST_NUMBERS";
constexpr const char* ROUND_ENV = "DFTU_TEST_ROUND";
constexpr std::int64_t SHARED_BASE = 7;
constexpr std::int64_t ROUND_STEP = 100;
constexpr const char* SHARED_SCOPE = "/shared/dup.pfw";

#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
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

constexpr int RAW_BATCHES = SANITIZED ? 40 : 200;
constexpr int RAW_BATCHES_PER_SCOPE = RAW_BATCHES / RAW_SCOPES;
constexpr int FOLD_BATCHES_PER_SCOPE = SANITIZED ? 1 : 5;
constexpr int FOLD_KEYS = 2;
constexpr int DURABLE_BATCHES = SANITIZED ? 4 : 20;
constexpr int SHARED_BATCHES = SANITIZED ? 2 : 5;

dstd::String own_scope_path(int child, int file) {
    return dstd::fmt<"/p{}/f{}.pfw">(child, file);
}

dstd::String durable_scope_path(int child) {
    return dstd::fmt<"/p{}/durable.pfw">(child);
}

dstd::String raw_key(int child, int file, int n) {
    return dstd::fmt<"r{}-{}-{}">(child, file, n);
}

dstd::String raw_value(int child, int file, int n, int round) {
    return dstd::fmt<"raw-c{}-i{}-{}-g{}">(child, file, raw_key(child, file, n),
                                           round);
}

dstd::String fold_key(int child, int file, int k) {
    return dstd::fmt<"s{}-{}-{}">(child, file, k);
}

std::int64_t fold_unit(int child, int round) {
    return static_cast<std::int64_t>(child + 1) +
           static_cast<std::int64_t>(round - 1) * ROUND_STEP;
}

dstd::String shared_key(int batch) { return dstd::fmt<"dup-{}">(batch); }

std::int64_t shared_unit(int round) {
    return SHARED_BASE + static_cast<std::int64_t>(round - 1) * ROUND_STEP;
}

dstd::String durable_key(int child, int n) {
    return dstd::fmt<"d{}-{}">(child, n);
}

dstd::String durable_value(int child, int n, int round) {
    return dstd::fmt<"dur-c{}-{}-g{}">(child, n, round);
}

dstd::String row_id(dstd::StringView scope, dstd::StringView key) {
    dstd::String id(scope);
    id += '\x1f';
    id += key;
    return id;
}

dstd::String visible(dstd::StringView id) {
    dstd::String out(id);
    for (char& c : out) {
        if (c == '\x1f') c = '/';
    }
    return out;
}

using Expected = dstd::Map<dstd::String, dstd::String>;

struct ScanDump {
    std::size_t rows = 0;
    dstd::Map<dstd::String, std::size_t> counts;
    dstd::Map<dstd::String, dstd::String> values;

    void add(dstd::StringView id, dstd::StringView value) {
        ++rows;
        ++counts[dstd::String(id)];
        values[dstd::String(id)] = value;
    }

    bool exactly_once(const Expected& expected) const {
        if (rows != expected.size()) return false;
        if (counts.size() != expected.size()) return false;
        for (const auto& entry : expected) {
            const auto count = counts.find(entry.first);
            if (count == counts.end() || count->second != 1) return false;
            const auto value = values.find(entry.first);
            if (value == values.end() || value->second != entry.second) {
                return false;
            }
        }
        return true;
    }

    dstd::String report(const Expected& expected) const {
        dstd::String out = dstd::fmt<"rows {} keys {} expected {}\n">(
            rows, counts.size(), expected.size());
        std::size_t shown = 0;
        for (const auto& entry : counts) {
            if (entry.second != 1 && shown++ < 20) {
                out += dstd::fmt<"duplicate x{}: {}\n">(entry.second,
                                                        visible(entry.first));
            }
        }
        for (const auto& entry : expected) {
            const auto count = counts.find(entry.first);
            if (count == counts.end()) {
                if (shown++ < 40) {
                    out += dstd::fmt<"missing: {}\n">(visible(entry.first));
                }
                continue;
            }
            const auto value = values.find(entry.first);
            if (value != values.end() && value->second != entry.second &&
                shown++ < 40) {
                out += dstd::fmt<"value: {}\n">(visible(entry.first));
            }
        }
        for (const auto& entry : counts) {
            if (expected.find(entry.first) == expected.end() && shown++ < 60) {
                out += dstd::fmt<"extra: {}\n">(visible(entry.first));
            }
        }
        return out;
    }
};

ScanDump dump_namespace(const engine::Snapshot& snapshot,
                        const NamespaceSpec& spec) {
    ScanDump dump;
    engine::ScanCursor cursor = snapshot.scan_all(spec, {}, {});
    while (!cursor.at_end()) {
        auto value = cursor.value();
        REQUIRE(value.has_value());
        dump.add(
            row_id(dstd::String(cursor.scope().paths[0]), to_std(cursor.key())),
            to_std(*value));
        cursor.next();
    }
    return dump;
}

Expected expected_raw(int round) {
    Expected out;
    for (int child = 0; child < CHILDREN; ++child) {
        for (int file = 0; file < RAW_SCOPES; ++file) {
            const dstd::String scope = own_scope_path(child, file);
            for (int n = 0; n < RAW_BATCHES_PER_SCOPE; ++n) {
                out[row_id(scope, raw_key(child, file, n))] =
                    raw_value(child, file, n, round);
            }
        }
    }
    return out;
}

Expected expected_fold(int round) {
    Expected out;
    for (int child = 0; child < CHILDREN; ++child) {
        const dstd::String sum =
            i64_bytes(fold_unit(child, round) * FOLD_BATCHES_PER_SCOPE);
        for (int file = 0; file < FOLD_SCOPES; ++file) {
            const dstd::String scope = own_scope_path(child, file);
            for (int k = 0; k < FOLD_KEYS; ++k) {
                out[row_id(scope, fold_key(child, file, k))] = sum;
            }
        }
    }
    const dstd::String shared = i64_bytes(shared_unit(round));
    for (int batch = 0; batch < SHARED_BATCHES; ++batch) {
        out[row_id(SHARED_SCOPE, shared_key(batch))] = shared;
    }
    return out;
}

Expected expected_durable(int round) {
    Expected out;
    for (int child = 0; child < CHILDREN; ++child) {
        const dstd::String scope = durable_scope_path(child);
        for (int n = 0; n < DURABLE_BATCHES; ++n) {
            out[row_id(scope, durable_key(child, n))] =
                durable_value(child, n, round);
        }
    }
    return out;
}

std::size_t count_data_files(dstd::PathView root) {
    std::size_t count = 0;
    for (const auto& e : dftu_utils_test::list_dir(root)) {
        const dstd::String name(e.path.view().filename());
        if (name.size() > 4 && name.ends_with(".dfs")) {
            ++count;
        }
    }
    return count;
}

dstd::String skipped_report(const engine::Snapshot& snapshot) {
    dstd::String out;
    for (const engine::SkippedFile& file : snapshot.skipped()) {
        out += dstd::fmt<"skipped {}: {}\n">(file.name, file.error.message());
    }
    return out;
}

void check_shared_scope(const engine::Snapshot& snapshot,
                        const NamespaceSpec& sum, int round) {
    engine::ScanCursor cursor =
        snapshot.scan(sum, file_scope(SHARED_SCOPE), {});
    dstd::Map<dstd::String, dstd::String> rows;
    dstd::String duplicate;
    while (!cursor.at_end()) {
        auto value = cursor.value();
        REQUIRE(value.has_value());
        const dstd::String key = to_std(cursor.key());
        if (!rows.emplace(key, to_std(*value)).second) duplicate = key;
        cursor.next();
    }
    const dstd::String expected = i64_bytes(shared_unit(round));
    CHECK_MESSAGE(duplicate.empty(),
                  "the shared scope returned key " << duplicate << " twice");
    CHECK(rows.size() == static_cast<std::size_t>(SHARED_BATCHES));
    for (int batch = 0; batch < SHARED_BATCHES; ++batch) {
        const auto at = rows.find(shared_key(batch));
        REQUIRE(at != rows.end());
        CHECK_MESSAGE(at->second == expected, "shared key "
                                                  << shared_key(batch)
                                                  << " is not one copy's sum");
    }
}

void check_states(const engine::Snapshot& snapshot, const NamespaceSpec& raw,
                  const NamespaceSpec& sum, const NamespaceSpec& durable) {
    for (int child = 0; child < CHILDREN; ++child) {
        for (int file = 0; file < RAW_SCOPES; ++file) {
            const ScopeKey scope = file_scope(own_scope_path(child, file));
            CHECK(snapshot.state(raw, scope) == ScopeState::Ready);
            CHECK(snapshot.state(sum, scope) == ScopeState::Ready);
        }
        const ScopeKey own = file_scope(durable_scope_path(child));
        CHECK(snapshot.state(durable, own) == ScopeState::Ready);
    }
    CHECK(snapshot.state(sum, file_scope(SHARED_SCOPE)) == ScopeState::Ready);
}

/// Checks that the namespace @p spec of @p snapshot holds each row of
/// @p expected once.
void check_exactly_once(const engine::Snapshot& snapshot,
                        const NamespaceSpec& spec, dstd::StringView label,
                        const Expected& expected, int round) {
    const ScanDump dump = dump_namespace(snapshot, spec);
    CHECK_MESSAGE(dump.exactly_once(expected),
                  dstd::String(label) << " round " << round << ":\n"
                                      << dump.report(expected));
}

void check_root(dstd::PathView root, int round) {
    auto opened = open_snapshot(root);
    const engine::Snapshot& snapshot = *opened;

    CHECK_MESSAGE(snapshot.skipped().size() == 0, skipped_report(snapshot));
    CHECK(count_data_files(root) == static_cast<std::size_t>(CHILDREN * round));

    const NamespaceSpec raw = put_spec("proc.raw");
    const NamespaceSpec sum = fold_spec("proc.sum", FoldKind::SumI64);
    const NamespaceSpec durable = durable_spec("proc.durable");

    check_exactly_once(snapshot, raw, "proc.raw", expected_raw(round), round);
    check_exactly_once(snapshot, sum, "proc.sum", expected_fold(round), round);
    check_exactly_once(snapshot, durable, "proc.durable",
                       expected_durable(round), round);

    check_shared_scope(snapshot, sum, round);
    check_states(snapshot, raw, sum, durable);
}

struct Namespaces {
    engine::NamespaceId raw;
    engine::NamespaceId sum;
    engine::NamespaceId durable;
};

/// What a failing workload says.
struct ChildFailure {
    dstd::String message;
};

/// Commits @p entries, retrying while the writer is busy. When that fails,
/// notes "<what>: <error>" in @p failure and gives false.
coro::CoroTask<bool> commit_noted(engine::Writer& writer, Batch entries,
                                  dstd::String what, ChildFailure& failure) {
    auto committing =
        commit_retrying(writer, std::move(entries), RETRY_ATTEMPTS);
    auto committed = co_await std::move(committing);
    if (committed.has_value()) co_return true;
    failure.message = dstd::fmt<"{}: {}">(what, committed.error().message());
    co_return false;
}

coro::CoroTask<int> run_workload(engine::Writer& writer, const Namespaces& ids,
                                 int child, int round, ChildFailure& failure) {
    for (int batch = 0; batch < RAW_BATCHES; ++batch) {
        const int file = batch % RAW_SCOPES;
        const int n = batch / RAW_SCOPES;
        const dstd::String key = raw_key(child, file, n);
        const dstd::String value = raw_value(child, file, n, round);
        Batch entries =
            writer.batch(ids.raw, file_scope(own_scope_path(child, file)), 0);
        entries.put(view_of(key), view_of(value));
        auto commit = commit_noted(writer, std::move(entries),
                                   dstd::fmt<"raw {}">(key), failure);
        const bool committed = co_await std::move(commit);
        if (!committed) co_return 1;
    }

    for (int batch = 0; batch < FOLD_SCOPES * FOLD_BATCHES_PER_SCOPE; ++batch) {
        const int file = batch % FOLD_SCOPES;
        const dstd::String value = i64_bytes(fold_unit(child, round));
        Batch entries =
            writer.batch(ids.sum, file_scope(own_scope_path(child, file)), 0);
        for (int k = 0; k < FOLD_KEYS; ++k) {
            const dstd::String key = fold_key(child, file, k);
            entries.fold(view_of(key), view_of(value));
        }
        auto commit = commit_noted(writer, std::move(entries),
                                   dstd::fmt<"sum scope {}">(file), failure);
        const bool committed = co_await std::move(commit);
        if (!committed) co_return 1;
    }

    for (int batch = 0; batch < SHARED_BATCHES; ++batch) {
        const dstd::String key = shared_key(batch);
        const dstd::String value = i64_bytes(shared_unit(round));
        Batch entries = writer.batch(ids.sum, file_scope(SHARED_SCOPE), 0);
        entries.fold(view_of(key), view_of(value));
        auto commit = commit_noted(writer, std::move(entries),
                                   dstd::fmt<"shared {}">(key), failure);
        const bool committed = co_await std::move(commit);
        if (!committed) co_return 1;
    }

    for (int batch = 0; batch < DURABLE_BATCHES; ++batch) {
        const dstd::String key = durable_key(child, batch);
        const dstd::String value = durable_value(child, batch, round);
        Batch entries =
            writer.batch(ids.durable, file_scope(durable_scope_path(child)), 0);
        entries.put(view_of(key), view_of(value));
        auto commit = commit_noted(writer, std::move(entries),
                                   dstd::fmt<"durable {}">(key), failure);
        const bool committed = co_await std::move(commit);
        if (!committed) co_return 1;
        if (batch == DURABLE_BATCHES / 2 - 1) {
            auto flushed = co_await writer.flush();
            if (!flushed.has_value()) {
                failure.message =
                    dstd::fmt<"durable flush: {}">(flushed.error().message());
                co_return 1;
            }
        }
    }

    co_return 0;
}

void run_round(dstd::PathView root, int round) {
    const dftu_utils_test::ScopedTestDir numbers("store_processes_numbers");
    const dftu_utils_test::ScopedEnv in_root(ROOT_ENV, dstd::Path(root));
    const dftu_utils_test::ScopedEnv in_numbers(NUMBERS_ENV, numbers.path());
    const dftu_utils_test::ScopedEnv in_round(ROUND_ENV,
                                              dstd::to_string(round));
    dftu_utils_test::ChildProcesses("child: one writer of eight", CHILDREN,
                                    REAP_LIMIT_MS)
        .join();
}

void copy_files(dstd::PathView from, dstd::PathView to) {
    for (const auto& entry : dftu_utils_test::list_dir(from)) {
        if (!(entry.kind == dstd::fs::FileKind::File)) continue;
        REQUIRE(dstd::fs::copy_file(entry.path,
                                    to / entry.path.view().filename(),
                                    dstd::fs::CopyMode::Overwrite)
                    .has_value());
    }
}

}  // namespace

TEST_CASE("child: one writer of eight" * doctest::skip()) {
    fresh_process::announce();
    const dstd::PathView root(
        common::Env::get<dstd::StringView>(ROOT_ENV).value());
    const dstd::PathView numbers(
        common::Env::get<dstd::StringView>(NUMBERS_ENV).value());
    const int round = common::Env::get<int>(ROUND_ENV).value();

    // The runtime is built before the wait, so that the create after it is the
    // first store call this process makes.
    Runtime runtime(CHILD_THREADS);
    const int child = dftu_utils_test::take_number(numbers);
    REQUIRE(
        dftu_utils_test::wait_for_number(numbers, CHILDREN - 1, CHILD_LIMIT));

    engine::WriterOptions options;
    options.extent_size = EXTENT_BYTES;
    options.extent_quota_bytes = EXTENT_QUOTA_BYTES;
    options.commit_bytes = std::uint64_t{1} << 20;
    options.commit_interval = std::chrono::milliseconds{20};
    options.host = dstd::String("proc");
    options.label = dstd::String(dstd::fmt<"round{}">(round));

    auto created = engine::Writer::create(root, *runtime.executor(), options);
    REQUIRE_MESSAGE(created.has_value(), created.error().message());
    dstd::UniquePtr<engine::Writer> writer = std::move(*created);

    auto raw = writer->add_namespace(put_spec("proc.raw"));
    REQUIRE(raw.has_value());
    auto sum = writer->add_namespace(fold_spec("proc.sum", FoldKind::SumI64));
    REQUIRE(sum.has_value());
    auto durable = writer->add_namespace(durable_spec("proc.durable"));
    REQUIRE(durable.has_value());
    const Namespaces ids{*raw, *sum, *durable};

    ChildFailure failure;
    TypedTaskHandle<int> workload =
        runtime.submit(run_workload(*writer, ids, child, round, failure));
    REQUIRE(workload.future.wait_for(CHILD_LIMIT) == std::future_status::ready);
    REQUIRE_MESSAGE(dftu_utils_test::ok(workload.get()) == 0, failure.message);

    TypedTaskHandle<dstd::Expected<void, dstd::Error>> closing =
        runtime.submit(writer->close());
    REQUIRE(closing.future.wait_for(CHILD_LIMIT) == std::future_status::ready);
    const auto closed = closing.get();
    REQUIRE_MESSAGE(closed.has_value(), closed.error().message());
}

TEST_CASE("processes: eight writers on one root read back once") {
    dftu_utils_test::ScopedTestDir dir("store_processes_root");
    dftu_utils_test::ScopedTestDir first("store_processes_round_one");

    // Data files never change once closed, so a copy taken after round one is
    // the root as round one left it.
    run_round(dir.path(), 1);
    copy_files(dir.path(), first.path());
    run_round(dir.path(), 2);

    check_root(first.path(), 1);
    check_root(dir.path(), 2);
}

TEST_CASE("processes: the exactly-once check rejects a duplicate row") {
    const dstd::String id = row_id("/p0/f0.pfw", "k");
    ScanDump dump;
    dump.add(id, "v");
    const Expected expected{{id, "v"}};
    CHECK(dump.exactly_once(expected));

    dump.add(id, "v");
    CHECK_FALSE(dump.exactly_once(expected));
}
