// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/partitions.h>
#include <budget_guard.h>
#include <dataframe/cap_guard.h>
#include <dataframe/heap_room.h>
#include <dftracer/utils/artifact/list_change.h>
#include <dftracer/utils/artifact/table_source.h>
#include <dftracer/utils/artifact/table_writer.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/memory/pool.h>
#include <scoped_env.h>

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <utility>

// Errors in a scan and what it holds, and the memory of writers and readers.
using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::File;
using artifact::TableOptions;
using artifact::Writer;
using artifact::detail::ScanStep;

namespace {

constexpr std::int64_t PART_ROWS = 16384;

/// The rows whose column `column` has `value`.
dataframe::LazyFrame rows_with(const dataframe::LazyFrame& plan, int column,
                               std::int64_t value) {
    return plan.filter(expr_cmp(dataframe::CmpOp::Eq,
                                dataframe::expr_col(column),
                                dataframe::i64(value)));
}

Series fixed_bytes(std::int32_t width, std::int64_t rows, bool is_null) {
    Random random(3);
    return make_frame(random,
                      {dataframe::scalar(TypeId::FixedSizeBinary)
                           .set_fixed_size(width)},
                      rows, is_null ? 100 : 0, Shape::Few)
        .columns[0]
        .share();
}

DataType list_type(TypeId id, dstd::Vector<Field> fields) {
    DataType type;
    type.id = id;
    type.fields = std::move(fields);
    return type;
}

/// Until its end, a scan on `runtime`, which needs two threads for that, opens
/// the partition `late` only when it got `count` things of the partition
/// `early`.
class ArrivalOrder {
   public:
    ArrivalOrder(Runtime& runtime, std::size_t late, std::size_t early,
                 int count)
        : runtime_(runtime),
          hook_(
              [this, late, early, count](ScanStep step, std::size_t partition) {
                  std::unique_lock lock(mutex_);
                  if (step == ScanStep::Arrive && partition == early) {
                      ++arrived_;
                      wakes_.notify_all();
                  } else if (step == ScanStep::Open && partition == late) {
                      CHECK(wakes_.wait_for(lock, std::chrono::seconds(20),
                                            [&] { return arrived_ >= count; }));
                  }
              }) {
        artifact::detail::watch_scans_for_test(&hook_);
    }
    ArrivalOrder(const ArrivalOrder&) = delete;
    ArrivalOrder& operator=(const ArrivalOrder&) = delete;
    ~ArrivalOrder() {
        // A task of a scan that has ended can still be in the hook, which is a
        // blocking call.
        auto* workers = static_cast<ThreadPoolExecutor*>(runtime_.executor());
        while (workers->quiesce())
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        artifact::detail::watch_scans_for_test(nullptr);
    }

   private:
    Runtime& runtime_;
    std::mutex mutex_;
    std::condition_variable wakes_;
    int arrived_ = 0;
    dstd::Function<void(ScanStep, std::size_t)> hook_;
};

/// `count` columns with long names.
DataFrame wide_frame(int count) {
    DataFrame out;
    for (int c = 0; c < count; ++c) {
        out.names.push_back(dstd::SharedString(dstd::fmt<"{:064}">(c)));
        out.columns.push_back(Series::flat_i64(nullptr, 0));
    }
    return out;
}

}  // namespace

TEST_CASE("an error of a later partition waits for its turn") {
    ScopedTestDir dir("artifact_scan_partition_error");
    const dstd::Path path = dir.file("a.dfa");
    for (const std::uint64_t n : {0, 1, 2})
        require_ok(save_part(path, rows_of(n, n == 0 ? SMALL : LARGE), n),
                   "save");
    const auto files = part_files(dir);
    REQUIRE(files.size() == 2);
    for (const dstd::String& name : files)
        require_ok(dstd::fs::remove(dir.file("a.dfa.parts") / name), "remove");
    const auto plan = plan_of(path, "t");
    REQUIRE(plan.has_value());
    dstd::Optional<Runtime> runtime;
    {
        // The variable would win over the two threads.
        const dftu_utils_test::ScopedEnv threads("DFTRACER_UTILS_THREADS");
        runtime.emplace(2);
    }
    const auto check = [&](const dataframe::LazyFrame& scan, std::size_t late,
                           std::size_t early, int count) {
        dstd::Optional<ArrivalOrder> order;
        order.emplace(*runtime, late, early, count);
        const auto got =
            runtime->block_on(rows_with(scan, 1, 5).head(1).collect());
        require_ok(got, "head");
        CHECK(same_frame(*got, rows_of(0).slice(5, 1)));
        order.reset();
        order.emplace(*runtime, late, early, count);
        check_error(runtime->block_on(scan.collect()),
                    dstd::Condition::NotFound, "partition 1 ");
    };
    SUBCASE("the error comes first") {
        // The partition 0 opens when the scan has the error.
        check(*plan, 0, 1, 1);
    }
    SUBCASE("the rows come first") {
        // The scan gets the partition 0 when it is open, and then its rows.
        check(*plan, 1, 0, 2);
    }
    SUBCASE("one partition opens at a time") {
        check(plan->memory_budget(1), 0, 0, 0);
    }
}

TEST_CASE("an error of a later part waits for its turn") {
    ScopedTestDir dir("artifact_scan_part_error");
    const dstd::Path path = dir.file("a.dfa");
    // Numbers that do not pack, so the parts have 128 KiB each.
    const DataFrame frame = rows_of(9, LARGE).slice(0, 3 * PART_ROWS);
    save(path, "t", frame);
    const auto plan = plan_of(path, "t");
    REQUIRE(plan.has_value());
    const std::uint64_t second =
        artifact::detail::FIRST_SESSION + PART_ROWS * 8;
    SUBCASE("the second part is damaged") {
        Bytes all = read_bytes(path);
        for (std::size_t i = 0; i < 64; ++i) all[second + 4096 + i] ^= 0x5a;
        write_bytes(path, all);
    }
    SUBCASE("the file ends in the second part") {
        require_ok(dstd::fs::resize_file(path, second + 4096), "resize_file");
    }
    const std::int64_t value =
        frame.columns[1].materialize().data<std::int64_t>()[7];
    for (int i = 0; i < 20; ++i) {
        const auto got = collect(rows_with(*plan, 1, value).head(1));
        require_ok(got, "head");
        CHECK(same_frame(*got, frame.slice(7, 1)));
    }
    CHECK(!collect(*plan).has_value());
}

TEST_CASE("a scan opens partitions as far as its budget goes") {
    ScopedTestDir dir("artifact_scan_budget");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path single = dir.file("b.dfa");
    dstd::Vector<DataFrame> all;
    {
        Writer writer = open_writer(path);
        for (std::uint64_t n = 0; n < 12; ++n) {
            all.push_back(rows_of(n, n % 4 == 1 ? LARGE : SMALL));
            require_ok(writer.add_table("t", all.back(), {.partition = n}),
                       "add_table");
        }
        require_ok(writer.commit(), "commit");
    }
    const auto peak_of = [](const dataframe::LazyFrame& plan,
                            const DataFrame& want) {
        artifact::detail::reset_scan_bytes_for_test();
        CHECK(same_frame(*collect(plan), want));
        return artifact::detail::peak_scan_bytes_for_test();
    };
    require_ok(save_part(single, all[1], 0), "save");
    const std::uint64_t least =
        peak_of(plan_of(single, "t")->memory_budget(1), all[1]);
    const auto plan = plan_of(path, "t");
    CHECK(peak_of(plan->memory_budget(1), joined(all)) <= least + least / 10);
    CHECK(artifact::detail::peak_open_partitions_for_test() == 1);
    CHECK(peak_of(plan->memory_budget(std::uint64_t{64} << 20), joined(all)) <=
          std::uint64_t{64} << 20);
    CHECK(artifact::detail::peak_open_partitions_for_test() > 1);
    CHECK(artifact::detail::peak_open_partitions_for_test() <= 8);
}

TEST_CASE("a column of nulls costs what the type of the table takes") {
    ScopedTestDir dir("artifact_scan_null_cost");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::int32_t WIDTH = 1000;
    constexpr std::int64_t ROWS = 10'000;
    const DataFrame values = one("c", fixed_bytes(WIDTH, 2, false));
    require_ok(save_part(path, values, 0), "save");
    require_ok(save_part(path, one("c", nulls_of(flat_types()[4], ROWS)), 1),
               "save");
    artifact::detail::reset_scan_bytes_for_test();
    const auto got = load(path, "t");
    require_ok(got, "load");
    CHECK(same_frame(*got,
                     joined(values, one("c", fixed_bytes(WIDTH, ROWS, true)))));
    CHECK(artifact::detail::peak_scan_bytes_for_test() >=
          static_cast<std::uint64_t>(WIDTH) * ROWS);
}

TEST_CASE("a column of nulls gets a nested type of the table") {
    const DataType number = flat_types()[4];
    const DataType text = flat_types()[12];
    DataType fixed = list_type(TypeId::FixedSizeList, {{"", text, true}});
    fixed.set_fixed_size(3);
    const DataType entry = list_type(
        TypeId::Struct, {{"key", text, true}, {"value", number, true}});
    const DataType types[] = {
        list_type(TypeId::List, {{"", text, true}}),
        list_type(TypeId::LargeList, {{"", fixed, true}}),
        list_type(TypeId::Struct, {{"a", number, true}, {"b", fixed, true}}),
        list_type(TypeId::Struct, {}),
        list_type(TypeId::Map, {{"", entry, true}}),
        fixed,
        list_type(TypeId::FixedSizeList, {{"", fixed, true}}).set_fixed_size(2),
        list_type(TypeId::FixedSizeList, {{"", number, true}})
            .set_fixed_size(0),
        dataframe::scalar(TypeId::Bool)};
    for (std::size_t t = 0; t < std::size(types); ++t) {
        CAPTURE(t);
        ScopedTestDir dir("artifact_scan_null_nested");
        const dstd::Path path = dir.file("a.dfa");
        Random random(t);
        const DataFrame values =
            one("c", make_frame(random, {types[t]}, 20, 10, Shape::Mixed)
                         .columns[0]
                         .share());
        const bool is_null_first = t % 2 == 1;
        const DataType other = t + 1 == std::size(types) ? text : number;
        const DataFrame nulls = one("c", nulls_of(other, 9));
        require_ok(save_part(path, is_null_first ? nulls : values, 0), "save");
        require_ok(save_part(path, is_null_first ? values : nulls, 1), "save");
        const DataFrame want = one("c", nulls_of(types[t], 9));
        const auto got = load(path, "t");
        require_ok(got, "load");
        CHECK(got->columns[0].data_type() == values.columns[0].data_type());
        CHECK(same_frame(
            *got, is_null_first ? joined(want, values) : joined(values, want)));
    }
}

TEST_CASE("a column of nulls that is too large is an error") {
    ScopedTestDir dir("artifact_scan_null_hostile");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::uint64_t ROWS = 100'000'000;
    artifact::detail::DirectoryBuilder directory;
    directory.add_node({"c", flat_types()[4], true}, false);
    directory.parts.push_back(ROWS);
    artifact::detail::PieceRecord nulls;
    nulls.values = nulls.nulls = ROWS;
    directory.pieces.push_back(nulls);
    const Bytes item = directory.encode();
    const auto extent = artifact::detail::extent_of(
        {dstd::ByteView(item), artifact::detail::Codec::None}, 0, item.size());
    const auto loads = [&](dstd::StringView schema) {
        write_bytes(
            path,
            file_of(
                item,
                dstd::fmt<
                    R"({"requires":["partitions"],"id":"00000000000000aa","items":[{"name":"t","kind":"table","kind_version":1,"rows":{},"schema":[{}],"partitions":[{"number":0,"rows":{},"offset":32768,"size":{},"directory":{"offset":0,"stored":{},"decoded":{},"codec":0,"crc":{}}}]}]})">(
                    ROWS, schema, ROWS, item.size(), item.size(), item.size(),
                    extent.crc)));
        return load(path, "t");
    };
    for (
        const dstd::StringView schema :
        {// FixedSizeBinary(1 MiB).
         dstd::StringView(R"({"name":"c","type":21,"size":1048576})"),
         // FixedSizeList(2^31 - 1) in itself, of int64.
         dstd::StringView(
             R"({"name":"c","type":28,"size":2147483647,"children":1},{"name":"","type":28,"size":2147483647,"children":1},{"name":"","type":5})")}) {
        CAPTURE(schema);
        const auto got = loads(schema);
        REQUIRE(!got.has_value());
        INFO(got.error().message());
        const bool is_refused = got.error().is(dstd::Condition::OutOfMemory) ||
                                got.error().is(dstd::Condition::Parse);
        CHECK(is_refused);
    }
}

TEST_CASE("an open follows a symlink once") {
    ScopedTestDir dir("artifact_scan_symlink");
    const dstd::Path link = dir.file("link.dfa");
    for (const char* folder : {"one", "two"}) {
        require_ok(dstd::fs::create_directory(dir.file(folder)), "create");
        require_ok(save_part(dir.file(folder) / "a.dfa",
                             rows_of(folder[0] == 'o' ? 1 : 2, LARGE), 0),
                   "save");
    }
    const auto point_to = [&](dstd::StringView folder) {
        return dftu_utils_test::has_symlink(dstd::Path(folder) / "a.dfa", link);
    };
    if (!point_to("one")) return;
    dstd::Function<void()> change = [&] {
        require_ok(dstd::fs::remove(link), "remove");
        REQUIRE(point_to("two"));
    };
    artifact::detail::call_before_read(&change);
    const auto file = File::open(link);
    artifact::detail::call_before_read(nullptr);
    require_ok(file, "open");
    const auto got = collect(*file->table("t"));
    require_ok(got, "collect");
    CHECK(same_frame(*got, rows_of(1, LARGE)));
    CHECK(same_frame(*load(link, "t"), rows_of(2, LARGE)));
}

TEST_CASE("a short budget writes the value filters early") {
    ScopedTestDir dir("artifact_scan_filters");
    constexpr std::int64_t ROWS = 12 * PART_ROWS;
    dstd::Vector<dstd::String> texts;
    dstd::Vector<std::int64_t> numbers;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        const std::uint64_t value =
            dstd::hash::splitmix64(static_cast<std::uint64_t>(i));
        texts.push_back(dstd::fmt<"{:016x}">(value));
        numbers.push_back(static_cast<std::int64_t>(value));
    }
    bool is_text = false;
    SUBCASE("of a text") { is_text = true; }
    SUBCASE("of a number, which has bounds too") {}
    const DataFrame frame =
        one("s", is_text ? texts_column(texts) : numbers_column(numbers));
    const auto groups_of = [&](const dstd::Path& path) {
        save(path, "t", frame);
        const auto state = state_of(path);
        const auto& entry = state.list.entries[0];
        const Bytes all = read_bytes(path);
        const auto size = static_cast<std::size_t>(entry.content->decoded);
        auto bytes = artifact::detail::room_for(size, "");
        require_ok(bytes, "room_for");
        require_ok(artifact::detail::unpack(
                       *entry.content,
                       {all.data() + entry.offset + entry.content->offset,
                        static_cast<std::size_t>(entry.content->stored)},
                       {dataframe::writable(*bytes), size}, "directory"),
                   "unpack");
        const auto directory = artifact::detail::Directory::parse(
            std::move(*bytes), size, entry.item.size);
        require_ok(directory, "parse");
        std::uint64_t parts = 0;
        const auto groups = directory->filter_groups();
        require_ok(groups, "filter_groups");
        for (const auto& g : *groups) parts += g.part_count;
        return dstd::Pair<std::size_t, std::uint64_t>(groups->size(), parts);
    };
    const dstd::Path small = dir.file("small.dfa");
    CHECK(groups_of(dir.file("large.dfa")) ==
          dstd::Pair<std::size_t, std::uint64_t>(1, 12));
    {
        const dftu_utils_test::BudgetGuard guard(std::size_t{1} << 20);
        const auto [groups, parts] = groups_of(small);
        MESSAGE(groups, " groups of ", parts, " parts");
        CHECK(groups > 3);
        // The first two parts can look separate.
        CHECK(parts >= 10);
    }
    for (const std::int64_t row : {std::int64_t{0}, 5 * PART_ROWS, ROWS - 1}) {
        const auto at = static_cast<std::size_t>(row);
        const auto got = collect(
            plan_of(small, "t", true)
                ->filter(expr_cmp(dataframe::CmpOp::Eq, dataframe::expr_col(0),
                                  is_text ? dataframe::str(texts[at])
                                          : dataframe::i64(numbers[at]))));
        require_ok(got, "collect");
        CHECK(same_frame(*got, frame.slice(row, 1)));
    }
}

TEST_CASE("the size of a list counts all its texts") {
    using namespace artifact::detail;
    const dstd::String large =
        dstd::fmt<R"(,"x":"{}")">(dstd::String(10'000, 'x'));
    ItemList list;
    list.id = 5;
    list.entries.emplace_back();
    Entry& entry = list.entries.back();
    entry.item.meta = entry.item.source = "{}";
    entry.item.name = entry.item.kind_name = "table";
    const auto check = [&](dstd::StringView what, auto change) {
        CAPTURE(what);
        const ItemList before = list;
        change();
        CHECK(item_list_size(list) >= item_list_text(list).size());
        CHECK(item_list_size(list) < 2 * item_list_text(list).size() + 4000);
        list = before;
    };
    check("engine", [&] { entry.item.engine = dstd::String(9000, '\x01'); });
    check("kind", [&] { entry.item.kind_name = dstd::String(9000, '\x01'); });
    check("directory", [&] {
        entry.item.kind = artifact::Kind::Table;
        entry.content.emplace();
        entry.directory_unknown = large;
    });
    check("dropped", [&] {
        for (int i = 0; i < 9; ++i) {
            list.dropped.emplace_back();
            list.dropped.back().unknown = large;
            list.dropped.back().file = dstd::String(300, '\x01');
        }
    });
    entry.item.kind = artifact::Kind::Table;
    entry.table.emplace();
    check("partition", [&] {
        entry.table->partitions.resize(9);
        for (Partition& p : entry.table->partitions) p.unknown = large;
    });
    check("directory of a partition", [&] {
        entry.table->partitions.resize(9);
        for (Partition& p : entry.table->partitions)
            p.directory_unknown = large;
    });
    check("numbers of a partition", [&] {
        entry.table->partitions.resize(900);
        for (Partition& p : entry.table->partitions) {
            p.number = p.rows = p.size = p.offset = UINT64_MAX;
            p.directory = {UINT64_MAX, UINT64_MAX, UINT64_MAX, UINT32_MAX,
                           UINT32_MAX};
        }
    });
    check("column", [&] {
        entry.table->schema.resize(9);
        for (ListNode& n : entry.table->schema)
            n.name = dstd::String(900, '\x01');
    });
    check("zone", [&] {
        entry.table->schema.resize(9);
        for (ListNode& n : entry.table->schema)
            n.zone = dstd::String(900, '\x01');
    });
}

TEST_CASE("an open file and a plan count their lists as memory") {
    using namespace artifact::detail;
    ScopedTestDir dir("artifact_scan_list_room");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::uint64_t COUNT = 5000;
    ItemList list;
    list.entries.emplace_back();
    Entry& entry = list.entries.back();
    entry.item.name = "t";
    entry.item.kind_name = "table";
    entry.item.meta = entry.item.source = "{}";
    entry.item.rows = COUNT;
    // More than all the rest of the list.
    entry.item.meta =
        dstd::fmt<R"({"x":"{}"})">(dstd::String(std::size_t{8} << 20, 'x'));
    const std::size_t meta_bytes = entry.item.meta.size();
    entry.table.emplace();
    entry.table->schema.emplace_back().type =
        static_cast<std::uint16_t>(TypeNumber::Int64);
    for (std::uint64_t n = 0; n < COUNT; ++n) {
        Partition& p = entry.table->partitions.emplace_back();
        p.number = n;
        p.rows = 1;
        p.offset = FIRST_SESSION;
        p.size = 8;
        p.directory = {0, 8, 8, 0, 0};
    }
    write_bytes(path, file_of(Bytes(8, 0), item_list_text(list)));
    const std::uint64_t least = COUNT * sizeof(Partition);
    const std::size_t before = memory::root_pool().reserved();
    dstd::Optional<File> file(std::move(*File::open(path)));
    const std::size_t opened = memory::root_pool().reserved();
    CHECK(opened >= before + least + meta_bytes);
    dstd::Optional<dataframe::LazyFrame> plan(std::move(*file->table("t")));
    CHECK(memory::root_pool().reserved() >= opened + least);
    // The plan has no copy of the meta.
    CHECK(memory::root_pool().reserved() < opened + meta_bytes);
    file.reset();
    CHECK(memory::root_pool().reserved() >= before + least);
    plan.reset();
    CHECK(memory::root_pool().reserved() == before);
    add_note(dir.file("b.dfa"), "n", "1");
    const auto small = File::open(dir.file("b.dfa"));
    require_ok(small, "open");
    CHECK(memory::root_pool().reserved() > before);
}

TEST_CASE("a writer counts what waits for its commit as memory") {
    ScopedTestDir dir("artifact_scan_writer_room");
    // A part file keeps its long path.
    dstd::Path folder = dir.path();
    for (int i = 0; i < 3; ++i) {
        folder = folder / dstd::String(200, 'd');
        require_ok(dstd::fs::create_directory(folder), "create");
    }
    const dstd::Path path = folder / "a.dfa";
    add_note(path, dstd::String(255, 'n'), "1");
    const std::size_t before = memory::root_pool().reserved();
    const auto held = [&] { return memory::root_pool().reserved() - before; };
    dstd::Optional<Writer> writer(open_writer(path));
    const dstd::String meta =
        dstd::fmt<R"({"x":"{}"})">(dstd::String(200'000, 'x'));
    std::size_t least = 0;
    for (std::uint64_t n = 0; n < 20; ++n) {
        // Some are tables, some partitions here and some in part files.
        TableOptions options;
        options.meta = meta;
        if (n % 4 != 0) options.partition = n;
        const std::int64_t rows = n % 4 == 1 ? LARGE : SMALL;
        const std::size_t old = held();
        require_ok(writer->add_table(n % 4 == 0 ? "whole" : "t",
                                     rows_of(n, rows), options),
                   "add_table");
        least += meta.size();
        CHECK(held() >= least);
        if (rows == LARGE)
            CHECK(held() >= old + meta.size() +
                                2 * sizeof(artifact::detail::ListChange) +
                                3 * path.str().size());
    }
    // Names of columns, which a partition keeps for the list.
    const DataFrame wide = wide_frame(2000);
    std::size_t now = held();
    require_ok(writer->add_table("wide", wide, {.partition = 0}), "add_table");
    CHECK(held() >=
          now + wide.names.size() * (64 + sizeof(artifact::detail::ListNode)));
    now = held();
    for (int i = 0; i < 1000; ++i)
        require_ok(writer->remove(dstd::String(255, 'n')), "remove");
    CHECK(held() >= now + 1000 * (255 + sizeof(artifact::detail::ListChange)));
    // The bytes that a failed call wrote can keep their room.
    now = held() + meta.size() / 2;
    const DataFrame bad = one("\xff", numbers_column({1}));
    CHECK(!writer->add_table("bad", bad, {.meta = meta}).has_value());
    CHECK(!writer->add_table("bad", bad, {.meta = meta, .partition = 0})
               .has_value());
    {
        const ChangeHook hook([](artifact::detail::IoStep) {
            return dstd::Result<void>(
                dstd::Error{dstd::Condition::NoSpace, "the disk is full"});
        });
        CHECK(!writer
                   ->add_table("bad", rows_of(1, LARGE),
                               {.meta = meta, .partition = 0})
                   .has_value());
    }
    CHECK(held() < now);
    SUBCASE("the writer goes") { writer.reset(); }
    SUBCASE("the commit fails") {
        CHECK(writer->commit().error().is(dstd::Condition::NotFound));
    }
    CHECK(held() == 0);
}

TEST_CASE("the bounds that a table writer keeps count as memory") {
    ScopedTestDir dir("artifact_scan_bounds_room");
    constexpr int COLUMNS = 20'000;
    // Only a column of integers has a filter, and keeps its bounds for it.
    const auto held_by = [&](TypeId id) {
        Random random(1);
        const DataFrame frame = make_frame(
            random, dstd::Vector<DataType>(COLUMNS, dataframe::scalar(id)), 2,
            0, Shape::Mixed);
        artifact::detail::Staging out(std::uint64_t{64} << 20, [&] {
            return artifact::detail::PrivateFile::make(dir.file("p"), 0600);
        });
        const std::size_t before = memory::root_pool().reserved();
        artifact::detail::TableWriter table(out, {}, {});
        require_ok(table.add(frame, 2), "add");
        require_ok(table.finish(), "finish");
        return memory::root_pool().reserved() - before;
    };
    const std::size_t floats = held_by(TypeId::Float64);
    const std::size_t integers = held_by(TypeId::Int64);
    MESSAGE(floats, " and ", integers);
    CHECK(integers >= floats + COLUMNS * sizeof(artifact::detail::Bounds));
}

TEST_CASE("the meta of a partition joins the meta of its table") {
    ScopedTestDir dir("artifact_scan_meta");
    const dstd::Path path = dir.file("a.dfa");
    const auto save_meta = [&](std::uint64_t number, dstd::StringView meta) {
        Writer writer = open_writer(path);
        require_ok(writer.add_table("t", rows_of(number),
                                    {.meta = meta, .partition = number}),
                   "add_table");
        require_ok(writer.commit(), "commit");
        return item_of(*File::open(path)).meta;
    };
    constexpr dstd::StringView META = R"({"by":1})";
    CHECK(save_meta(0, META) == META);
    CHECK(save_meta(1, "{}") == META);
    CHECK(save_meta(2, "{ }") == META);
    CHECK(save_meta(3, " {\n\t} ") == META);
    CHECK(save_meta(4, R"({"":{}})") == R"({"by":1,"":{}})");
    // A key is the same key however it is spelled, and its value goes whole.
    CHECK(save_meta(5, R"({ "b\u0079" : [1, 2] , "z":{"a":null} })") ==
          R"({"by":[1, 2],"":{},"z":{"a":null}})");
    CHECK(save_meta(6, R"({"z":{"b":1.50},"by":"x\"y"})") ==
          R"({"by":"x\"y","":{},"z":{"b":1.50}})");
    CHECK(save_meta(0, R"({"quote\"\n":true})") ==
          R"({"by":"x\"y","":{},"z":{"b":1.50},"quote\"\n":true})");
    save(path, "t", rows_of(0));
    CHECK(item_of(*File::open(path)).meta == "{}");
}

TEST_CASE("writers that commit in any order leave one meta") {
    ScopedTestDir dir("artifact_scan_meta_order");
    for (const bool is_reversed : {false, true}) {
        CAPTURE(is_reversed);
        const dstd::Path path = dir.file(is_reversed ? "b.dfa" : "a.dfa");
        Writer first = open_writer(path);
        Writer second = open_writer(path);
        require_ok(first.add_table(
                       "t", rows_of(0),
                       {.meta = R"({"a":1,"both":"first"})", .partition = 0}),
                   "add_table");
        require_ok(second.add_table(
                       "t", rows_of(1),
                       {.meta = R"({"both":"second","b":2})", .partition = 1}),
                   "add_table");
        require_ok((is_reversed ? second : first).commit(), "commit");
        require_ok((is_reversed ? first : second).commit(), "commit");
        CHECK(item_of(*File::open(path)).meta ==
              (is_reversed ? R"({"both":"first","b":2,"a":1})"
                           : R"({"a":1,"both":"second","b":2})"));
    }
}

TEST_CASE("the joined meta of a table has the size limit of the list") {
    ScopedTestDir dir("artifact_scan_meta_size");
    const dstd::Path path = dir.file("a.dfa");
    const auto save_key = [&](std::uint64_t number, dstd::StringView key) {
        const dstd::String meta = dstd::fmt<R"({"{}":"{}"})">(
            key, dstd::String(std::size_t{30} << 20, 'x'));
        Writer writer = open_writer(path);
        require_ok(writer.add_table("t", rows_of(number),
                                    {.meta = meta, .partition = number}),
                   "add_table");
        return writer.commit();
    };
    require_ok(save_key(0, "a"), "commit");
    require_ok(save_key(1, "b"), "commit");
    const auto refused = save_key(2, "c");
    REQUIRE(!refused.has_value());
    CHECK(refused.error().is(dstd::Condition::InvalidArgument));
    has_text(refused.error(), "the list of items has ");
    require_ok(save_key(2, "b"), "commit");
    CHECK(item_of(*File::open(path)).partition_count == 3);
}

TEST_CASE("compact makes the mode of the file durable") {
    ScopedTestDir dir("artifact_scan_mode");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "n", "1");
    dstd::Vector<artifact::detail::IoEvent> log;
    artifact::detail::record_writes(&log);
    const auto done = artifact::compact(path);
    artifact::detail::record_writes(nullptr);
    require_ok(done, "compact");
    REQUIRE(!log.empty());
    CHECK(log.back().is_sync);
    CHECK(log.back().mode == dstd::SyncMode::All);
}

// Last, because it starts the threads of the runtime.
TEST_CASE("the hard limit stops wide tables and large lists") {
    ScopedTestDir dir("artifact_scan_hard_limit");
    const dstd::Path path = dir.file("a.dfa");
    const DataFrame wide = wide_frame(100'000);
    {
        Writer writer = open_writer(path);
        const CapGuard small(cap_with(std::size_t{8} << 20));
        const auto added = writer.add_table("wide", wide);
        REQUIRE(!added.has_value());
        CHECK(added.error().is(dstd::Condition::OutOfMemory));
    }
    {
        const dstd::String meta =
            dstd::fmt<R"({"x":"{}"})">(dstd::String(std::size_t{1} << 20, 'x'));
        const dstd::Path held = dir.file("c.dfa");
        Writer writer = open_writer(held);
        const auto add = [&](std::uint64_t n) {
            return writer.add_table("t", rows_of(n),
                                    {.meta = meta, .partition = n});
        };
        std::uint64_t count = 0;
        // Each number takes more memory than its text.
        dstd::String numbers = R"({"x":[1)";
        for (int i = 0; i < 2'000'000; ++i) numbers += ",1";
        numbers += "]}";
        {
            const CapGuard small(cap_with(std::size_t{64} << 20));
            const auto parsed =
                writer.add_table("t", rows_of(0), {.meta = numbers});
            REQUIRE(!parsed.has_value());
            CHECK(parsed.error().is(dstd::Condition::OutOfMemory));
            auto added = add(count);
            while (added && count < 100) added = add(++count);
            REQUIRE(!added.has_value());
            CHECK(added.error().is(dstd::Condition::OutOfMemory));
        }
        CHECK(count > 2);
        require_ok(add(count), "add_table");
        require_ok(writer.commit(), "commit");
        CHECK(item_of(*File::open(held)).partition_count == count + 1);
    }
    save(path, "wide", wide);
    {
        // Room for the directory, and not for what is made of it.
        const CapGuard small(cap_with(std::size_t{24} << 20));
        const auto plan = plan_of(path, "wide");
        REQUIRE(!plan.has_value());
        CHECK(plan.error().is(dstd::Condition::OutOfMemory));
    }
    CHECK(plan_of(path, "wide").has_value());
    const dstd::Path large = dir.file("b.dfa");
    write_bytes(large,
                file_of({}, dstd::fmt<R"({"requires":[],"items":[],"x":"{}"})">(
                                dstd::String(std::size_t{6} << 20, 'x'))));
    {
        const CapGuard small(cap_with(std::size_t{32} << 20));
        const auto file = File::open(large);
        REQUIRE(!file.has_value());
        CHECK(file.error().is(dstd::Condition::OutOfMemory));
    }
    add_note(large, "n", "1");
}
