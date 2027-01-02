// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <artifact/partitions.h>
#include <dftracer/utils/artifact/change.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dstd/thread.h>

#include <atomic>
#include <mutex>
#include <thread>
#include <utility>

// Tables that many writers save, each one partition of them.
using namespace dftracer::utils;
using namespace dftracer::utils::artifact::test_files;
using artifact::File;
using artifact::Item;
using artifact::TableOptions;
using artifact::Writer;
using artifact::detail::IoStep;

constexpr std::uint64_t WRITERS = 8;

TEST_CASE("child: saves one partition" * doctest::skip()) {
    const dstd::Path path = child_path();
    const auto n = static_cast<std::uint64_t>(child_number());
    require_ok(
        save_part(path, rows_of(n, n % 2 == 0 ? SMALL : LARGE), n, WRITERS),
        "save_part");
}

TEST_CASE("processes that each save a partition of a new file") {
    ScopedTestDir dir("artifact_part_processes");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::uint64_t COUNT = WRITERS;
    run_children("child: saves one partition", path, COUNT);
    dstd::Vector<DataFrame> want;
    for (std::uint64_t n = 0; n < COUNT; ++n)
        want.push_back(rows_of(n, n % 2 == 0 ? SMALL : LARGE));
    const auto got = load(path, "t");
    REQUIRE(got.has_value());
    CHECK(same_frame(*got, joined(want)));
    CHECK(part_files(dir).size() == COUNT / 2);
    CHECK(others_in(dir.path(), {"a.dfa", "a.dfa.parts"}).empty());
}

TEST_CASE("threads that each save a partition of a new file") {
    ScopedTestDir dir("artifact_part_threads");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::uint64_t COUNT = 8;
    dstd::Vector<DataFrame> want;
    for (std::uint64_t n = 0; n < COUNT; ++n)
        want.push_back(rows_of(n, n % 2 == 0 ? SMALL : LARGE));
    dstd::Vector<dstd::Thread> threads;
    std::atomic<int> failures{0};
    for (std::uint64_t n = 0; n < COUNT; ++n)
        threads.emplace_back([&, n] {
            if (!save_part(path, want[n], n)) ++failures;
        });
    for (dstd::Thread& t : threads) t.join();
    CHECK(failures.load() == 0);
    CHECK(same_frame(*load(path, "t"), joined(want)));
    CHECK(part_files(dir).size() == COUNT / 2);
}

TEST_CASE("a partition number that cannot be is an error at once") {
    ScopedTestDir dir("artifact_part_numbers");
    Writer writer = open_writer(dir.file("a.dfa"));
    const DataFrame frame = rows_of(0);
    const auto refused = [&](TableOptions options, dstd::StringView text) {
        check_error(writer.add_table("t", frame, options),
                    dstd::Condition::InvalidArgument, text);
    };
    refused({.num_partitions = 4}, "num_partitions needs");
    refused({.partition = 4, .num_partitions = 4}, "from 0 to 3");
    refused({.partition = 0, .num_partitions = 0}, "1 to 1000000");
    refused({.partition = 0, .num_partitions = 1'000'001}, "1 to 1000000");
    refused({.partition = 1'000'000}, "from 0 to 999999");
    const auto before = artifact::detail::io_counters();
    refused({.partition = 9, .num_partitions = 9}, "from 0 to 8");
    CHECK(artifact::detail::io_counters().writes == before.writes);
    require_ok(
        writer.add_table("t", frame,
                         {.partition = 999'999, .num_partitions = 1'000'000}),
        "add_table");
    require_ok(writer.commit(), "commit");
}

TEST_CASE("a partition replaces the one with its number") {
    ScopedTestDir dir("artifact_part_replaced");
    const dstd::Path path = dir.file("a.dfa");
    for (std::uint64_t n : {2, 0, 1})
        require_ok(save_part(path, rows_of(n, LARGE), n), "save");
    const auto open = File::open(path);
    REQUIRE(open.has_value());
    const auto plan = open->table("t");
    REQUIRE(plan.has_value());
    const auto old_files = part_files(dir);
    REQUIRE(old_files.size() == 3);

    require_ok(save_part(path, rows_of(7, LARGE), 1), "save");
    require_ok(save_part(path, rows_of(8), 2), "save");
    CHECK(same_frame(*load(path, "t"),
                     joined(rows_of(0, LARGE), rows_of(7, LARGE), rows_of(8))));
    const auto file = File::open(path);
    REQUIRE(file.has_value());
    const Item& item = item_of(*file);
    CHECK(item.partition_count == 3);
    CHECK(!item.num_partitions);
    CHECK(item.rows == 2 * LARGE + SMALL);
    CHECK(item.columns == 2);
    CHECK(item.kind == artifact::Kind::Table);
    // Two part files and one item.
    CHECK(item.size > 2 * LARGE * 8);
    CHECK(item.size < 3 * LARGE * 8);
    // The files that are not in use any more stay for those who read them.
    const auto files = part_files(dir);
    CHECK(files.size() == 4);
    for (const dstd::String& name : old_files)
        CHECK(std::find(files.begin(), files.end(), name) != files.end());
    CHECK(same_frame(
        *collect(*plan),
        joined(rows_of(0, LARGE), rows_of(1, LARGE), rows_of(2, LARGE))));
}

TEST_CASE("the partitions of a table have the same columns") {
    ScopedTestDir dir("artifact_part_schema");
    const dstd::Path path = dir.file("a.dfa");
    require_ok(save_part(path, rows_of(0), 0), "save");
    const Bytes before = read_bytes(path);
    const auto refused = [&](DataFrame frame, dstd::StringView text) {
        check_error(save_part(path, frame, 1), dstd::Condition::InvalidArgument,
                    text);
        CHECK(read_bytes(path) == before);
    };
    DataFrame other = rows_of(1);
    other.names[1] = dstd::SharedString("w");
    refused(other.share(), "'w'");
    other = rows_of(1);
    std::swap(other.names[0], other.names[1]);
    refused(other.share(), "'v'");
    DataFrame texts = rows_of(1);
    texts.columns[1] = texts_column(dstd::Vector<dstd::String>(SMALL, "text"));
    refused(texts.share(), "'v'");
    DataFrame more = rows_of(1);
    more.names.push_back(dstd::SharedString("extra"));
    more.columns.push_back(more.columns[0].share());
    refused(more.share(), "'extra'");
    DataFrame less = rows_of(1);
    less.names.pop_back();
    less.columns.pop_back();
    refused(less.share(), "'v'");
    const dstd::Vector<dstd::StringView> index{"part"};
    refused(*rows_of(1).with_index(index), "'part'");
    // The type stays after its only partition is replaced, until a remove.
    refused(texts.share(), "remove the table first");
    {
        Writer writer = open_writer(path);
        require_ok(writer.remove("t"), "remove");
        require_ok(writer.add_table("t", texts, {.partition = 1}), "add_table");
        require_ok(writer.commit(), "commit");
    }
    CHECK(same_frame(*load(path, "t"), texts));
}

TEST_CASE("a column with only nulls takes the type of the others") {
    ScopedTestDir dir("artifact_part_nulls");
    const dstd::Path path = dir.file("a.dfa");
    const DataType text = flat_types()[12];
    const DataType number = flat_types()[4];
    const DataFrame nulls = one("c", nulls_of(number, 3));
    const DataFrame texts = one("c", texts_column({"a", "b"}));
    const DataFrame want_nulls = one("c", nulls_of(text, 3));
    REQUIRE(nulls.columns[0].null_count() == 3);
    const auto save_order = [&](bool is_null_first) {
        dstd::fs::remove(path).discard();
        const auto nulls_saved = [&] {
            require_ok(save_part(path, nulls, 0), "save");
        };
        if (is_null_first) nulls_saved();
        require_ok(save_part(path, texts, 1), "save");
        if (!is_null_first) nulls_saved();
    };
    for (const bool is_null_first : {true, false}) {
        CAPTURE(is_null_first);
        save_order(is_null_first);
        for (const bool is_compact : {false, true}) {
            if (is_compact) require_ok(artifact::compact(path), "compact");
            for (const bool is_trusted : {false, true}) {
                const auto plan = plan_of(path, "t", is_trusted);
                REQUIRE(plan.has_value());
                CHECK(plan->output_schema().fields[0].type.id ==
                      TypeId::String);
                CHECK(plan->output_schema().fields[0].nullable);
                CHECK(same_frame(*collect(*plan),
                                 joined(want_nulls.share(), texts.share())));
                const auto found = collect(plan->filter(
                    expr_cmp(dataframe::CmpOp::Eq, dataframe::expr_col(0),
                             dataframe::str("b"))));
                CHECK(same_frame(*found, one("c", texts_column({"b"}))));
            }
        }
    }
    // Once a partition had values, its type stays.
    require_ok(save_part(path, one("c", nulls_of(text, 1)), 1), "save");
    check_error(save_part(path, one("c", numbers_column({1})), 2),
                dstd::Condition::InvalidArgument, "'c'");
    // Every type can be the one of the table.
    Random random(3);
    for (const DataType& type : flat_types()) {
        CAPTURE(static_cast<int>(type.id));
        const dstd::Path each = dir.file("each.dfa");
        dstd::fs::remove(each).discard();
        const DataFrame values =
            make_frame(random, {type}, 20, 0, Shape::Mixed);
        DataFrame empty =
            one(values.names[0],
                nulls_of(type.id == TypeId::String ? number : text, 2));
        require_ok(save_part(each, empty, 0), "save");
        require_ok(save_part(each, values, 1), "save");
        const auto got = load(each, "t");
        REQUIRE(got.has_value());
        REQUIRE(got->num_rows() == 22);
        CHECK(got->columns[0].null_count() == 2);
        CHECK(same_frame(got->slice(2, 20), values));
    }
}

TEST_CASE("the number of partitions is set once") {
    ScopedTestDir dir("artifact_part_count");
    const dstd::Path path = dir.file("a.dfa");
    require_ok(save_part(path, rows_of(5), 5), "save");
    check_error(save_part(path, rows_of(1), 1, 5),
                dstd::Condition::InvalidArgument, "too high for 5");
    require_ok(save_part(path, rows_of(1), 1, 6), "save");
    require_ok(save_part(path, rows_of(2), 2), "save");
    CHECK(item_of(*File::open(path)).num_partitions == 6U);
    check_error(save_part(path, rows_of(1), 1, 7),
                dstd::Condition::InvalidArgument, "remove the table first");
    check_error(save_part(path, rows_of(6), 6),
                dstd::Condition::InvalidArgument, "too high for 6");
    CHECK(item_of(*File::open(path)).partition_count == 3);
}

TEST_CASE("a whole table and partitions of one name") {
    ScopedTestDir dir("artifact_part_whole");
    const dstd::Path path = dir.file("a.dfa");
    require_ok(save_part(path, rows_of(0, LARGE), 0, 2), "save");
    require_ok(save_part(path, rows_of(1), 1), "save");
    save(path, "t", rows_of(9));
    CHECK(same_frame(*load(path, "t"), rows_of(9)));
    CHECK(item_of(*File::open(path)).partition_count == 0);
    CHECK(!item_of(*File::open(path)).num_partitions);
    CHECK(part_files(dir).size() == 1);
    check_error(save_part(path, rows_of(0), 0),
                dstd::Condition::InvalidArgument, "whole table");
    add_note(path, "note", "n");
    check_error(save_part(path, rows_of(0), 0, dstd::nullopt, "note"),
                dstd::Condition::InvalidArgument, "whole note");
    // The old partitions do not come back.
    Writer writer = open_writer(path);
    require_ok(writer.remove("t"), "remove");
    require_ok(writer.add_table("t", rows_of(3), {.partition = 3}),
               "add_table");
    require_ok(writer.commit(), "commit");
    CHECK(same_frame(*load(path, "t"), rows_of(3)));
}

TEST_CASE("a table that misses partitions names them") {
    ScopedTestDir dir("artifact_part_missing");
    const dstd::Path path = dir.file("a.dfa");
    require_ok(save_part(path, rows_of(3), 3), "save");
    require_ok(save_part(path, rows_of(1), 1), "save");
    // It does not say how many there are.
    CHECK(same_frame(*load(path, "t"), joined(rows_of(1), rows_of(3))));
    require_ok(save_part(path, rows_of(4), 4, 15), "save");
    const auto file = File::open(path);
    REQUIRE(file.has_value());
    check_error(file->table("t"), dstd::Condition::NotFound,
                "12 of its 15 partitions: 0, 2, 5, 6, 7, 8, 9, 10, 11, 12, "
                "...");
    require_ok(artifact::compact(path), "compact");
    for (const std::uint64_t n : {0, 2, 5, 6, 7, 8, 9, 10, 11, 12, 13})
        require_ok(save_part(path, rows_of(n), n), "save");
    const dstd::Result<dataframe::LazyFrame> last = plan_of(path, "t");
    REQUIRE(!last.has_value());
    CHECK(dstd::StringView(last.error().message()).ends_with("partitions: 14"));
    require_ok(save_part(path, rows_of(14), 14), "save");
    CHECK(load(path, "t")->num_rows() == 15 * SMALL);
}

TEST_CASE("a query opens only the part files it needs") {
    ScopedTestDir dir("artifact_part_lazy");
    const dstd::Path path = dir.file("a.dfa");
    dstd::Vector<DataFrame> all;
    {
        Writer writer = open_writer(path);
        for (std::uint64_t n = 0; n < 12; ++n) {
            all.push_back(rows_of(n, LARGE));
            require_ok(writer.add_table("t", all.back(),
                                        {.partition = n, .num_partitions = 12}),
                       "add_table");
        }
        require_ok(writer.commit(), "commit");
    }
    const auto file = File::open(path, {.is_trusted = true});
    REQUIRE(file.has_value());
    const auto reads = [&](const auto& run) {
        const auto before = artifact::detail::io_counters();
        run();
        const auto after = artifact::detail::io_counters();
        return after.bytes_read - before.bytes_read;
    };
    dstd::Optional<dataframe::LazyFrame> plan;
    CHECK(reads([&] { plan.emplace(*file->table("t")); }) == 0);
    CHECK(reads([&] {
              CHECK(same_frame(*collect(plan->head(5)), all[0].slice(0, 5)));
          }) < LARGE * 8);
    // The bounds of a part file rule the whole of it out.
    const auto filtered = [&] {
        const auto got = collect(plan->filter(expr_cmp(
            dataframe::CmpOp::Eq, dataframe::expr_col(0), dataframe::i64(9))));
        REQUIRE(got.has_value());
        CHECK(same_frame(*got, all[9]));
    };
    CHECK(reads(filtered) < 2 * LARGE * 8);
    CHECK(same_frame(*collect(*plan), joined(all)));
    // Two uses of a column, another order, and a budget below one part.
    auto small = plan->select({"v", "part"});
    CHECK(same_frame(*collect(small.memory_budget(1)), swapped(joined(all))));
}

TEST_CASE("a part file that is gone or another one is an error") {
    ScopedTestDir dir("artifact_part_gone");
    const dstd::Path path = dir.file("a.dfa");
    require_ok(save_part(path, rows_of(0), 0), "save");
    require_ok(save_part(path, rows_of(1, LARGE), 1), "save");
    const dstd::String name = part_files(dir)[0];
    const dstd::Path part = dir.file("a.dfa.parts") / name;
    const Bytes good = read_bytes(part);
    const auto check = [&](dstd::Condition condition) {
        const auto got = load(path, "t");
        check_error(got, condition, name);
        has_text(got.error(), "open the file again");
        has_text(got.error(), "partition 1 ");
        // The rows before it are there.
        CHECK(collect(plan_of(path, "t")->head(SMALL)).has_value());
    };
    require_ok(dstd::fs::remove(part), "remove");
    check(dstd::Condition::NotFound);
    Bytes longer = good;
    longer.push_back(0);
    write_bytes(part, longer);
    check(dstd::Condition::Parse);
    write_bytes(part, Bytes(good.size(), 0));
    check(dstd::Condition::Parse);
    // As large as the one that was there, and an artifact too.
    const dstd::Path other = dir.file("b.dfa");
    save(other, "t", rows_of(1));
    Bytes changed = read_bytes(other);
    changed.resize(good.size());
    write_bytes(part, changed);
    check(dstd::Condition::Parse);
    write_bytes(part, good);
    CHECK(load(path, "t").has_value());
}

TEST_CASE("a commit needs its part files") {
    ScopedTestDir dir("artifact_part_commit");
    const dstd::Path path = dir.file("a.dfa");
    add_note(path, "n", "1");
    const Bytes before = read_bytes(path);
    Writer writer = open_writer(path);
    for (std::uint64_t n : {0, 1})
        require_ok(writer.add_table("t", rows_of(n, LARGE), {.partition = n}),
                   "add_table");
    const auto files = part_files(dir);
    REQUIRE(files.size() == 2);
    // No lock and no list so far.
    CHECK(read_bytes(path) == before);
    require_ok(dstd::fs::remove(dir.file("a.dfa.parts") / files[0]), "remove");
    check_error(writer.commit(), dstd::Condition::NotFound, files[0]);
    CHECK(read_bytes(path) == before);
    // The other one does not stay behind.
    CHECK(part_files(dir).empty());
    {
        Writer dropped = open_writer(path);
        require_ok(dropped.add_table("t", rows_of(0, LARGE), {.partition = 0}),
                   "add_table");
        CHECK(part_files(dir).size() == 1);
    }
    CHECK(part_files(dir).empty());
}

TEST_CASE("compact brings the partitions into the file") {
    ScopedTestDir dir("artifact_part_compact");
    const dstd::Path path = dir.file("a.dfa");
    dstd::Vector<DataFrame> all;
    for (std::uint64_t n = 0; n < 4; ++n) {
        all.push_back(rows_of(n, n % 2 == 0 ? LARGE : SMALL));
        require_ok(save_part(path, all.back(), n, 4), "save");
    }
    require_ok(save_part(path, rows_of(1), 1, 3, "incomplete"), "save");
    add_note(path, "note", "n");
    const auto open = File::open(path);
    REQUIRE(open.has_value());
    const auto plan = open->table("t");
    const auto files = part_files(dir);
    REQUIRE(files.size() == 2);

    require_ok(artifact::compact(path), "compact");
    CHECK(part_files(dir) == files);
    CHECK(same_frame(*collect(*plan), joined(all)));
    CHECK(same_frame(*load(path, "t"), joined(all)));
    const auto file = File::open(path);
    CHECK(item_of(*file).partition_count == 4);
    CHECK(item_of(*file).num_partitions == 4U);
    CHECK(item_of(*file, "incomplete").partition_count == 1);
    CHECK(file->table("incomplete").error().is(dstd::Condition::NotFound));
    const std::uint64_t compacted = dstd::fs::stat(path)->size;
    CHECK(compacted > 2 * LARGE * 8);
    require_ok(artifact::compact(path), "compact");
    CHECK(same_frame(*load(path, "t"), joined(all)));
    // The places in the list can have more digits.
    CHECK(dstd::fs::stat(path)->size < compacted + 200);

    all[2] = rows_of(22, LARGE);
    require_ok(save_part(path, all[2], 2), "save");
    CHECK(same_frame(*load(path, "t"), joined(all)));
    CHECK(part_files(dir).size() == 3);

    // The dropped files go after 25 hours, by a commit or a compact. One that
    // no list names stays, and one that got no last name goes after a week.
    const dstd::Path folder = dir.file("a.dfa.parts");
    const auto state = state_of(path);
    REQUIRE(state.list.id);
    const auto name_of = [&](std::uint64_t id, std::uint64_t own) {
        return artifact::detail::PartName{id, own}.text();
    };
    const dstd::String mine = name_of(*state.list.id, 1);
    const dstd::String mine_new =
        dstd::fmt<"{}.new">(name_of(*state.list.id, 2));
    const dstd::String other = name_of(*state.list.id + 1, 1);
    for (const dstd::String& name : {mine, mine_new, other})
        require_ok(dstd::fs::write_file(folder / name, "x"), "write");
    {
        const ShiftedClock clock(24);
        add_note(path, "note", "2");
        require_ok(artifact::compact(path), "compact");
        CHECK(part_files(dir).size() == 6);
    }
    {
        const ShiftedClock clock(25);
        add_note(path, "note", "3");
        // Two of them were dropped by the first compact, 25 hours ago, the
        // third by the last one, an hour ago.
        CHECK(part_files(dir).size() == 4);
        check_error(collect(*plan), dstd::Condition::NotFound,
                    "open the file again");
    }
    {
        const ShiftedClock clock(7 * 24 - 1);
        require_ok(artifact::compact(path), "compact");
        CHECK(part_files(dir) ==
              dstd::Vector<dstd::String>{mine, mine_new, other});
    }
    {
        const ShiftedClock clock(7 * 24);
        require_ok(artifact::compact(path), "compact");
        CHECK(part_files(dir) == dstd::Vector<dstd::String>{mine, other});
        for (const dstd::String& name : {mine, other})
            require_ok(dstd::fs::remove(folder / name), "remove");
        require_ok(artifact::compact(path), "compact");
        CHECK(!*dstd::fs::exists(folder));
    }
    CHECK(same_frame(*load(path, "t"), joined(all)));
    require_ok(save_part(path, rows_of(5, LARGE), 0), "save");
    CHECK(part_files(dir).size() == 1);
}

TEST_CASE("one commit holds partitions of many tables") {
    ScopedTestDir dir("artifact_part_many");
    const dstd::Path path = dir.file("a.dfa");
    {
        Writer writer = open_writer(path);
        for (std::uint64_t n = 0; n < 3; ++n)
            for (const char* name : {"a", "b"})
                require_ok(
                    writer.add_table(name, rows_of(n, n == 1 ? LARGE : SMALL),
                                     {.meta = R"({"by":1})",
                                      .partition = n,
                                      .num_partitions = 3}),
                    "add_table");
        // The last one of a number counts, also in one commit.
        require_ok(writer.add_table("b", rows_of(8), {.partition = 2}),
                   "add_table");
        const auto before = artifact::detail::io_counters();
        require_ok(writer.commit(), "commit");
        // The file, its folder, and the names of the part files.
        CHECK(artifact::detail::io_counters().syncs - before.syncs == 3);
    }
    CHECK(same_frame(*load(path, "a"),
                     joined(rows_of(0), rows_of(1, LARGE), rows_of(2))));
    CHECK(same_frame(*load(path, "b"),
                     joined(rows_of(0), rows_of(1, LARGE), rows_of(8))));
    // An empty meta keeps the one that is there.
    CHECK(item_of(*File::open(path), "b").meta == R"({"by":1})");
}

TEST_CASE("a list that is too large is an error that says what to do") {
    ScopedTestDir dir("artifact_part_list");
    const dstd::Path path = dir.file("a.dfa");
    auto file = artifact::detail::create_file(path, 0600);
    REQUIRE(file.has_value());
    artifact::detail::ItemList list;
    list.unknown = dstd::fmt<R"(,"x":"{}")">(dstd::String(64 << 20, 'x'));
    artifact::detail::Output out(*file, artifact::detail::FIRST_SESSION);
    check_error(artifact::detail::write_list(out, list, {}),
                dstd::Condition::InvalidArgument, "compact the file");
    list.unknown.resize(100);
    CHECK(artifact::detail::write_list(out, list, {}).has_value());
}

TEST_CASE("a name or a zone that the list cannot hold is refused") {
    ScopedTestDir dir("artifact_part_utf8");
    const dstd::Path path = dir.file("a.dfa");
    require_ok(save_part(path, rows_of(0), 0), "save");
    const auto column_of = [](const DataType& type) {
        Random random(1);
        return make_frame(random, {type}, 5, 0, Shape::Few).columns[0].share();
    };
    const auto zoned = [](dstd::StringView zone) {
        return dataframe::scalar(TypeId::Timestamp)
            .set_time_unit(TimeUnit::Milli)
            .set_timezone(zone);
    };
    const auto inside = [](dstd::StringView name, const DataType& type) {
        DataType below;
        below.id = TypeId::Struct;
        below.fields = {{dstd::String(name), type, true}};
        DataType out;
        out.id = TypeId::Struct;
        out.fields = {{"good", below, true}};
        return out;
    };
    const DataType number = dataframe::scalar(TypeId::Int64);
    const dstd::String longest(255, 'z');
    const dstd::String longer(256, 'z');
    struct Case {
        DataFrame frame;
        dstd::StringView text;
    };
    Case cases[] = {{one("a\xff", column_of(number)), "UTF-8"},
                    {one("\xed\xa0\x80", column_of(number)), "UTF-8"},
                    {one("c", column_of(inside("a\xc3", number))), "UTF-8"},
                    {one("c", column_of(zoned("\xff"))), "UTF-8"},
                    {one("c", column_of(inside("t", zoned("a\xff")))), "UTF-8"},
                    {one("c", column_of(zoned(longer))), "255"},
                    {one("c", column_of(inside("t", zoned(longer)))), "255"}};
    for (const Case& bad : cases) {
        for (const bool is_whole : {true, false}) {
            CAPTURE(&bad - cases);
            CAPTURE(is_whole);
            Writer writer = open_writer(path);
            TableOptions options;
            if (!is_whole) options.partition = 0;
            check_error(writer.add_table("bad", bad.frame, options),
                        dstd::Condition::InvalidArgument, bad.text);
            require_ok(writer.add_note("n", "1"), "add_note");
            require_ok(writer.commit(), "commit");
            CHECK(names_in(path) == dstd::Vector<dstd::String>{"t", "n"});
        }
    }
    const DataFrame good = one("\xc3\xa9", column_of(zoned(longest)));
    require_ok(save_part(path, good, 0, dstd::nullopt, "p"), "save");
    save(path, "w", good);
    CHECK(same_frame(*load(path, "p"), good));
    CHECK(same_frame(*load(path, "w"), good));
}

TEST_CASE("a commit makes no list that a reader refuses") {
    ScopedTestDir dir("artifact_part_refused");
    const dstd::Path path = dir.file("a.dfa");
    const DataType number = dataframe::scalar(TypeId::Int64);
    // Each partition has the values of one column, so the schema of the table
    // takes the nodes of both.
    using namespace artifact::detail;
    ItemList list;
    list.entries.emplace_back();
    Entry& entry = list.entries.back();
    entry.item.name = "t";
    entry.item.kind_name = "table";
    entry.item.meta = entry.item.source = "{}";
    entry.item.rows = 1;
    entry.table.emplace();
    auto& nodes = entry.table->schema;
    ListNode node;
    node.type = static_cast<std::uint16_t>(TypeNumber::Int64);
    nodes.resize(MAX_NODES, node);
    ListNode& wide = nodes.front();
    wide.type = static_cast<std::uint16_t>(TypeNumber::Struct);
    wide.child_count = MAX_NODES - 2;
    wide.name = "a";
    nodes.back().name = "b";
    nodes.back().is_empty = true;
    entry.table->partitions.emplace_back();
    Partition& only = entry.table->partitions.back();
    only.rows = 1;
    only.offset = FIRST_SESSION;
    only.size = 8;
    only.directory = {0, 8, 8, 0, 0};
    write_bytes(path, file_of(Bytes(8, 0), item_list_text(list)));
    DataType pair;
    pair.id = TypeId::Struct;
    pair.fields = {{"x", number, true}, {"y", number, true}};
    Random random(1);
    DataFrame frame = make_frame(random, {pair}, 5, 0, Shape::Few);
    frame.names = {dstd::SharedString("b"), dstd::SharedString("a")};
    frame.columns.push_back(nulls_of(number, 5));
    frame = swapped(std::move(frame));
    const Bytes before = read_bytes(path);
    check_error(save_part(path, frame, 1), dstd::Condition::InvalidArgument,
                "more than 1000000 nodes");
    // The commit read these bytes, so a reader takes them.
    CHECK(read_bytes(path) == before);
    CHECK(others_in(dir.path(), {"a.dfa"}).empty());
}

TEST_CASE("a part file does not repeat the meta") {
    ScopedTestDir dir("artifact_part_meta");
    const dstd::Path path = dir.file("a.dfa");
    Random random(1);
    dstd::String text;
    while (text.size() < (1 << 20)) dstd::fmt_append<"{:016x}">(text, random());
    const dstd::String meta = dstd::fmt<R"({"x":"{}"})">(text);
    dstd::Vector<std::uint64_t> sizes;
    for (const bool has_meta : {false, true}) {
        TableOptions options;
        if (has_meta) options.meta = meta;
        options.partition = 0;
        Writer writer = open_writer(path);
        require_ok(writer.add_table("t", rows_of(0, LARGE), options),
                   "add_table");
        require_ok(writer.commit(), "commit");
        sizes.push_back(
            state_of(path).list.entries[0].table->partitions[0].size);
    }
    CHECK(sizes[1] < sizes[0] + 100'000);
    CHECK(item_of(*File::open(path)).meta == meta);
    CHECK(same_frame(*load(path, "t"), rows_of(0, LARGE)));
    require_ok(artifact::compact(path), "compact");
    CHECK(item_of(*File::open(path)).meta == meta);
}

TEST_CASE("a file with partitions gets another name or place") {
    ScopedTestDir dir("artifact_part_moved");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path renamed = dir.file("b.dfa");
    for (std::uint64_t n : {0, 1})
        require_ok(save_part(path, rows_of(n, LARGE), n), "save");
    require_ok(dstd::fs::rename(path, renamed), "rename");
    CHECK(load(renamed, "t").has_value());
    // New part files go to the folder of the name that the file has now.
    require_ok(save_part(renamed, rows_of(2, LARGE), 2), "save");
    require_ok(save_part(renamed, rows_of(0, LARGE), 0, dstd::nullopt, "u"),
               "save");
    CHECK(part_files(dir).size() == 2);
    CHECK(others_in(dir.file("b.dfa.parts"), {}).size() == 2);
    CHECK(same_frame(
        *load(renamed, "t"),
        joined(rows_of(0, LARGE), rows_of(1, LARGE), rows_of(2, LARGE))));
    // A new file of the old name shares the folder, and neither takes the parts
    // of the other.
    require_ok(save_part(path, rows_of(5, LARGE), 0), "save");
    CHECK(part_files(dir).size() == 3);
    {
        const ShiftedClock clock(48);
        for (int i = 0; i < 2; ++i)
            require_ok(artifact::compact(renamed), "compact");
    }
    {
        const ShiftedClock clock(96);
        require_ok(artifact::compact(renamed), "compact");
    }
    CHECK(part_files(dir).size() == 1);
    CHECK(!*dstd::fs::exists(dir.file("b.dfa.parts")));
    CHECK(same_frame(*load(path, "t"), rows_of(5, LARGE)));
    CHECK(load(renamed, "t")->num_rows() == 3 * LARGE);

    require_ok(dstd::fs::create_directories(dir.file("sub")), "create");
    const dstd::Path moved = dir.file("sub/a.dfa");
    require_ok(dstd::fs::rename(path, moved), "rename");
    CHECK(File::open(moved).has_value());
    const auto gone = load(moved, "t");
    check_error(gone, dstd::Condition::NotFound, "open the file again");
    has_text(gone.error(), "`compact` before you move or copy it");
    require_ok(dstd::fs::rename(moved, path), "rename");
    require_ok(artifact::compact(path), "compact");
    require_ok(dstd::fs::rename(path, moved), "rename");
    CHECK(same_frame(*load(moved, "t"), rows_of(5, LARGE)));
}

TEST_CASE("plans, indexes and empty partitions") {
    ScopedTestDir dir("artifact_part_shapes");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Vector<dstd::StringView> index{"part"};
    const DataFrame a = *rows_of(0).with_index(index);
    const DataFrame none = a.slice(0, 0);
    const DataFrame b = *rows_of(2).with_index(index);
    save(dir.file("b.dfa"), "b", b);
    require_ok(save_part(path, a, 0, 4), "save");
    require_ok(save_part(path, none, 1), "save");
    {
        Writer writer = open_writer(path);
        require_ok(writer.add_table("t", *plan_of(dir.file("b.dfa"), "b"),
                                    {.partition = 2}),
                   "add_table");
        require_ok(writer.commit(), "commit");
    }
    require_ok(save_part(path, none, 3), "save");
    const auto got = load(path, "t");
    REQUIRE(got.has_value());
    CHECK(got->index_names().size() == 1);
    CHECK(same_frame(*got, *joined(a, b).with_index(index)));
    const dstd::Path empty = dir.file("c.dfa");
    require_ok(save_part(empty, none, 0), "save");
    const auto rows = load(empty, "t");
    REQUIRE(rows.has_value());
    CHECK(rows->num_rows() == 0);
    CHECK(rows->columns.size() == 2);
    CHECK(collect(plan_of(path, "t")->head(0))->num_rows() == 0);
}

TEST_CASE("readers go on while writers and compact change the partitions") {
    ScopedTestDir dir("artifact_part_race");
    const dstd::Path path = dir.file("a.dfa");
    constexpr std::uint64_t COUNT = 4;
    for (std::uint64_t n = 0; n < COUNT; ++n)
        require_ok(
            save_part(path, rows_of(n, n == 0 ? LARGE : SMALL), n, COUNT),
            "save");
    const DataFrame want =
        joined(rows_of(0, LARGE), rows_of(1), rows_of(2), rows_of(3));
    std::atomic<bool> is_done{false};
    std::mutex lock;
    dstd::String failures;
    const auto note = [&](dstd::StringView what, dstd::StringView why) {
        const std::lock_guard held(lock);
        dstd::fmt_append<"{}: {}\n">(failures, what, why);
    };
    std::atomic<int> loads{0};
    dstd::Vector<dstd::Thread> readers;
    for (int t = 0; t < 2; ++t)
        readers.emplace_back([&] {
            while (!is_done.load()) {
                const auto got = load(path, "t");
                if (!got)
                    note("load", got.error().message());
                else if (!same_frame(*got, want))
                    note("load", "other rows");
                ++loads;
            }
        });
    dstd::Vector<dstd::Thread> writers;
    for (std::uint64_t n = 0; n < COUNT; ++n)
        writers.emplace_back([&, n] {
            for (int i = 0; i < 6; ++i) {
                const auto saved =
                    save_part(path, rows_of(n, n == 0 ? LARGE : SMALL), n);
                if (!saved) note("save", saved.error().message());
            }
        });
    for (int i = 0; i < 6; ++i)
        if (const auto done = artifact::compact(path); !done)
            note("compact", done.error().message());
    for (dstd::Thread& t : writers) t.join();
    is_done.store(true);
    for (dstd::Thread& t : readers) t.join();
    CHECK(failures == "");
    CHECK(loads.load() > 0);
}

TEST_CASE("a reader follows a link while compact replaces its file") {
    ScopedTestDir dir("artifact_part_link");
    const dstd::Path path = dir.file("a.dfa");
    const DataFrame want = rows_of(0, LARGE);
    require_ok(save_part(path, want, 0, 1), "save");
    // The part files lie beside the file, not beside the link.
    const dstd::Path folder = dir.file("links");
    require_ok(dstd::fs::create_directory(folder), "create_directory");
    const dstd::Path link = folder / "b.dfa";
    if (!dftu_utils_test::has_symlink(path, link)) return;
    std::atomic<bool> is_done{false};
    std::atomic<int> loads{0};
    dstd::String failure;
    dstd::Thread reader([&] {
        while (!is_done.load()) {
            const auto got = load(link, "t");
            if (!got)
                failure = got.error().message();
            else if (!same_frame(*got, want))
                failure = "other rows";
            ++loads;
        }
    });
    while (loads.load() == 0) std::this_thread::yield();
    int refused = 0;
    for (int i = 0; i < 20; ++i) {
        refused += !save_part(path, want, 0);
        refused += !artifact::compact(path);
    }
    is_done.store(true);
    reader.join();
    CHECK(refused == 0);
    CHECK(failure == "");
}

// Every step that changes the disk fails once, in each state that the file can
// be in before.
TEST_CASE("a failure of any step leaves the old or the new state") {
    int unknown = 0;
    int steps = 0;
    struct Way {
        bool is_new;
        bool has_links;
    };
    for (const auto [is_new, has_links] :
         {Way{false, true}, Way{true, true}, Way{true, false}})
        for (int failing = 0;; ++failing) {
            CAPTURE(is_new);
            CAPTURE(has_links);
            CAPTURE(failing);
            ScopedTestDir dir("artifact_part_fail");
            const dstd::Path path = dir.file("a.dfa");
            if (!is_new)
                require_ok(save_part(path, rows_of(0, LARGE), 0), "save");
            const auto files_before = part_files(dir);
            int step = 0;
            IoStep failed = IoStep::Create;
            dstd::Result<void> done;
            {
                const ChangeHook hook([&](IoStep s) -> dstd::Result<void> {
                    if (!has_links && s == IoStep::Link)
                        return dstd::Error{dstd::Condition::Unsupported, ""};
                    if (step++ != failing) return {};
                    failed = s;
                    return dstd::Error{dstd::Condition::NoSpace, "full"};
                });
                const auto run = [&]() -> dstd::Result<void> {
                    DFTRACER_UTILS_TRY(Writer writer, Writer::open(path));
                    DFTRACER_UTILS_TRY_VOID(writer.add_note("n", "1"));
                    DFTRACER_UTILS_TRY_VOID(writer.add_table(
                        "t", rows_of(1, LARGE), {.partition = 1}));
                    DFTRACER_UTILS_TRY_VOID(
                        writer.add_table("t", rows_of(2), {.partition = 2}));
                    return writer.commit();
                };
                done = run();
            }
            CAPTURE(static_cast<int>(failed));
            if (step <= failing) {
                require_ok(done, "a run with no failure");
                break;
            }
            ++steps;
            REQUIRE(!done.has_value());
            CHECK(done.error().is(dstd::Condition::NoSpace));
            const bool is_unknown =
                dstd::StringView(done.error().message()).find("not known") !=
                dstd::StringView::npos;
            const bool is_there = *dstd::fs::exists(path);
            const bool is_changed =
                is_there &&
                item_of(*File::open(path)).partition_count == (is_new ? 2 : 3);
            if (is_unknown) {
                ++unknown;
                // Nothing that the new state needs is gone.
                CHECK(part_files(dir).size() == files_before.size() + 1);
                if (is_changed) CHECK(load(path, "t").has_value());
            } else {
                CHECK(!is_changed);
                CHECK(is_there == !is_new);
                CHECK(part_files(dir) == files_before);
                CHECK(others_in(dir.path(), {"a.dfa", "a.dfa.parts"}).empty());
            }
            if (is_there && !is_changed)
                CHECK(same_frame(*load(path, "t"), rows_of(0, LARGE)));
            // The next writer is not in the way of what is left.
            require_ok(save_part(path, rows_of(3), 3), "save");
            CHECK(load(path, "t").has_value());
        }
    MESSAGE(steps, " steps, ", unknown, " with an unknown outcome");
    CHECK(steps > 30);
    CHECK(unknown >= 6);
}

TEST_CASE("a failure of any step of compact leaves the old or the new file") {
    for (int failing = 0;; ++failing) {
        CAPTURE(failing);
        ScopedTestDir dir("artifact_part_fail_compact");
        const dstd::Path path = dir.file("a.dfa");
        require_ok(save_part(path, rows_of(0, LARGE), 0), "save");
        require_ok(save_part(path, rows_of(1), 1), "save");
        int step = 0;
        dstd::Result<void> done;
        {
            const ChangeHook hook([&](IoStep) -> dstd::Result<void> {
                if (step++ != failing) return {};
                return dstd::Error{dstd::Condition::NoSpace, "full"};
            });
            done = artifact::compact(path);
        }
        CHECK(same_frame(*load(path, "t"),
                         joined(rows_of(0, LARGE), rows_of(1))));
        CHECK(others_in(dir.path(), {"a.dfa", "a.dfa.parts"}).empty());
        CHECK(part_files(dir).size() == 1);
        if (step <= failing) {
            require_ok(done, "a run with no failure");
            break;
        }
        CHECK(!done.has_value());
    }
}

TEST_CASE("each image that a crash can leave has whole partitions") {
    ScopedTestDir dir("artifact_part_crash");
    const dstd::Path path = dir.file("a.dfa");
    const dstd::Path crashed = dir.file("c.dfa");
    require_ok(save_part(path, rows_of(0), 0), "save");
    require_ok(save_part(path, rows_of(1, LARGE), 1), "save");
    const Bytes before = read_bytes(path);
    dstd::Vector<artifact::detail::IoEvent> log;
    Writer writer = open_writer(path);
    require_ok(writer.add_table("t", rows_of(7), {.partition = 0}),
               "add_table");
    require_ok(writer.add_table("t", rows_of(8, LARGE), {.partition = 1}),
               "add_table");
    artifact::detail::record_writes(&log);
    const auto done = writer.commit();
    artifact::detail::record_writes(nullptr);
    require_ok(done, "commit");
    const DataFrame old_rows = joined(rows_of(0), rows_of(1, LARGE));
    const DataFrame new_rows = joined(rows_of(7), rows_of(8, LARGE));
    int seen[2] = {0, 0};
    Bytes image = before;
    for (const auto& event : log) {
        if (event.is_sync) continue;
        const std::size_t size = event.bytes.size();
        for (const std::size_t cut :
             {std::size_t{0}, std::size_t{1}, size / 2, size - 1, size}) {
            Bytes torn = image;
            put(torn, event.offset,
                Bytes(event.bytes.begin(),
                      event.bytes.begin() + static_cast<std::ptrdiff_t>(cut)));
            write_bytes(crashed, torn);
            const auto got = load(crashed, "t");
            REQUIRE(got.has_value());
            const bool is_new = same_frame(*got, new_rows);
            if (!is_new) CHECK(same_frame(*got, old_rows));
            ++seen[is_new ? 1 : 0];
        }
        put(image, event.offset, event.bytes);
    }
    CHECK(seen[0] > 0);
    CHECK(seen[1] > 0);
}

TEST_CASE("a damaged list with partitions is an error") {
    ScopedTestDir dir("artifact_part_damage");
    const dstd::Path path = dir.file("a.dfa");
    constexpr dstd::StringView FILE_A =
        "a.dfa.parts/00000000000000aa-0000000000000001.dfa";
    struct Shape {
        dstd::String need = R"("partitions")";
        dstd::String id = R"("id":"00000000000000aa",)";
        dstd::String schema = R"([{"name":"c","type":5}])";
        dstd::String partitions;
        dstd::String more;
        dstd::String dropped = "[]";
        int rows = 5;
    };
    const auto opens = [&](const Shape& s) {
        write_bytes(
            path,
            file_of(
                Bytes(64, 1),
                dstd::fmt<
                    R"({"requires":[{}],{}"dropped":{},"items":[{"name":"t","kind":"table","kind_version":1,"rows":{},"schema":{},{}"partitions":[{}]}]})">(
                    s.need, s.id, s.dropped, s.rows, s.schema, s.more,
                    s.partitions)));
        return File::open(path);
    };
    const auto in_file = [](int number, int rows, dstd::StringView file,
                            int size = 40'000, int directory = 100) {
        return dstd::fmt<
            R"({"number":{},"rows":{},"file":"{}","size":{},"list_crc":1,"directory_size":{}})">(
            number, rows, file, size, directory);
    };
    const auto inside = [](int number, int rows, int offset, int size,
                           int at = 0, int stored = 8) {
        return dstd::fmt<
            R"({"number":{},"rows":{},"offset":{},"size":{},"directory":{"offset":{},"stored":{},"decoded":8,"codec":0,"crc":1}})">(
            number, rows, offset, size, at, stored);
    };
    const auto good = [&] {
        Shape s;
        s.partitions =
            dstd::fmt<"{},{}">(in_file(0, 2, FILE_A), inside(3, 3, 32'768, 16));
        return s;
    };
    {
        const auto file = opens(good());
        require_ok(file, "open");
        CHECK(item_of(*file).size == 40'016);
        // The bytes themselves are bad, so a query fails and does not crash.
        const auto plan = file->table("t");
        REQUIRE(plan.has_value());
        CHECK(!collect(*plan).has_value());
    }
    const auto refused = [&](dstd::StringView what, auto change) {
        CAPTURE(what);
        Shape s = good();
        change(s);
        const auto file = opens(s);
        CHECK(!file.has_value());
        if (!file) CHECK(file.error().is(dstd::Condition::Parse));
    };
    const auto pair = [](dstd::StringView a, dstd::StringView b) {
        return dstd::fmt<"{},{}">(a, b);
    };
    refused("a number twice", [&](Shape& s) {
        s.partitions = pair(inside(1, 2, 32'768, 16), inside(1, 3, 32'768, 16));
    });
    refused("numbers that fall", [&](Shape& s) {
        s.partitions = pair(inside(3, 2, 32'768, 16), inside(1, 3, 32'768, 16));
    });
    refused("a number that is too high",
            [&](Shape& s) { s.more = R"("num_partitions":3,)"; });
    refused("a number that is too high for any table",
            [&](Shape& s) { s.partitions = inside(1'000'000, 5, 32'768, 16); });
    refused("a bad count",
            [&](Shape& s) { s.more = R"("num_partitions":0,)"; });
    refused("a count that is too high",
            [&](Shape& s) { s.more = R"("num_partitions":1000001,)"; });
    refused("other rows", [&](Shape& s) { s.rows = 6; });
    refused("no partition", [&](Shape& s) {
        s.partitions.clear();
        s.rows = 0;
    });
    refused("a place behind the end",
            [&](Shape& s) { s.partitions = inside(0, 5, 32'768, 1'000'000); });
    refused("a place in the start pages",
            [&](Shape& s) { s.partitions = inside(0, 5, 100, 16); });
    refused("a directory outside its item",
            [&](Shape& s) { s.partitions = inside(0, 5, 32'768, 16, 12); });
    refused("a small part file",
            [&](Shape& s) { s.partitions = in_file(0, 5, FILE_A, 100); });
    refused("a directory that is too large", [&](Shape& s) {
        s.partitions = in_file(0, 5, FILE_A, 40'000, (256 << 20) + 1);
    });
    refused("sizes that pass 2^64", [&](Shape& s) {
        const auto large = [](int number, int own) {
            return dstd::fmt<
                R"({"number":{},"rows":1,"file":"p/00000000000000aa-000000000000000{}.dfa","size":"9223372036854775808","list_crc":1,"directory_size":1})">(
                number, own);
        };
        s.partitions = pair(large(0, 1), large(1, 2));
        s.rows = 2;
    });
    refused("one part file twice", [&](Shape& s) {
        s.partitions = pair(in_file(0, 2, FILE_A), in_file(1, 3, FILE_A));
    });
    refused("a part file that was dropped", [&](Shape& s) {
        s.dropped = dstd::fmt<R"([{"file":"{}","time":5}])">(FILE_A);
    });
    for (const char* name :
         {"", "p", "p/", "00000000000000aa-0000000000000001.dfa", "/etc/passwd",
          "p/00000000000000aa/0000000000000001.dfa",
          "p/00000000000000ab-0000000000000001.dfa",
          "p/00000000000000AA-0000000000000001.dfa",
          "p/00000000000000aa-0000000000000001.dfa.new",
          "p/00000000000000aa-000000000000001.dfa",
          "p/00000000000000aa-0000000000000001.dfb"}) {
        CAPTURE(name);
        refused("a part file name",
                [&](Shape& s) { s.partitions = in_file(0, 5, name); });
        refused("a dropped file name", [&](Shape& s) {
            s.dropped = dstd::fmt<R"([{"file":"{}","time":5}])">(name);
        });
    }
    for (const char* folder :
         {"", ".", "..", "a/b", "/tmp", "../x", "a\\u0000"}) {
        CAPTURE(folder);
        const dstd::String file =
            dstd::fmt<"{}/00000000000000aa-0000000000000002.dfa">(folder);
        refused("a folder name",
                [&](Shape& s) { s.partitions = in_file(0, 5, file); });
        refused("the folder of a dropped file", [&](Shape& s) {
            s.dropped = dstd::fmt<R"([{"file":"{}","time":5}])">(file);
        });
    }
    refused("no id", [&](Shape& s) { s.id.clear(); });
    refused("a bad id", [&](Shape& s) { s.id = R"("id":"xyz",)"; });
    refused("no need", [&](Shape& s) { s.need.clear(); });
    refused("a directory too", [&](Shape& s) {
        s.more =
            R"("directory":{"offset":0,"stored":8,"decoded":8,"codec":0,"crc":1},)";
    });
    refused("a place too",
            [&](Shape& s) { s.more = R"("offset":32768,"size":16,)"; });
    refused("a partition in both places", [&](Shape& s) {
        s.partitions = dstd::fmt<
            R"({"number":0,"rows":5,"file":"{}","size":40000,"list_crc":1,"directory_size":1,"offset":32768})">(
            FILE_A);
    });
    refused("no size of a directory", [&](Shape& s) {
        s.partitions = dstd::fmt<
            R"({"number":0,"rows":5,"file":"{}","size":40000,"list_crc":1})">(
            FILE_A);
    });
    for (const char* schema :
         {"{}", "[5]", R"([{"type":5}])", R"([{"name":"c"}])",
          R"([{"name":"c","type":-1}])", R"([{"name":"c","type":70000}])",
          R"([{"name":"c","type":30}])",
          R"([{"name":"c","type":24,"children":1}])",
          R"([{"name":"c","type":5,"unit":9}])"}) {
        CAPTURE(schema);
        refused("a schema", [&](Shape& s) { s.schema = schema; });
    }
    Shape later = good();
    later.need = R"("partitions","seals")";
    CHECK(opens(later).error().is(dstd::Condition::Unsupported));
}

TEST_CASE("a change keeps members of partitions it does not know") {
    ScopedTestDir dir("artifact_part_unknown");
    const dstd::Path path = dir.file("a.dfa");
    require_ok(save_part(path, rows_of(0), 0), "save");
    auto state = state_of(path);
    auto& entry = state.list.entries[0];
    entry.unknown = R"(,"later":[1])";
    entry.table->schema[1].unknown = R"(,"tag":"x")";
    entry.table->partitions[0].unknown = R"(,"host":{"a":1})";
    entry.table->partitions[0].directory_unknown = R"(,"seal":2)";
    const dstd::String text = artifact::detail::item_list_text(state.list);
    const auto again = artifact::detail::parse_item_list(text, state.page.end);
    require_ok(again, "parse");
    CHECK(artifact::detail::item_list_text(*again) == text);
    CHECK(artifact::detail::item_list_size(*again) >= text.size());
    for (const char* member : {R"("later":[1])", R"("tag":"x")",
                               R"("host":{"a":1})", R"("seal":2)"}) {
        CAPTURE(member);
        CHECK(text.find(member) != dstd::String::npos);
    }
}
