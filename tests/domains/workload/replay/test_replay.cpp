// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/domains/workload/replay/replay.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <domains/workload/replay/gz_trace_writer.h>
#include <testing_utilities.h>

#include <chrono>
#include <sstream>

using namespace dftracer::utils;

using namespace dftracer::utils::domains::workload::replay;

TEST_CASE("DFTracer Replay - Basic functionality") {
    dftracer::utils::common::logger::init();

    // Create a temporary trace file with sample data
    dstd::Path temp_dir =
        dftu_utils_test::make_unique_test_path("dftracer_replay_test");
    REQUIRE(dstd::fs::create_directories(temp_dir).has_value());

    dstd::String trace_file =
        dstd::String((temp_dir / "test_trace.pfw.gz").str());

    SUBCASE("Create sample trace file") {
        // Sample trace entries based on the DFTracer format
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "opendir", "POSIX", 1000000, 1500,
             R"({"fhash":"abc123","level":1})"},
            {2, "read", "POSIX", 1002000, 2500,
             R"({"fhash":"def456","size":1024,"level":1})"},
            {3, "write", "POSIX", 1005000, 3000,
             R"({"fhash":"ghi789","size":2048,"level":1})"},
            {4, "fopen", "STDIO", 1009000, 500,
             R"({"fhash":"jkl012","level":1})"}};
        REQUIRE(dftu_utils_test::write_replay_trace(trace_file, events));

        REQUIRE(dstd::fs::exists(trace_file).value());
    }

    SUBCASE("Test DFTracer sleep-based replay mode") {
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "read", "POSIX", 1000000, 1500,
             R"({"fhash":"abc123","size":1024})"},
            {2, "write", "POSIX", 1002000, 2500,
             R"({"fhash":"def456","size":2048})"}};
        dftu_utils_test::write_replay_trace(trace_file, events);

        ReplayConfig config;
        config.dftracer_mode = true;
        config.maintain_timing = false;

        ReplayEngine engine(std::move(config));

        auto start_time = dstd::steady_now();
        ReplayResult result = engine.replay(trace_file);
        auto end_time = dstd::steady_now();

        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_time);

        CHECK(result.total_events > 0);
        CHECK(result.executed_events > 0);
        CHECK(result.failed_events == 0);
        CHECK(result.executed_events == result.total_events);

        std::cout << "Processed " << result.total_events << " events in "
                  << duration.count() << " microseconds" << std::endl;
    }

    SUBCASE("Test dry run mode") {
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "read", "POSIX", 1000000, 1500,
             R"({"fhash":"abc123","size":1024})"}};
        dftu_utils_test::write_replay_trace(trace_file, events);

        ReplayConfig config;
        config.dftracer_mode = false;
        config.dry_run = true;
        config.maintain_timing = false;

        ReplayEngine engine(std::move(config));
        ReplayResult result = engine.replay(trace_file);

        CHECK(result.total_events > 0);
        CHECK(result.executed_events > 0);
        CHECK(result.failed_events == 0);

        std::cout << "Dry run: " << result.executed_events << "/"
                  << result.total_events << " executed" << std::endl;
    }

    SUBCASE("Test filter by category") {
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "read", "POSIX", 1000000, 1500, "{}"},
            {2, "fopen", "STDIO", 1002000, 500, "{}"},
            {3, "write", "POSIX", 1003000, 2000, "{}"}};
        dftu_utils_test::write_replay_trace(trace_file, events);

        ReplayConfig config;
        config.dftracer_mode = true;
        config.maintain_timing = false;
        config.filter_categories.insert("POSIX");

        ReplayEngine engine(std::move(config));
        ReplayResult result = engine.replay(trace_file);

        CHECK(result.total_events == 3);
        CHECK(result.executed_events == 2);  // Only POSIX events
        CHECK(result.filtered_events == 1);  // STDIO event filtered

        std::cout << "Category filter: " << result.executed_events << "/"
                  << result.total_events << " executed, "
                  << result.filtered_events << " filtered" << std::endl;
    }

    SUBCASE("Test filter by function") {
        const dftu_utils_test::ReplayEvent events[] = {
            {1, "read", "POSIX", 1000000, 1500, "{}"},
            {2, "write", "POSIX", 1002000, 2500, "{}"},
            {3, "open", "POSIX", 1005000, 500, "{}"}};
        dftu_utils_test::write_replay_trace(trace_file, events);

        ReplayConfig config;
        config.dftracer_mode = true;
        config.maintain_timing = false;
        config.filter_functions.insert("read");
        config.filter_functions.insert("write");

        ReplayEngine engine(std::move(config));
        ReplayResult result = engine.replay(trace_file);

        CHECK(result.total_events == 3);
        CHECK(result.executed_events == 2);  // Only read and write
        CHECK(result.filtered_events == 1);  // open filtered

        std::cout << "Function filter: " << result.executed_events << "/"
                  << result.total_events << " executed" << std::endl;
    }

    SUBCASE("Test max events limit") {
        dstd::Vector<dftu_utils_test::ReplayEvent> events;
        for (int i = 0; i < 10; i++)
            events.push_back(
                {i, "read", "POSIX", 1000000L + i * 1000L, 100, "{}"});
        dftu_utils_test::write_replay_trace(trace_file, events, true);

        ReplayConfig config;
        config.dftracer_mode = true;
        config.maintain_timing = false;
        config.max_events = 5;

        ReplayEngine engine(std::move(config));
        ReplayResult result = engine.replay(trace_file);

        CHECK(result.executed_events <= 5);

        std::cout << "Max events limit: " << result.executed_events << "/"
                  << result.total_events << " executed (limit: 5)" << std::endl;
    }

    SUBCASE("Test sampling") {
        dstd::Vector<dftu_utils_test::ReplayEvent> events;
        for (int i = 0; i < 100; i++)
            events.push_back(
                {i, "read", "POSIX", 1000000L + i * 1000L, 100, "{}"});
        dftu_utils_test::write_replay_trace(trace_file, events, true);

        ReplayConfig config;
        config.dftracer_mode = true;
        config.maintain_timing = false;
        config.sampling_rate = 0.5;  // 50% sampling
        config.sample_deterministic = true;

        ReplayEngine engine(std::move(config));
        ReplayResult result = engine.replay(trace_file);

        // With 50% sampling, we expect roughly half the events
        // Allow some variance
        CHECK(result.executed_events > 30);
        CHECK(result.executed_events < 70);

        std::cout << "Sampling (50%): " << result.executed_events << "/"
                  << result.total_events << " executed" << std::endl;
    }

    // Cleanup
    dstd::fs::remove_all(temp_dir).discard();
}

TEST_CASE("DFTracer Replay - Trace structure") {
    dftracer::utils::common::logger::init();

    SUBCASE("Test Trace struct defaults") {
        Trace trace;

        CHECK(trace.pid == 0);
        CHECK(trace.tid == 0);
        CHECK(trace.time_start == 0);
        CHECK(trace.duration == 0.0);
        CHECK(trace.size == -1);
        CHECK(trace.offset == -1);
        CHECK(trace.is_valid == false);
        CHECK(trace.type == TraceType::Regular);
        CHECK(trace.is_metadata() == false);
    }

    SUBCASE("Test Trace helpers") {
        Trace trace;
        trace.time_start = 1000000;
        trace.duration = 500.0;
        trace.time_end = 1000500;
        trace.size = 1024;

        CHECK(trace.has_size() == true);
        CHECK(trace.has_offset() == false);
        CHECK(trace.has_valid_timing() == true);
        CHECK(trace.end_time() == 1000500);
    }
}

TEST_CASE("DFTracer Replay - ReplayResult statistics") {
    dftracer::utils::common::logger::init();

    SUBCASE("Test result aggregation") {
        ReplayResult result;
        result.total_events = 100;
        result.executed_events = 80;
        result.filtered_events = 15;
        result.failed_events = 5;
        result.function_counts["read"] = 50;
        result.function_counts["write"] = 30;
        result.category_counts["POSIX"] = 80;
        result.total_bytes_read = 1024 * 1024;
        result.total_bytes_written = 512 * 1024;

        // Test print_summary doesn't crash
        result.print_summary();
    }
}

TEST_CASE("DFTracer Replay - Real trace files") {
    dftracer::utils::common::logger::init();

    // Test with real traces from trace_short directory
    dstd::String trace_dir = "trace_short/bert_v100-1.pfw";

    SUBCASE("Test with bert trace file") {
        if (!dstd::fs::exists(trace_dir).value()) {
            MESSAGE("Skipping real trace test - file not found: ", trace_dir);
            return;
        }

        ReplayConfig config;
        config.dftracer_mode = true;
        config.no_sleep = true;  // Fast mode for testing
        config.maintain_timing = false;

        ReplayEngine engine(std::move(config));

        auto start_time = dstd::steady_now();
        ReplayResult result = engine.replay(trace_dir);
        auto end_time = dstd::steady_now();

        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
            end_time - start_time);

        CHECK(result.total_events > 0);

        std::cout << "Processed " << result.total_events
                  << " events from bert trace in " << duration.count() << " ms"
                  << std::endl;
        std::cout << "Executed: " << result.executed_events
                  << ", Failed: " << result.failed_events << std::endl;
    }
}

TEST_CASE("DFTracer Replay - unreadable trace directory is an error") {
    ReplayConfig config;
    config.no_sleep = true;
    config.use_call_tree = true;
    ReplayEngine engine(std::move(config));
    ReplayResult result =
        engine.replay_with_call_tree("/nonexistent/dftracer_replay_dir");
    REQUIRE(result.error_messages.size() == 1);
    CHECK(result.error_messages[0].find("Cannot list trace directory") !=
          dstd::String::npos);
}

TEST_CASE("DFTracer Replay - Call tree integration") {
    dftracer::utils::common::logger::init();

    // Test with trace_short/cosmoflow_h100/nodes-1 directory
    dstd::String trace_dir = "trace_short/cosmoflow_h100/nodes-1";

    SUBCASE("Test call tree replay") {
        if (!dstd::fs::is_directory(trace_dir).value()) {
            MESSAGE("Skipping call tree test - directory not found: ",
                    trace_dir);
            return;
        }

        ReplayConfig config;
        config.dftracer_mode = true;
        config.no_sleep = true;
        config.maintain_timing = false;
        config.use_call_tree = true;
        config.hierarchical_replay = false;

        ReplayEngine engine(std::move(config));

        auto start_time = dstd::steady_now();
        ReplayResult result = engine.replay_with_call_tree(trace_dir);
        auto end_time = dstd::steady_now();

        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
            end_time - start_time);

        CHECK(result.total_events > 0);
        CHECK(result.total_nodes > 0);

        std::cout << "Call tree replay: " << result.total_nodes << " nodes, "
                  << result.executed_events << " executed in "
                  << duration.count() << " ms" << std::endl;
    }
}
