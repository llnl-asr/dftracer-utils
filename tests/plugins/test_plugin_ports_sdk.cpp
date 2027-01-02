// SPDX-License-Identifier: MIT
// The C++ SDK over the dftu.svc.ports members (plugins/plugin/ports.h):
// `co_await ports.recv(ch, buf)` gives a Result<uint32_t>, Channel<T> carries
// a fixed-size value, and latest and phase calls give Results whose errors
// carry a PortError code. Two folds share one hub, as a scan wires them.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>
#include <dftracer/utils/plugins/host/fold_adapter.h>
#include <dftracer/utils/plugins/host/plugins_internal.h>
#include <dftracer/utils/plugins/host/port_hub.h>
#include <dftracer/utils/plugins/plugin.h>
#include <doctest/doctest.h>
#include <plugins/fold_pair.h>
#include <plugins/slice_callbacks.h>
#include <plugins/test_plugin_common.h>
#include <testing_utilities.h>

#include <cstdint>
#include <cstring>

using namespace dftracer::utils;
using plugins::host::InjectedPlugin;
using plugins::host::PluginFold;
using plugins::host::PortHub;

namespace {

using plugin_test::make_bare_plugin;

struct Reading {
    std::int32_t id;
    double value;
};

// Opens a byte channel and a Reading channel under the given names.
dftu_status open_channels(plugins::Ports& ports, dstd::CStringView q_name,
                          dstd::CStringView readings_name) {
    plugins::ChannelOptions bytes;
    bytes.credits = 2;
    bytes.max_msg_bytes = 8;
    auto q = ports.open(q_name, bytes);
    if (!q) return plugins::status_of(q.error());
    plugins::ChannelOptions fixed;
    fixed.credits = 4;
    fixed.max_msg_bytes = std::uint32_t{sizeof(Reading)};
    auto readings = ports.open(readings_name, fixed);
    if (!readings) return plugins::status_of(readings.error());
    return DFTU_OK;
}

dftu_status declare_owner(dftu_ctx* ctx, const dftu_plugin_host* host) {
    plugins::Ports ports(host, ctx);
    const dftu_status st = open_channels(ports, "q", "readings");
    if (st < 0) return st;
    auto gen = ports.phase_declare("total", plugins::MergeOp::Sum,
                                   plugins::PhaseType::I64);
    if (!gen) return plugins::status_of(gen.error());
    return DFTU_OK;
}

dftu_status declare_reader(dftu_ctx* ctx, const dftu_plugin_host* host) {
    plugins::Ports ports(host, ctx);
    return open_channels(ports, "plugin.owner.q", "plugin.owner.readings");
}

struct Scan : plugin_test::FoldPair {
    Scan() : FoldPair("owner", declare_owner, "reader", declare_reader) {}
};

struct Outcome {
    dstd::Optional<dstd::Error> error;
    std::uint32_t length = 0;
    std::uint32_t needed = 0;
    dstd::String text;
};

plugins::Task recv_into(plugins::Host h, plugins::ChannelId ch,
                        std::uint32_t cap, Outcome* out) {
    plugins::Ports ports = h.ports();
    dstd::String buf(cap, '\0');
    dstd::MutableByteView view(buf.data(), buf.size());
    auto op = ports.recv(ch, view, &out->needed);
    dstd::Result<std::uint32_t> got = co_await op;
    if (!got) {
        out->error = got.error();
    } else {
        out->length = *got;
        out->text = buf.substr(0, *got);
    }
}

plugins::Task send_text(plugins::Host h, plugins::ChannelId ch,
                        dstd::String text, Outcome* out) {
    plugins::Ports ports = h.ports();
    dstd::ByteView view(text.data(), text.size());
    auto op = ports.send(ch, view);
    dstd::Result<void> sent = co_await op;
    if (!sent) out->error = sent.error();
}

plugins::Task send_reading(plugins::Host h, plugins::ChannelId ch,
                           Reading reading, Outcome* out) {
    plugins::Channel<Reading> channel(h.ports(), ch);
    auto op = channel.send(reading);
    dstd::Result<void> sent = co_await op;
    if (!sent) out->error = sent.error();
}

template <class T>
plugins::Task recv_value(plugins::Host h, plugins::ChannelId ch, T* value,
                         Outcome* out) {
    plugins::Channel<T> channel(h.ports(), ch);
    auto op = channel.recv();
    dstd::Result<T> got = co_await op;
    if (!got) {
        out->error = got.error();
    } else {
        *value = *got;
    }
}

// A scan with one channel opened on the first fold's host.
struct OpenedChannel {
    Scan scan;
    test_plugin_common::Ctx ctx;
    plugins::Ports ports;
    plugins::ChannelId id;

    explicit OpenedChannel(dstd::CStringView name)
        : ports(&scan.first->host(), ctx.get()) {
        auto opened = ports.open(name);
        REQUIRE(opened.has_value());
        id = *opened;
    }
};

// Each helper runs one task to completion on its own driver: the sender on the
// first fold's host, the receiver on the second's.
Outcome run_send_text(Scan& scan, plugins::ChannelId ch, dstd::String text) {
    test_plugin_common::TaskDriver driver(scan.first->host());
    Outcome out;
    CHECK(driver.run(send_text(driver.host(), ch, std::move(text), &out)) ==
          DFTU_OK);
    return out;
}

Outcome run_send_reading(Scan& scan, plugins::ChannelId ch, Reading reading) {
    test_plugin_common::TaskDriver driver(scan.first->host());
    Outcome out;
    CHECK(driver.run(send_reading(driver.host(), ch, reading, &out)) ==
          DFTU_OK);
    return out;
}

template <class T>
Outcome run_recv_value(Scan& scan, plugins::ChannelId ch, T* value) {
    test_plugin_common::TaskDriver driver(scan.second->host());
    Outcome out;
    CHECK(driver.run(recv_value<T>(driver.host(), ch, value, &out)) == DFTU_OK);
    return out;
}

// A message of the wrong size is refused with TooBig that names both sizes.
void check_size_mismatch(const Outcome& bad, dstd::StringView first_size,
                         dstd::StringView second_size) {
    REQUIRE(bad.error.has_value());
    CHECK(bad.error->is_code(plugins::PortError::TooBig));
    CHECK(bad.error->message().find(first_size) != dstd::String::npos);
    CHECK(bad.error->message().find(second_size) != dstd::String::npos);
}

// Sends a message of the wrong size, then reads it as T: the read is refused.
template <class T>
void check_wrong_size_refused(OpenedChannel& c, dstd::String text, T* value,
                              dstd::StringView first_size,
                              dstd::StringView second_size) {
    const Outcome sent = run_send_text(c.scan, c.id, std::move(text));
    CHECK_FALSE(sent.error.has_value());
    check_size_mismatch(run_recv_value(c.scan, c.id, value), first_size,
                        second_size);
}

}  // namespace

TEST_CASE("sdk: co_await recv gives the length, and TooBig reports the size") {
    Scan scan;
    test_plugin_common::TaskDriver send_driver(scan.first->host());
    test_plugin_common::TaskDriver short_driver(scan.second->host());
    test_plugin_common::TaskDriver whole_driver(scan.second->host());

    test_plugin_common::Ctx ctx;
    plugins::Ports ports(&scan.first->host(), ctx.get());
    auto q = ports.open("q");
    REQUIRE(q.has_value());

    Outcome sent;
    CHECK(send_driver.run(send_text(send_driver.host(), *q, "abcd", &sent)) ==
          DFTU_OK);
    CHECK_FALSE(sent.error.has_value());

    Outcome tight;
    CHECK(short_driver.run(recv_into(short_driver.host(), *q, 2, &tight)) ==
          DFTU_OK);
    REQUIRE(tight.error.has_value());
    CHECK(tight.error->is_code(plugins::PortError::TooBig));
    CHECK(tight.needed == 4);

    Outcome whole;
    CHECK(whole_driver.run(recv_into(whole_driver.host(), *q, 8, &whole)) ==
          DFTU_OK);
    CHECK_FALSE(whole.error.has_value());
    CHECK(whole.length == 4);
    CHECK(whole.text == "abcd");
}

TEST_CASE("sdk: a send over max_msg_bytes is a TooBig error") {
    OpenedChannel c("q");
    test_plugin_common::TaskDriver driver(c.scan.first->host());
    Outcome sent;
    CHECK(driver.run(send_text(driver.host(), c.id, "0123456789", &sent)) ==
          DFTU_OK);
    REQUIRE(sent.error.has_value());
    CHECK(sent.error->is_code(plugins::PortError::TooBig));
}

TEST_CASE("sdk: try_send reports Full once the credits are used") {
    OpenedChannel c("q");
    const dstd::ByteView one("x", 1);
    CHECK(c.ports.try_send(c.id, one).has_value());
    CHECK(c.ports.try_send(c.id, one).has_value());
    auto full = c.ports.try_send(c.id, one);
    REQUIRE_FALSE(full.has_value());
    CHECK(full.error().is_code(plugins::PortError::Full));
}

TEST_CASE("sdk: Channel<T> carries a fixed-size value and ends with Closed") {
    OpenedChannel c("readings");

    const Outcome sent = run_send_reading(c.scan, c.id, Reading{7, 2.5});
    CHECK_FALSE(sent.error.has_value());
    REQUIRE(c.ports.close(c.id).has_value());

    Reading got{};
    const Outcome first = run_recv_value(c.scan, c.id, &got);
    CHECK_FALSE(first.error.has_value());
    CHECK(got.id == 7);
    CHECK(got.value == doctest::Approx(2.5));

    const Outcome end = run_recv_value(c.scan, c.id, &got);
    REQUIRE(end.error.has_value());
    CHECK(end.error->is_code(plugins::PortError::Closed));
}

TEST_CASE("sdk: latest is NotReady before the first set") {
    Scan scan;
    test_plugin_common::Ctx ctx;
    plugins::Ports setter(&scan.first->host(), ctx.get());
    plugins::Ports getter(&scan.second->host(), ctx.get());
    char buf[8];
    const dstd::MutableByteView view(buf, sizeof buf);
    auto early = getter.latest_get("plugin.owner.hint", view);
    REQUIRE_FALSE(early.has_value());
    CHECK(early.error().is_code(plugins::PortError::NotReady));

    auto first = setter.latest_set("hint", dstd::ByteView("ab", 2));
    auto second = setter.latest_set("hint", dstd::ByteView("xyz", 3));
    REQUIRE(first.has_value());
    REQUIRE(second.has_value());
    CHECK(*first == 1);
    CHECK(*second == 2);
    auto got = getter.latest_get("plugin.owner.hint", view);
    REQUIRE(got.has_value());
    CHECK(got->generation == 2);
    CHECK(got->size == 3);
    CHECK(dstd::String(buf, got->size) == "xyz");
}

TEST_CASE("sdk: phase results merge and seal") {
    Scan scan;
    test_plugin_common::Ctx ctx;
    plugins::Ports owner(&scan.first->host(), ctx.get());
    plugins::Ports reader(&scan.second->host(), ctx.get());
    const std::int64_t parts[3] = {4, 5, -1};
    for (const std::int64_t part : parts) {
        const dstd::ByteView data(reinterpret_cast<const char*>(&part), 8);
        CHECK(owner
                  .phase_contribute("total", 1, plugins::MergeOp::Sum,
                                    plugins::PhaseType::I64, data)
                  .has_value());
    }
    std::int64_t total = 0;
    const dstd::MutableByteView out(reinterpret_cast<char*>(&total), 8);
    auto open = reader.phase_result("plugin.owner.total", 1, out);
    REQUIRE_FALSE(open.has_value());
    CHECK(open.error().is_code(plugins::PortError::NotReady));
    REQUIRE(owner.phase_seal("total", 1).has_value());
    auto sealed = reader.phase_result("plugin.owner.total", 1, out);
    REQUIRE(sealed.has_value());
    CHECK(*sealed == 8);
    CHECK(total == 8);
    const dstd::ByteView late(reinterpret_cast<const char*>(&total), 8);
    auto after = owner.phase_contribute("total", 1, plugins::MergeOp::Sum,
                                        plugins::PhaseType::I64, late);
    REQUIRE_FALSE(after.has_value());
    CHECK(after.error().is_code(plugins::PortError::Closed));
}

TEST_CASE(
    "sdk: Channel<T> drops a message shorter than T and names both sizes") {
    OpenedChannel c("readings");

    Reading got{-1, -1.0};
    check_wrong_size_refused(c, "abcd", &got, "4 bytes", "16 bytes");
    CHECK(got.id == -1);

    // The wrong message is gone, so the next value comes through.
    run_send_reading(c.scan, c.id, Reading{3, 1.5});
    const Outcome next = run_recv_value(c.scan, c.id, &got);
    CHECK_FALSE(next.error.has_value());
    CHECK(got.id == 3);
}

TEST_CASE("sdk: Channel<T> drops a message longer than T and keeps flowing") {
    OpenedChannel c("q");

    std::int32_t value = -1;
    check_wrong_size_refused(c, "12345678", &value, "8 bytes", "4 bytes");

    run_send_text(c.scan, c.id, "wxyz");
    const Outcome next = run_recv_value(c.scan, c.id, &value);
    CHECK_FALSE(next.error.has_value());
    std::int32_t expect = 0;
    std::memcpy(&expect, "wxyz", 4);
    CHECK(value == expect);
}
