// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/domains/server/cancel.h>
#include <doctest/doctest.h>
#include <sockets.h>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

TEST_SUITE("CancelToken") {
    TEST_CASE("default token is never cancelled") {
        CancelToken t;
        CHECK_FALSE(t.cancelled());
        CHECK_FALSE(static_cast<bool>(t));
        t.cancel();  // no-op, must not crash
        CHECK_FALSE(t.cancelled());
    }

    TEST_CASE("registered token flips via registry by id") {
        CancelRegistry reg;
        auto t = reg.create("req-1");
        CHECK(static_cast<bool>(t));
        CHECK_FALSE(t.cancelled());

        CHECK(reg.cancel("req-1"));
        CHECK(t.cancelled());
    }

    TEST_CASE("cancel of unknown id returns false") {
        CancelRegistry reg;
        CHECK_FALSE(reg.cancel("nope"));
        CHECK_FALSE(reg.cancel(""));
    }

    TEST_CASE("copies share the flag") {
        CancelRegistry reg;
        auto a = reg.create("r");
        CancelToken b = a;
        reg.cancel("r");
        CHECK(a.cancelled());
        CHECK(b.cancelled());
    }

    TEST_CASE("empty id yields unregistered but usable token") {
        CancelRegistry reg;
        auto t = reg.create("");
        CHECK(static_cast<bool>(t));
        CHECK(reg.size() == 0);
        t.cancel();
        CHECK(t.cancelled());
    }

    TEST_CASE("remove unregisters and size tracks in-flight") {
        CancelRegistry reg;
        reg.create("a");
        reg.create("b");
        CHECK(reg.size() == 2);
        reg.remove("a");
        CHECK(reg.size() == 1);
        CHECK_FALSE(reg.cancel("a"));
        CHECK(reg.cancel("b"));
    }

    TEST_CASE("direct cancel on token works without registry") {
        CancelRegistry reg;
        auto t = reg.create("x");
        t.cancel();
        CHECK(t.cancelled());
    }

    TEST_CASE("token detects peer disconnect via socket probe") {
        dftu_utils_test::SocketPair ends;

        CancelRegistry reg;
        auto t = reg.create("d", ends.server.get());
        CHECK_FALSE(t.cancelled());  // peer still connected

        ends.client.reset();         // client goes away

        // The probe is throttled to every 16th check; poll a few dozen times.
        bool detected = false;
        for (int i = 0; i < 64 && !detected; ++i) detected = t.cancelled();
        CHECK(detected);
    }

    TEST_CASE("connected peer with no data is not cancelled") {
        dftu_utils_test::SocketPair ends;

        CancelRegistry reg;
        auto t = reg.create("d", ends.server.get());
        bool any = false;
        for (int i = 0; i < 64; ++i) any = any || t.cancelled();
        CHECK_FALSE(any);
    }
}
