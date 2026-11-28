// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_API_SCENARIO_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_API_SCENARIO_H

/* The state of a C scenario that starts host ops and checks what they give. */
#include <plugins/abi_c_consumers.h>
#include <string.h>

#define DFTRACER_UTILS_TEST_MSG_CAP 256

typedef struct {
    dftu_ctx* ctx;
    const dftu_plugin_host* host;
    const dftu_test_harness* hn;
    char msg[DFTRACER_UTILS_TEST_MSG_CAP];
} scn;

/* Takes the task by address: C leaves the order of argument evaluation open,
 * so a plain `t` could be read before the op call sets it. */
static inline dftu_status finish(scn* s, dftu_status st, dftu_task** t) {
    s->msg[0] = 0;
    if (st < 0) return st;
    return s->hn->run(*t, s->msg, DFTRACER_UTILS_TEST_MSG_CAP);
}

/* Checks the status and, for a failure, that the message names the op. */
static inline int expect_status(scn* s, const char* what, dftu_status got,
                                dftu_status want, const char* in_message) {
    s->hn->expect(what, got == want);
    if (in_message && got == want && got != DFTU_OK)
        s->hn->expect(what, strstr(s->msg, in_message) != NULL);
    return got == want;
}

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_API_SCENARIO_H
