// SPDX-License-Identifier: MIT
/* Test-only plugin exercising the file format service (dftu.svc.file_formats,
 * dftu_file_format_vt). It registers one format, "toy_format.rows":
 *
 *   TOY1
 *   <int64 id> <text name>
 *   ...
 *
 * Two chunks (the first half of the rows, then the rest), a projection that
 * keeps only the columns the caller asked for, and `id > literal` absorbed at
 * scan time and voted DFTU_PUSHED_EXACT.
 *
 * Two failure modes, so the test can drive an error out of each callback whose
 * message must reach the caller:
 *   - a first line of FAIL fails open();
 *   - a row named SCANFAIL fails scan() of the chunk that holds it.
 *
 * The factory also probes the registration name gate (host-reserved namespace
 * and a duplicate name) and exports toy_format_gate_ok() so the test can read
 * whether every probe behaved as documented.
 */

#include <plugins/c_api_row_format.h>

#define TOY_MAGIC "TOY1"
#define TOY_FAIL_MAGIC "FAIL"
#define TOY_VOTE_MAGIC "TOYV"
#define TOY_SCAN_FAIL_NAME "SCANFAIL"
#define TOY_ROWS_PER_FRAME 64
#define TOY_NAME_BYTES (TOY_ROWS_PER_FRAME * 32)

struct ToyFile {
    dftu_test_rows rows;
    int vary_votes; /* chunk 1 votes its filters differently from chunk 0 */
};

static int gate_ok = 0;
/* Counters the test reads through toy_format_stats: cursors made and destroyed,
 * files opened and closed, format states destroyed. */
static int64_t stat_made = 0;
static int64_t stat_killed = 0;
static int64_t stat_opened = 0;
static int64_t stat_closed = 0;
static int64_t stat_destroyed = 0;
static dftu_plugin plugin;

static void toy_close(void* file);

/* The next non-empty line of `buf` from `*pos`, NUL terminated in place. */
static char* next_line(char* buf, int64_t size, int64_t* pos) {
    while (*pos < size) {
        const int64_t start = *pos;
        while (*pos < size && buf[*pos] != '\n') ++*pos;
        int64_t end = *pos;
        if (*pos < size) ++*pos;
        if (end > start && buf[end - 1] == '\r') --end;
        buf[end] = '\0';
        if (end > start) return buf + start;
    }
    return NULL;
}

static dftu_status toy_open(dftu_ctx* ctx, void* unused_self, const char* path,
                            void** out) {
    (void)unused_self;
    int64_t size = 0;
    char* buf = path ? dftu_test_read_all(path, &size) : NULL;
    if (!buf)
        return dftu_fail(ctx, DFTU_E_IO, "toy_format: cannot read the file");

    int64_t pos = 0;
    const char* magic = next_line(buf, size, &pos);
    const size_t toy_len = strlen(TOY_MAGIC);
    const size_t vote_len = strlen(TOY_VOTE_MAGIC);
    const int is_toy = magic && strncmp(magic, TOY_MAGIC, toy_len) == 0;
    const int is_vote = magic && strncmp(magic, TOY_VOTE_MAGIC, vote_len) == 0;
    if (!is_toy && !is_vote) {
        const int fail = magic && strncmp(magic, TOY_FAIL_MAGIC,
                                          strlen(TOY_FAIL_MAGIC)) == 0;
        free(buf);
        if (fail)
            return dftu_fail(ctx, DFTU_E_IO,
                             "toy_format: the file's first line says FAIL");
        return dftu_fail(ctx, DFTU_E_INVALID, "toy_format: no TOY1 magic");
    }

    struct ToyFile* file = (struct ToyFile*)calloc(1, sizeof(*file));
    if (!file) {
        free(buf);
        return dftu_fail(ctx, DFTU_E_IO, "toy_format: out of memory");
    }
    if (!dftu_test_rows_alloc(&file->rows, (size_t)size + 1)) {
        toy_close(file);
        free(buf);
        return dftu_fail(ctx, DFTU_E_IO, "toy_format: out of memory");
    }

    const char* line;
    while ((line = next_line(buf, size, &pos)) != NULL) {
        char* end = NULL;
        const long long id = strtoll(line, &end, 10);
        if (end == line || (*end != ' ' && *end != '\t')) {
            toy_close(file);
            free(buf);
            return dftu_fail(
                ctx, DFTU_E_INVALID,
                "toy_format: a row does not start with an integer");
        }
        while (*end == ' ' || *end == '\t') ++end;
        dftu_test_rows_add(&file->rows, (int64_t)id, end, strlen(end));
    }
    free(buf);
    file->rows.chunks = file->rows.n_rows == 0 ? 1 : 2;
    file->vary_votes = is_vote;
    ++stat_opened;
    *out = file;
    return DFTU_OK;
}

static dftu_status toy_schema(dftu_ctx* ctx, void* unused_file,
                              dftu_schema* out) {
    (void)unused_file;
    return dftu_test_rows_schema(ctx, out, 2,
                                 "toy_format: cannot declare its schema");
}

static dftu_status toy_chunk_stats(dftu_ctx* unused_ctx, void* handle,
                                   uint64_t chunk, dftu_chunk_stats* out) {
    (void)unused_ctx;
    const dftu_test_rows* file = (const dftu_test_rows*)handle;
    const int64_t half = (file->n_rows + 1) / 2;
    if (chunk == 0)
        out->rows = half;
    else if (chunk == 1)
        out->rows = file->n_rows - half;
    else
        out->rows = -1;
    return DFTU_OK;
}

struct ToyCursor {
    dftu_test_row_cursor rows;
    int has_filter;
    int64_t threshold;
};

static dftu_status toy_next(dftu_ctx* ctx, void* self, int64_t max_rows,
                            dftu_dataframe** out, dftu_task** unused_task) {
    (void)unused_task;
    struct ToyCursor* cursor = (struct ToyCursor*)self;
    const dftu_test_rows* file = cursor->rows.file;

    int64_t ids[TOY_ROWS_PER_FRAME];
    int32_t offsets[TOY_ROWS_PER_FRAME + 1];
    char names[TOY_NAME_BYTES];
    dftu_test_frame frame = {ids, offsets, names, 0, 0};
    const int64_t limit =
        dftu_test_frame_limit(&cursor->rows, max_rows, TOY_ROWS_PER_FRAME);

    while (cursor->rows.pos < cursor->rows.end && frame.n < limit) {
        const int64_t i = cursor->rows.pos++;
        const int32_t from = file->offsets[i];
        const int32_t len = file->offsets[i + 1] - from;
        if (len == (int32_t)strlen(TOY_SCAN_FAIL_NAME) &&
            memcmp(file->names + from, TOY_SCAN_FAIL_NAME, (size_t)len) == 0)
            return dftu_fail(ctx, DFTU_E_IO,
                             "toy_format: a row's name says SCANFAIL");
        if (cursor->has_filter && file->ids[i] <= cursor->threshold) continue;
        dftu_test_frame_add(&frame, file, i);
    }

    if (frame.n == 0) {
        *out = NULL;
        return DFTU_END;
    }
    return dftu_test_frame_build(ctx, &cursor->rows, &frame, NULL,
                                 "toy_format: no frame", out);
}

static void toy_cursor_destroy(void* self) {
    ++stat_killed;
    free(self);
}

static const dftu_cursor_vt TOY_CURSOR_VT = {
    .struct_size = sizeof(dftu_cursor_vt),
    .next = toy_next,
    .destroy = toy_cursor_destroy};

static dftu_status toy_scan(dftu_ctx* ctx, void* handle, uint64_t chunk,
                            const dftu_plugin_host* unused_host,
                            const dftu_scan_request* req, int32_t* out_pushed,
                            void** out_cursor_self,
                            const dftu_cursor_vt** out_vt) {
    (void)unused_host;
    const struct ToyFile* file = (const struct ToyFile*)handle;
    void* opened = NULL;
    dftu_status st = dftu_test_rows_cursor(
        ctx, &file->rows, chunk, sizeof(struct ToyCursor),
        "toy_format: no such chunk", "toy_format: out of memory", &opened);
    if (st < 0) return st;
    struct ToyCursor* cursor = (struct ToyCursor*)opened;
    const int64_t half = (file->rows.n_rows + 1) / 2;
    cursor->rows.pos = chunk == 0 ? 0 : half;
    cursor->rows.end = chunk == 0 ? half : file->rows.n_rows;
    st = dftu_test_rows_project(ctx, &cursor->rows, req, 2,
                                "toy_format: it has only two columns",
                                "toy_format: no column other than id and name");
    if (st < 0) return st;

    /* One filter kind: `id > <int literal>`, column 0 in the declared order. */
    if (req->n_filters > 1) {
        free(cursor);
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED,
                         "toy_format: at most one filter");
    }
    for (int32_t f = 0; f < req->n_filters; ++f) {
        int32_t column = -1;
        int32_t cmp = 0;
        dftu_scalar rhs;
        memset(&rhs, 0, sizeof(rhs));
        if (!dftu_expr_as_col_cmp(req->filters[f], &column, &cmp, &rhs) ||
            column != 0 || cmp != DFTU_CMP_GT ||
            rhs.kind != DFTU_SCALAR_TAG_I64) {
            free(cursor);
            return dftu_fail(ctx, DFTU_E_UNSUPPORTED,
                             "toy_format: only `id > <int>` is absorbed");
        }
        cursor->has_filter = 1;
        cursor->threshold = rhs.value.i;
        /* A TOYV file's chunk 1 disagrees with chunk 0 on purpose. */
        out_pushed[f] = (file->vary_votes && chunk == 1) ? DFTU_PUSHED_NO
                                                         : DFTU_PUSHED_EXACT;
    }

    ++stat_made;
    *out_cursor_self = cursor;
    *out_vt = &TOY_CURSOR_VT;
    return DFTU_OK;
}

static void toy_close(void* handle) {
    struct ToyFile* file = (struct ToyFile*)handle;
    if (!file) return;
    ++stat_closed;
    dftu_test_rows_free(&file->rows);
    free(file);
}

static void toy_destroy(void* self) {
    (void)self;
    ++stat_destroyed;
}

/* 90 on its own magic. FAIL is claimed too, so open() reports it rather than
 * the engine reporting that no format claims the file. TOYV is claimed so the
 * test can drive a chunk that votes its filters differently. */
static int32_t toy_probe(void* unused_self, const uint8_t* head, uint64_t n,
                         const char* unused_path) {
    (void)unused_self;
    (void)unused_path;
    static const char* const magics[] = {TOY_MAGIC, TOY_FAIL_MAGIC,
                                         TOY_VOTE_MAGIC};
    for (size_t i = 0; i < sizeof(magics) / sizeof(magics[0]); ++i) {
        const size_t len = strlen(magics[i]);
        if (n >= len && memcmp(head, magics[i], len) == 0) return 90;
    }
    return 0;
}

static const dftu_file_format_vt TOY_FORMAT_VT = {
    .struct_size = sizeof(dftu_file_format_vt),
    .extensions = NULL,
    .probe = toy_probe,
    .open = toy_open,
    .schema = toy_schema,
    .chunks = dftu_test_rows_chunks,
    .chunk_stats = toy_chunk_stats,
    .scan = toy_scan,
    .close = toy_close,
    .destroy = toy_destroy};

/* 10 on the same magic toy_probe scores 90 on, and its open() is a trap: the
 * engine must pick the higher score. */
static int32_t toy_low_probe(void* unused_self, const uint8_t* head, uint64_t n,
                             const char* unused_path) {
    return toy_probe(unused_self, head, n, unused_path) == 0 ? 0 : 10;
}

static dftu_status toy_low_open(dftu_ctx* ctx, void* unused_self,
                                const char* unused_path, void** unused_file) {
    (void)unused_self;
    (void)unused_path;
    (void)unused_file;
    return dftu_fail(ctx, DFTU_E_INTERNAL,
                     "toy_format.low: it must never be chosen");
}

static const dftu_file_format_vt TOY_LOW_VT = {
    .struct_size = sizeof(dftu_file_format_vt),
    .extensions = NULL,
    .probe = toy_low_probe,
    .open = toy_low_open,
    .schema = toy_schema,
    .chunks = dftu_test_rows_chunks,
    .chunk_stats = toy_chunk_stats,
    .scan = toy_scan,
    .close = toy_close,
    .destroy = toy_destroy};

DFTU_PLUGIN_EXPORT int toy_format_gate_ok(void);
DFTU_PLUGIN_EXPORT void toy_format_stats(int64_t* out);

DFTU_PLUGIN_EXPORT int toy_format_gate_ok(void) { return gate_ok; }

/* {made, killed, opened, closed, destroyed}: what the test counts to see that
 * every cursor, file and format state is released exactly once. */
DFTU_PLUGIN_EXPORT void toy_format_stats(int64_t* out) {
    out[0] = stat_made;
    out[1] = stat_killed;
    out[2] = stat_opened;
    out[3] = stat_closed;
    out[4] = stat_destroyed;
}

DFTU_PLUGIN_INFO("toy_format", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* unused_config,
                                               dftu_plugin** out) {
    (void)unused_config;
    const dftu_svc_file_formats* formats = dftu_test_file_formats(h);
    if (!formats || !formats->register_sink)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no file format registry");

    const dftu_status registered = formats->register_format(
        ctx, h->h, "toy_format.rows", &TOY_FORMAT_VT, NULL);
    /* A second format on the same file that scores lower: the engine must pick
     * the 90 above and never call its open(). */
    const dftu_status low = formats->register_format(
        ctx, h->h, "toy_format.low", &TOY_LOW_VT, NULL);
    /* Host-reserved namespace and a duplicate name must both be refused. */
    const int reserved = formats->register_format(ctx, h->h, "dftu.reserved",
                                                  &TOY_FORMAT_VT, NULL) < 0;
    const int duplicate = formats->register_format(ctx, h->h, "toy_format.rows",
                                                   &TOY_FORMAT_VT, NULL) < 0;
    gate_ok = registered >= 0 && low >= 0 && reserved && duplicate;

    dftu_test_format_plugin(&plugin, out);
    return registered;
}
