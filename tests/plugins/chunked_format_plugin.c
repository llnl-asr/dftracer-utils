// SPDX-License-Identifier: MIT
/* Test-only plugin for the chunk_token callback of the file format service
 * (dftu_file_format_vt) and the index a format's file gets. It registers two
 * formats:
 *
 *   <plugin>.rows   a file of rows, CHUNK_ROWS rows to a chunk, with a token
 *                   per chunk: the byte offset of the chunk's first row;
 *   <plugin>.plain  the same rows, whose chunks have no token (chunk_token is
 *                   NULL), so its file is one chunk to the index.
 *
 * Its columns are id (int64), name (string) and args.v (int64, 10 * id).
 * A file is one row per line, either `<int64 id> <text name>` or the JSON line
 * {"id":<int64>,"name":"<text>"}, after an optional first line of CHK1 (rows)
 * or PLN1 (plain). A file with no magic line whose first line is a JSON row is
 * claimed by .rows, so one file can change owner between the built-in JSON
 * reader and this format. Frames carry FRAME_ROWS rows, so a chunk is several
 * frames. A filter is voted DFTU_PUSHED_NO: the engine applies it.
 *
 * Compiled twice: as `chunked_format`, and as `chunked_alt` (CHUNKED_FORMAT_ALT
 * defined), whose rows format also claims CHK1 files, so a test can change a
 * file's owner by loading the other build.
 *
 * The rows format has an explain hook (the filters and chunk rows of a scan)
 * and counts `chunks` (scans opened) and `rows` (rows framed); the plain format
 * has neither, so a test sees a format with no hook beside one with it.
 *
 * chunked_format_scan_log() reports the chunks scan() opened since the last
 * chunked_format_reset(), in order, so a test can see which chunks a scan read,
 * and chunked_format_open_count() the files open() was called on.
 */

#include <plugins/c_api_row_format.h>

#ifdef CHUNKED_FORMAT_ALT
#define PLUGIN_NAME "chunked_alt"
#else
#define PLUGIN_NAME "chunked_format"
#endif

#define CHUNK_ROWS 4
#define FRAME_ROWS 3
#define NAME_BYTES 64
#define SCAN_LOG_CAP 256

struct File {
    dftu_test_rows rows;
    int64_t* row_start; /* byte offset of each row's line */
};

static dftu_plugin plugin;
static int64_t scan_log[SCAN_LOG_CAP];
static int64_t scan_count = 0;
static int64_t open_count = 0;

static void file_close(void* handle) {
    struct File* file = (struct File*)handle;
    if (!file) return;
    dftu_test_rows_free(&file->rows);
    free(file->row_start);
    free(file);
}

/* Parses one row of `line` into `id` and `name` (NAME_BYTES room). */
static int parse_row(const char* line, long long* id, char* name) {
    if (line[0] == '{') {
        return sscanf(line, "{\"id\":%lld,\"name\":\"%63[^\"]\"}", id, name) ==
               2;
    }
    return sscanf(line, "%lld %63s", id, name) == 2;
}

static dftu_status file_open(dftu_ctx* ctx, void* unused_self, const char* path,
                             void** out) {
    (void)unused_self;
    int64_t size = 0;
    char* buf = path ? dftu_test_read_all(path, &size) : NULL;
    if (!buf)
        return dftu_fail(ctx, DFTU_E_IO,
                         "chunked_format: cannot read the file");
    ++open_count;

    struct File* file = (struct File*)calloc(1, sizeof(*file));
    const size_t room = (size_t)size + 1;
    int allocated = 0;
    if (file) {
        file->row_start = (int64_t*)malloc(sizeof(int64_t) * room);
        allocated = dftu_test_rows_alloc(&file->rows, room);
    }
    if (!file || !allocated || !file->row_start) {
        file_close(file);
        free(buf);
        return dftu_fail(ctx, DFTU_E_IO, "chunked_format: out of memory");
    }

    int64_t pos = 0;
    while (pos < size) {
        const int64_t start = pos;
        while (pos < size && buf[pos] != '\n') ++pos;
        buf[pos] = '\0';
        char* line = buf + start;
        if (pos < size) ++pos;
        if (*line == '\0') continue;
        if (strncmp(line, "CHK1", 4) == 0 || strncmp(line, "PLN1", 4) == 0)
            continue;
        long long id = 0;
        char name[NAME_BYTES];
        if (!parse_row(line, &id, name)) {
            file_close(file);
            free(buf);
            return dftu_fail(ctx, DFTU_E_INVALID,
                             "chunked_format: a row is malformed");
        }
        file->row_start[file->rows.n_rows] = start;
        dftu_test_rows_add(&file->rows, (int64_t)id, name, strlen(name));
    }
    free(buf);
    file->rows.chunks = file->rows.n_rows == 0
                            ? 1
                            : (file->rows.n_rows + CHUNK_ROWS - 1) / CHUNK_ROWS;
    *out = file;
    return DFTU_OK;
}

static dftu_status file_schema(dftu_ctx* ctx, void* unused_file,
                               dftu_schema* out) {
    (void)unused_file;
    return dftu_test_rows_schema(ctx, out, 3,
                                 "chunked_format: cannot declare its schema");
}

/* The byte offset of the chunk's first row: the same for the same bytes and
 * rising with the chunk. */
static dftu_status file_chunk_token(dftu_ctx* ctx, void* handle, uint64_t chunk,
                                    uint64_t* token) {
    const struct File* file = (const struct File*)handle;
    if ((int64_t)chunk >= file->rows.chunks)
        return dftu_fail(ctx, DFTU_E_INVALID, "chunked_format: no such chunk");
    *token = file->rows.n_rows == 0
                 ? 0
                 : (uint64_t)file->row_start[(int64_t)chunk * CHUNK_ROWS];
    return DFTU_OK;
}

static dftu_status cursor_next(dftu_ctx* ctx, void* self, int64_t max_rows,
                               dftu_dataframe** out, dftu_task** unused_task) {
    (void)unused_task;
    dftu_test_row_cursor* cursor = (dftu_test_row_cursor*)self;

    int64_t ids[FRAME_ROWS];
    int64_t values[FRAME_ROWS];
    int32_t offsets[FRAME_ROWS + 1];
    char names[FRAME_ROWS * NAME_BYTES];
    dftu_test_frame frame = {ids, offsets, names, 0, 0};
    const int64_t limit = dftu_test_frame_limit(cursor, max_rows, FRAME_ROWS);

    while (cursor->pos < cursor->end && frame.n < limit) {
        const int64_t i = cursor->pos++;
        values[frame.n] = cursor->file->ids[i] * 10;
        dftu_test_frame_add(&frame, cursor->file, i);
    }
    if (frame.n == 0) {
        *out = NULL;
        return DFTU_END;
    }
    dftu_counter(ctx, "rows", frame.n);
    return dftu_test_frame_build(ctx, cursor, &frame, values,
                                 "chunked_format: no frame", out);
}

static void cursor_destroy(void* self) { free(self); }

static const dftu_cursor_vt CURSOR_VT = {.struct_size = sizeof(dftu_cursor_vt),
                                         .next = cursor_next,
                                         .destroy = cursor_destroy};

static dftu_status file_scan(dftu_ctx* ctx, void* handle, uint64_t chunk,
                             const dftu_plugin_host* unused_host,
                             const dftu_scan_request* req,
                             int32_t* unused_pushed, void** out_cursor_self,
                             const dftu_cursor_vt** out_vt) {
    (void)unused_host;
    (void)unused_pushed;
    const struct File* file = (const struct File*)handle;
    void* opened = NULL;
    dftu_status st = dftu_test_rows_cursor(
        ctx, &file->rows, chunk, sizeof(dftu_test_row_cursor),
        "chunked_format: no such chunk", "chunked_format: out of memory",
        &opened);
    if (st < 0) return st;
    dftu_test_row_cursor* cursor = (dftu_test_row_cursor*)opened;
    cursor->pos = (int64_t)chunk * CHUNK_ROWS;
    cursor->end = cursor->pos + CHUNK_ROWS;
    if (cursor->end > file->rows.n_rows) cursor->end = file->rows.n_rows;
    st = dftu_test_rows_project(
        ctx, cursor, req, 3, "chunked_format: it has only three columns",
        "chunked_format: no column other than id, name and args.v");
    if (st < 0) return st;
    if (scan_count < SCAN_LOG_CAP) scan_log[scan_count] = (int64_t)chunk;
    ++scan_count;
    dftu_counter(ctx, "chunks", 1);
    *out_cursor_self = cursor;
    *out_vt = &CURSOR_VT;
    return DFTU_OK;
}

static int starts_with(const uint8_t* head, uint64_t n, const char* text) {
    const size_t len = strlen(text);
    return n >= len && memcmp(head, text, len) == 0;
}

/* A first line that is a JSON row: {"id":. */
static int is_json_rows(const uint8_t* head, uint64_t n) {
    return starts_with(head, n, "{\"id\":");
}

static int32_t rows_probe(void* unused_self, const uint8_t* head, uint64_t n,
                          const char* unused_path) {
    (void)unused_self;
    (void)unused_path;
    if (starts_with(head, n, "CHK1")) return 90;
    return is_json_rows(head, n) ? 80 : 0;
}

static int32_t plain_probe(void* unused_self, const uint8_t* head, uint64_t n,
                           const char* unused_path) {
    (void)unused_self;
    (void)unused_path;
    return starts_with(head, n, "PLN1") ? 90 : 0;
}

static void format_destroy(void* unused_self) { (void)unused_self; }

static dftu_status file_explain(dftu_ctx* unused_ctx, void* unused_handle,
                                const dftu_scan_request* req,
                                const dftu_explain_out* out) {
    char text[32];
    (void)unused_ctx;
    (void)unused_handle;
    snprintf(text, sizeof(text), "%d", (int)req->n_filters);
    out->add(out->self, "filters_offered", 15, text, strlen(text));
    snprintf(text, sizeof(text), "%d", CHUNK_ROWS);
    out->add(out->self, "chunk_rows", 10, text, strlen(text));
    return DFTU_OK;
}

static const dftu_file_format_vt ROWS_VT = {
    .struct_size = sizeof(dftu_file_format_vt),
    .probe = rows_probe,
    .open = file_open,
    .schema = file_schema,
    .chunks = dftu_test_rows_chunks,
    .scan = file_scan,
    .close = file_close,
    .destroy = format_destroy,
    .chunk_token = file_chunk_token,
    .explain = file_explain};

static const dftu_file_format_vt PLAIN_VT = {
    .struct_size = sizeof(dftu_file_format_vt),
    .probe = plain_probe,
    .open = file_open,
    .schema = file_schema,
    .chunks = dftu_test_rows_chunks,
    .scan = file_scan,
    .close = file_close,
    .destroy = format_destroy,
    .chunk_token = NULL};

DFTU_PLUGIN_EXPORT void chunked_format_reset(void);
DFTU_PLUGIN_EXPORT int64_t chunked_format_scan_log(int64_t* out, int64_t cap);
DFTU_PLUGIN_EXPORT int64_t chunked_format_open_count(void);

DFTU_PLUGIN_EXPORT void chunked_format_reset(void) {
    scan_count = 0;
    open_count = 0;
}

/* The files open() was called on since the reset. */
DFTU_PLUGIN_EXPORT int64_t chunked_format_open_count(void) {
    return open_count;
}

/* The chunks scan() opened since the reset, in order; returns how many. */
DFTU_PLUGIN_EXPORT int64_t chunked_format_scan_log(int64_t* out, int64_t cap) {
    int64_t n = scan_count < SCAN_LOG_CAP ? scan_count : SCAN_LOG_CAP;
    if (n > cap) n = cap;
    for (int64_t i = 0; i < n; ++i) out[i] = scan_log[i];
    return n;
}

#ifdef CHUNKED_FORMAT_V2
#define PLUGIN_VERSION "2.0"
#else
#define PLUGIN_VERSION "1.0"
#endif

DFTU_PLUGIN_INFO(PLUGIN_NAME, PLUGIN_VERSION)

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* unused_config,
                                               dftu_plugin** out) {
    (void)unused_config;
    const dftu_svc_file_formats* formats = dftu_test_file_formats(h);
    if (!formats)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no file format registry");

    dftu_status registered = formats->register_format(
        ctx, h->h, PLUGIN_NAME ".rows", &ROWS_VT, NULL);
    if (registered >= 0)
        registered = formats->register_format(ctx, h->h, PLUGIN_NAME ".plain",
                                              &PLAIN_VT, NULL);

    dftu_test_format_plugin(&plugin, out);
    return registered;
}
