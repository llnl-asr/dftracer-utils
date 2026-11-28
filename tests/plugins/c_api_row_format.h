// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_API_ROW_FORMAT_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_API_ROW_FORMAT_H

/* The parts of a test file format whose rows have the columns id (int64),
 * name (string) and, for a format with three columns, args.v (int64). */
#include <plugins/c_api_plugin_parts.h>
#include <stdio.h>

static const char* const DFTU_TEST_ROW_COLUMNS[] = {"id", "name", "args.v"};

/* The whole file, NUL terminated; the caller frees it. NULL on failure. */
static inline char* dftu_test_read_all(const char* path, int64_t* out_size) {
    FILE* f = fopen(path, "rb");
    if (!f) return NULL;
    if (fseek(f, 0, SEEK_END) != 0) {
        fclose(f);
        return NULL;
    }
    const long size = ftell(f);
    if (size < 0 || fseek(f, 0, SEEK_SET) != 0) {
        fclose(f);
        return NULL;
    }
    char* buf = (char*)malloc((size_t)size + 1);
    if (!buf) {
        fclose(f);
        return NULL;
    }
    const size_t got = fread(buf, 1, (size_t)size, f);
    fclose(f);
    buf[got] = '\0';
    *out_size = (int64_t)got;
    return buf;
}

/* The first member of a format's file struct. */
typedef struct {
    int64_t* ids;
    int32_t* offsets; /* n_rows + 1 into names */
    char* names;
    int64_t names_len;
    int64_t n_rows;
    int64_t chunks;
} dftu_test_rows;

/* Room for `room` rows and name bytes. 0 on failure; free either way. */
static inline int dftu_test_rows_alloc(dftu_test_rows* rows, size_t room) {
    rows->ids = (int64_t*)malloc(sizeof(int64_t) * room);
    rows->offsets = (int32_t*)malloc(sizeof(int32_t) * (room + 1));
    rows->names = (char*)malloc(room);
    return rows->ids && rows->offsets && rows->names;
}

static inline void dftu_test_rows_free(dftu_test_rows* rows) {
    free(rows->ids);
    free(rows->offsets);
    free(rows->names);
}

static inline void dftu_test_rows_add(dftu_test_rows* rows, int64_t id,
                                      const char* name, size_t len) {
    rows->ids[rows->n_rows] = id;
    rows->offsets[rows->n_rows] = (int32_t)rows->names_len;
    memcpy(rows->names + rows->names_len, name, len);
    rows->names_len += (int64_t)len;
    rows->offsets[rows->n_rows + 1] = (int32_t)rows->names_len;
    ++rows->n_rows;
}

static inline dftu_status dftu_test_rows_schema(dftu_ctx* ctx, dftu_schema* out,
                                                int n_columns,
                                                const char* failed) {
    for (int c = 0; c < n_columns; ++c) {
        if (dftu_schema_add_field(out, DFTU_TEST_ROW_COLUMNS[c],
                                  c == 1 ? DFTU_TYPE_STRING : DFTU_TYPE_INT64,
                                  0, 0, NULL, 0, 0, 0) < 0)
            return dftu_fail(ctx, DFTU_E_INVALID, failed);
    }
    return DFTU_OK;
}

static inline dftu_status dftu_test_rows_chunks(dftu_ctx* ctx, void* file,
                                                uint64_t* out) {
    (void)ctx;
    *out = (uint64_t)((const dftu_test_rows*)file)->chunks;
    return DFTU_OK;
}

/* The first member of a format's cursor struct. */
typedef struct {
    const dftu_test_rows* file; /* borrowed: the file outlives its cursors */
    int64_t pos;
    int64_t end;
    int n_columns;
    int columns[3]; /* indices into DFTU_TEST_ROW_COLUMNS */
} dftu_test_row_cursor;

/* A zeroed cursor struct of `size` bytes over a chunk of `file`. */
static inline dftu_status dftu_test_rows_cursor(
    dftu_ctx* ctx, const dftu_test_rows* file, uint64_t chunk, size_t size,
    const char* no_chunk, const char* no_memory, void** out) {
    if ((int64_t)chunk >= file->chunks)
        return dftu_fail(ctx, DFTU_E_INVALID, no_chunk);
    dftu_test_row_cursor* cursor = (dftu_test_row_cursor*)calloc(1, size);
    if (!cursor) return dftu_fail(ctx, DFTU_E_IO, no_memory);
    cursor->file = file;
    *out = cursor;
    return DFTU_OK;
}

/* Applies the projection of `req` over the first `n_all` columns. Frees the
 * cursor on failure. */
static inline dftu_status dftu_test_rows_project(
    dftu_ctx* ctx, dftu_test_row_cursor* cursor, const dftu_scan_request* req,
    int n_all, const char* too_many, const char* unknown) {
    cursor->n_columns = req->n_projection <= 0 ? n_all : req->n_projection;
    if (cursor->n_columns > n_all) {
        free(cursor);
        return dftu_fail(ctx, DFTU_E_INVALID, too_many);
    }
    for (int c = 0; c < cursor->n_columns; ++c) {
        const char* want = req->n_projection <= 0 ? DFTU_TEST_ROW_COLUMNS[c]
                                                  : req->projection[c];
        int found = 0;
        while (found < n_all && strcmp(want, DFTU_TEST_ROW_COLUMNS[found]) != 0)
            ++found;
        if (found == n_all) {
            free(cursor);
            return dftu_fail(ctx, DFTU_E_INVALID, unknown);
        }
        cursor->columns[c] = found;
    }
    return DFTU_OK;
}

/* The rows of one frame, in buffers the caller owns. */
typedef struct {
    int64_t* ids;
    int32_t* offsets;
    char* names;
    int64_t n;
    int64_t names_len;
} dftu_test_frame;

static inline int64_t dftu_test_frame_limit(const dftu_test_row_cursor* cursor,
                                            int64_t max_rows,
                                            int64_t per_frame) {
    const int64_t limit = max_rows > 0 ? max_rows : cursor->end - cursor->pos;
    return limit > per_frame ? per_frame : limit;
}

static inline void dftu_test_frame_add(dftu_test_frame* frame,
                                       const dftu_test_rows* file, int64_t i) {
    const int32_t from = file->offsets[i];
    const int32_t len = file->offsets[i + 1] - from;
    frame->ids[frame->n] = file->ids[i];
    frame->offsets[frame->n] = (int32_t)frame->names_len;
    memcpy(frame->names + frame->names_len, file->names + from, (size_t)len);
    frame->names_len += len;
    frame->offsets[frame->n + 1] = (int32_t)frame->names_len;
    ++frame->n;
}

/* The projected columns of `frame`, with `values` as args.v. */
static inline dftu_status dftu_test_frame_build(
    dftu_ctx* ctx, const dftu_test_row_cursor* cursor,
    const dftu_test_frame* frame, const int64_t* values, const char* no_frame,
    dftu_dataframe** out) {
    const char* names[3];
    dftu_series* columns[3];
    for (int c = 0; c < cursor->n_columns; ++c) {
        const int column = cursor->columns[c];
        names[c] = DFTU_TEST_ROW_COLUMNS[column];
        columns[c] =
            column == 1
                ? dftu_series_new_string(DFTU_TYPE_STRING, frame->offsets,
                                         frame->names, frame->n, NULL)
                : dftu_series_new_flat(DFTU_TYPE_INT64,
                                       column == 0 ? frame->ids : values,
                                       frame->n, NULL);
    }
    *out = dftu_dataframe_new(names, columns, cursor->n_columns);
    if (!*out) return dftu_fail(ctx, DFTU_E_INTERNAL, no_frame);
    return DFTU_OK;
}

/* The file format registry, or NULL when it cannot register a format. */
static inline const dftu_svc_file_formats* dftu_test_file_formats(
    const dftu_plugin_host* h) {
    const dftu_svc_file_formats* formats =
        (const dftu_svc_file_formats*)h->get_service(h->h,
                                                     DFTU_SVC_FILE_FORMATS);
    return formats && formats->register_format ? formats : NULL;
}

/* A format's plugin record: a fold that reads nothing. */
static inline dftu_status dftu_test_format_plugin(dftu_plugin* plugin,
                                                  dftu_plugin** out) {
    return dftu_test_fold_plugin(plugin, dftu_test_null_slice,
                                 dftu_test_ignore_batch, dftu_test_ignore_merge,
                                 NULL, dftu_test_keep, out);
}

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_API_ROW_FORMAT_H
