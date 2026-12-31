/* C shim between Blood and DuckDB's C API. Handles are opaque uint64_t values.
 * Functions that can fail return 0 on success, or 1 with a message in `err`. */
#include "duckdb.h"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    duckdb_database db;
    duckdb_connection conn;
} arc_duck;

static int32_t fail(const char *msg, uint8_t *err, size_t cap, uint64_t *len) {
    size_t n = msg ? strlen(msg) : 0;
    if (n > cap) n = cap;
    if (n) memcpy(err, msg, n);
    *len = n;
    return 1;
}

int32_t arc_duck_open(uint64_t *out, uint8_t *err, size_t cap, uint64_t *err_len) {
    arc_duck *h = calloc(1, sizeof *h);
    if (!h) return fail("out of memory", err, cap, err_len);
    char *msg = NULL;
    if (duckdb_open_ext(NULL, &h->db, NULL, &msg) != DuckDBSuccess) {
        int32_t rc = fail(msg, err, cap, err_len);
        duckdb_free(msg);
        free(h);
        return rc;
    }
    if (duckdb_connect(h->db, &h->conn) != DuckDBSuccess) {
        duckdb_close(&h->db);
        free(h);
        return fail("cannot connect", err, cap, err_len);
    }
    *out = (uint64_t)(uintptr_t)h;
    return 0;
}

void arc_duck_close(uint64_t handle) {
    arc_duck *h = (arc_duck *)(uintptr_t)handle;
    if (!h) return;
    duckdb_disconnect(&h->conn);
    duckdb_close(&h->db);
    free(h);
}

/* Runs `sql` and copies the first value as text into `out`; NULL gives length 0. */
int32_t arc_duck_scalar_text(uint64_t handle, const uint8_t *sql, size_t sql_len, uint8_t *out,
                             size_t out_cap, uint64_t *out_len, uint8_t *err, size_t cap,
                             uint64_t *err_len) {
    arc_duck *h = (arc_duck *)(uintptr_t)handle;
    char *text = malloc(sql_len + 1);
    if (!text) return fail("out of memory", err, cap, err_len);
    memcpy(text, sql, sql_len);
    text[sql_len] = 0;
    duckdb_result res;
    int32_t rc = 0;
    if (duckdb_query(h->conn, text, &res) != DuckDBSuccess) {
        rc = fail(duckdb_result_error(&res), err, cap, err_len);
    } else {
        char *v = duckdb_row_count(&res) ? duckdb_value_varchar(&res, 0, 0) : NULL;
        size_t n = v ? strlen(v) : 0;
        if (n > out_cap) {
            rc = fail("value is larger than the output buffer", err, cap, err_len);
        } else {
            if (n) memcpy(out, v, n);
            *out_len = n;
        }
        duckdb_free(v);
    }
    duckdb_destroy_result(&res);
    free(text);
    return rc;
}
