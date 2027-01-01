/* C shim between Blood and DuckDB's C API. A database handle is an id that is looked up on each
 * use, so a stale one gives an error. Connection and result handles are pointers: Blood holds them
 * in linear types, which cannot be used after they are freed.
 *
 * Every connection has its own thread. A Blood task submits SQL, then waits on the connection's
 * pipe, so no Blood task slot is held while DuckDB works. The shim copies what it needs from the
 * caller at once: no Blood pointer is kept after a function returns.
 *
 * Functions that can fail return 0, or 1 with the message kept as text for arc_duck_text_*. */
#include "duckdb.h"
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

/* The parser and binder recurse, and the macOS default for a new thread is 512 KiB. */
#define STACK_BYTES (8u * 1024 * 1024)
#define KEPT_VALUE 65536

typedef struct {
    uint8_t *p;
    size_t len, cap;
    bool failed;
} buf;

static void put(buf *b, const void *src, size_t n) {
    if (b->failed || n == 0) return;
    if (n > b->cap - b->len) {
        size_t cap = b->cap ? b->cap : 256;
        while (cap - b->len < n) cap *= 2;
        uint8_t *p = realloc(b->p, cap);
        if (!p) { b->failed = true; return; }
        b->p = p;
        b->cap = cap;
    }
    memcpy(b->p + b->len, src, n);
    b->len += n;
}
static void put_u8(buf *b, uint8_t v) { put(b, &v, 1); }
static void put_u32(buf *b, uint32_t v) {
    uint8_t le[4] = {(uint8_t)v, (uint8_t)(v >> 8), (uint8_t)(v >> 16), (uint8_t)(v >> 24)};
    put(b, le, 4);
}
static void put_text(buf *b, const char *s) {
    size_t n = s ? strlen(s) : 0;
    put_u32(b, (uint32_t)n);
    put(b, s, n);
}

/* --- text handed to Blood in two steps: length, then copy --- */

/* A text is never 0, because 0 means that there is no error. */
static char no_memory[] = "Out of Memory Error: error text";
static uint64_t text_new(const char *s) {
    char *t = strdup(s ? s : "");
    return (uint64_t)(uintptr_t)(t ? t : no_memory);
}
static void text_free(uint64_t t) {
    char *s = (char *)(uintptr_t)t;
    if (s != no_memory) free(s);
}
uint64_t arc_duck_text_len(uint64_t t) { return t ? strlen((char *)(uintptr_t)t) : 0; }
void arc_duck_text_take(uint64_t t, uint8_t *out, size_t cap) {
    char *s = (char *)(uintptr_t)t;
    if (!s) return;
    size_t n = strlen(s);
    if (cap && n) memcpy(out, s, n < cap ? n : cap);
    text_free(t);
}

/* --- databases, connections and the pool --- */

typedef enum { IDLE, SUBMITTED, RUNNING, DONE, QUIT } state;
/* What the connection's thread does next: a statement with its complete result, one whose chunks
 * come later, the next chunk of that one, its end, or the kept statement with a new value. */
typedef enum { RUN, STREAM, FETCH, END, KEPT } job;

typedef struct arc_db arc_db;

typedef struct arc_conn {
    arc_db *db;
    duckdb_connection conn;
    pthread_t thread;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    state st;
    job job;
    char *sql; /* for KEPT the value */
    char *wanted; /* for KEPT: the statement, when it is not the one in `kept_sql` */
    char *kept_sql;
    duckdb_prepared_statement kept; /* stays prepared, with one text as its parameter */
    struct arc_result *stream; /* for FETCH and END; the caller owns it until END */
    struct arc_result *res;
    uint64_t rows; /* of the chunk that FETCH got */
    uint64_t err;
    int fd[2]; /* readable once a statement is done */
    bool roll_back; /* before the next user: a transaction can be open */
    bool pooled;
    bool set_apart; /* goes to `apart` instead of `idle` */
    struct arc_conn *next;
} arc_conn;

struct arc_db {
    uint64_t id;
    struct arc_db *next;
    duckdb_database db;
    pthread_mutex_t mu;
    arc_conn *idle;
    arc_conn *apart; /* idle ones with settings of their own, which nobody waits for */
    uint32_t refs; /* 1 for the owner, 1 for each connection in use */
    uint32_t size, free; /* pooled connections, and how many of them are idle */
    uint64_t waits, waited_ns;
    bool closing;
    int fd[2]; /* one byte for each idle pooled connection */
};

/* One column or nested field. Nodes are in preorder: a node's first child follows it. */
typedef struct {
    duckdb_type type;     /* logical */
    duckdb_type physical; /* storage type of ENUM and DECIMAL */
    uint32_t children;
    uint32_t array_size;
    duckdb_vector vec;
    uint64_t rows;
} node;

typedef struct arc_result {
    duckdb_result r;
    duckdb_data_chunk chunk;
    node *nodes;
    uint32_t count, cap;
    buf types;
    uint64_t given; /* rows handed out so far */
    bool ended;     /* a stream that gives no more chunks */
} arc_result;

static pthread_mutex_t dbs_mu = PTHREAD_MUTEX_INITIALIZER;
static arc_db *dbs; /* open databases */
static uint64_t last_id;

/* The open database with this id, with a reference for the caller, or NULL. */
static arc_db *db_get(uint64_t id) {
    pthread_mutex_lock(&dbs_mu);
    arc_db *db = dbs;
    while (db && db->id != id) db = db->next;
    if (db) {
        pthread_mutex_lock(&db->mu);
        db->refs++;
        pthread_mutex_unlock(&db->mu);
    }
    pthread_mutex_unlock(&dbs_mu);
    return db;
}

static bool make_pipe(int fd[2]) {
    if (pipe(fd) != 0) { fd[0] = fd[1] = -1; return false; }
    for (int i = 0; i < 2; i++) {
        fcntl(fd[i], F_SETFD, FD_CLOEXEC);
        fcntl(fd[i], F_SETFL, O_NONBLOCK);
    }
    return true;
}
static void close_pipe(int fd[2]) {
    for (int i = 0; i < 2; i++) if (fd[i] >= 0) close(fd[i]);
}
static void pipe_put(int fd) {
    uint8_t one = 1;
    while (write(fd, &one, 1) < 0 && errno == EINTR) {}
}
static bool pipe_get(int fd) {
    uint8_t one;
    ssize_t n;
    while ((n = read(fd, &one, 1)) < 0 && errno == EINTR) {}
    return n == 1;
}

/* DuckDB's threads and ours inherit this mask, so SIGTERM always reaches a Blood thread. */
static void block_signals(sigset_t *old) {
    sigset_t s;
    sigfillset(&s);
    sigdelset(&s, SIGSEGV);
    sigdelset(&s, SIGBUS);
    sigdelset(&s, SIGFPE);
    sigdelset(&s, SIGILL);
    sigdelset(&s, SIGABRT);
    sigdelset(&s, SIGTRAP);
    pthread_sigmask(SIG_BLOCK, &s, old);
}

/* A type below this many others is written as DUCKDB_TYPE_INVALID without its children: the readers of
   the description and of the vectors recurse. */
#define MAX_NESTING 64

static bool describe(arc_result *r, duckdb_logical_type t, const char *name, uint32_t depth) {
    if (!t || r->types.failed) return false;
    if (r->count == r->cap) {
        uint32_t cap = r->cap ? r->cap * 2 : 16;
        node *n = realloc(r->nodes, cap * sizeof *n);
        if (!n) return false;
        r->nodes = n;
        r->cap = cap;
    }
    uint32_t at = r->count++;
    node n = {.type = depth > MAX_NESTING + 1 ? DUCKDB_TYPE_INVALID : duckdb_get_type_id(t)};
    n.physical = n.type;
    uint8_t width = 0, scale = 0;
    uint32_t values = 0;
    char *crs = NULL;
    switch (n.type) {
    case DUCKDB_TYPE_DECIMAL:
        width = duckdb_decimal_width(t);
        scale = duckdb_decimal_scale(t);
        n.physical = duckdb_decimal_internal_type(t);
        break;
    case DUCKDB_TYPE_ENUM:
        n.physical = duckdb_enum_internal_type(t);
        values = duckdb_enum_dictionary_size(t);
        break;
    case DUCKDB_TYPE_LIST: n.children = 1; break;
    case DUCKDB_TYPE_MAP: n.children = 2; break;
    case DUCKDB_TYPE_ARRAY:
        n.children = 1;
        n.array_size = (uint32_t)duckdb_array_type_array_size(t);
        break;
    case DUCKDB_TYPE_STRUCT: n.children = (uint32_t)duckdb_struct_type_child_count(t); break;
    /* NULL without one. */
    case DUCKDB_TYPE_GEOMETRY: crs = duckdb_geometry_type_get_crs(t); break;
    default: break;
    }
    r->nodes[at] = n;
    buf *b = &r->types;
    put_u8(b, (uint8_t)n.type);
    put_u8(b, width);
    put_u8(b, scale);
    put_u32(b, n.array_size);
    put_text(b, name);
    put_u32(b, crs ? 1 : values);
    if (crs) put_text(b, crs);
    duckdb_free(crs);
    for (uint32_t i = 0; i < values; i++) {
        char *v = duckdb_enum_dictionary_value(t, i);
        if (!v) return false; /* no memory for the copy */
        put_text(b, v);
        duckdb_free(v);
    }
    put_u32(b, n.children);
    for (uint32_t i = 0; i < n.children; i++) {
        duckdb_logical_type c = NULL;
        char *owned = NULL;
        const char *child = "";
        switch (n.type) {
        case DUCKDB_TYPE_LIST: c = duckdb_list_type_child_type(t); break;
        case DUCKDB_TYPE_ARRAY: c = duckdb_array_type_child_type(t); break;
        case DUCKDB_TYPE_MAP:
            c = i == 0 ? duckdb_map_type_key_type(t) : duckdb_map_type_value_type(t);
            child = i == 0 ? "key" : "value";
            break;
        default:
            c = duckdb_struct_type_child_type(t, i);
            child = owned = duckdb_struct_type_child_name(t, i);
            if (!child) {
                duckdb_destroy_logical_type(&c);
                return false;
            }
        }
        bool ok = describe(r, c, child, depth + 1);
        duckdb_destroy_logical_type(&c);
        duckdb_free(owned);
        if (!ok) return false;
    }
    return !b->failed;
}

uint64_t arc_duck_next(uint64_t h);
uint64_t arc_duck_result_error(uint64_t h);

static void result_destroy(arc_result *r) {
    if (!r) return;
    if (r->chunk) duckdb_destroy_data_chunk(&r->chunk);
    duckdb_destroy_result(&r->r);
    free(r->nodes);
    free(r->types.p);
    free(r);
}

/* Whether the text has a semicolon before its end. One in a literal counts too. */
static bool has_inner_semicolon(const char *sql) {
    const char *s = strchr(sql, ';');
    return s && s[strspn(s, "; \t\r\n")] != 0;
}

static arc_result *run_prepared(duckdb_prepared_statement st, bool stream, uint64_t *err);

/* After one of these no transaction is open that was not open before. EXPLAIN is none of them: EXPLAIN ANALYZE BEGIN
 * opens one. */
static bool opens_nothing(duckdb_prepared_statement st) {
    switch (duckdb_prepared_statement_type(st)) {
    case DUCKDB_STATEMENT_TYPE_SELECT:
    case DUCKDB_STATEMENT_TYPE_SET:
    case DUCKDB_STATEMENT_TYPE_VARIABLE_SET: return true;
    default: return false;
    }
}

/* Runs one statement, to its end unless it is to `stream`, and refuses more than one. DuckDB itself turns a PIVOT without an
 * IN list into several statements, of which the last one has the result. */
static arc_result *run(duckdb_connection conn, const char *sql, bool stream, bool *roll_back, uint64_t *err) {
    duckdb_extracted_statements all = NULL;
    arc_result *r = NULL;
    idx_t n = duckdb_extract_statements(conn, sql, &all);
    if (n == 0) {
        const char *why = duckdb_extract_statements_error(all);
        *err = text_new(why ? why : "Invalid Input Error: no statement");
    } else if (n > 1 && has_inner_semicolon(sql)) {
        *err = text_new("Invalid Input Error: only one statement is allowed");
    } else {
        for (idx_t i = 0; i < n && !*err; i++) {
            duckdb_prepared_statement st = NULL;
            result_destroy(r);
            r = NULL;
            if (duckdb_prepare_extracted_statement(conn, all, i, &st) != DuckDBSuccess) {
                *err = text_new(duckdb_prepare_error(st));
            } else {
                if (!opens_nothing(st)) *roll_back = true;
                r = run_prepared(st, stream && i == n - 1, err);
            }
            if (st) duckdb_destroy_prepare(&st);
        }
    }
    if (all) duckdb_destroy_extracted(&all);
    return r;
}

static arc_result *run_prepared(duckdb_prepared_statement st, bool stream, uint64_t *err) {
    arc_result *r = calloc(1, sizeof *r);
    if (!r) { *err = text_new("Out of Memory Error: result"); return NULL; }
    duckdb_pending_result p = NULL;
    bool ok = false;
    if ((stream ? duckdb_pending_prepared_streaming(st, &p) : duckdb_pending_prepared(st, &p)) != DuckDBSuccess) {
        *err = text_new(duckdb_pending_error(p));
    } else if (duckdb_execute_pending(p, &r->r) != DuckDBSuccess) {
        *err = text_new(duckdb_result_error(&r->r));
    } else {
        ok = true;
        idx_t n = duckdb_column_count(&r->r);
        for (idx_t i = 0; ok && i < n; i++) {
            duckdb_logical_type t = duckdb_column_logical_type(&r->r, i);
            ok = describe(r, t, duckdb_column_name(&r->r, i), 0);
            duckdb_destroy_logical_type(&t);
        }
        if (!ok) *err = text_new("Out of Memory Error: result types");
    }
    if (p) duckdb_destroy_pending(&p);
    if (!ok) { result_destroy(r); return NULL; }
    return r;
}

static void kept_drop(arc_conn *c) {
    if (c->kept) duckdb_destroy_prepare(&c->kept);
    c->kept = NULL;
    free(c->kept_sql);
    c->kept_sql = NULL;
}

/* Runs the kept statement with `value`, and prepares `wanted` in its place first when there is one. After an
 * error it is prepared anew the next time. */
static arc_result *run_kept(arc_conn *c, char *wanted, const char *value, uint64_t *err) {
    if (wanted) {
        kept_drop(c);
        c->kept_sql = wanted;
        if (duckdb_prepare(c->conn, wanted, &c->kept) != DuckDBSuccess) *err = text_new(duckdb_prepare_error(c->kept));
    }
    arc_result *r = NULL;
    if (!*err) {
        if (duckdb_bind_varchar(c->kept, 1, value) != DuckDBSuccess) *err = text_new("Invalid Input Error: the value of the statement");
        else r = run_prepared(c->kept, false, err);
    }
    /* The statement keeps its value until the next one: a long one must not stay in memory with the connection. */
    if (*err || strlen(value) > KEPT_VALUE) kept_drop(c);
    return r;
}

/* The next chunk of a stream: its row count, or 0 at the end or with an error. DuckDB gives no
 * chunk in both cases, and must not be asked again after either. */
static uint64_t stream_next(arc_result *r, uint64_t *err) {
    if (r->ended) { *err = text_new("Invalid Input Error: the stream has ended"); return 0; }
    uint64_t rows = arc_duck_next((uint64_t)(uintptr_t)r);
    if (rows == 0) {
        r->ended = true;
        *err = arc_duck_result_error((uint64_t)(uintptr_t)r);
    }
    return rows;
}

/* Ends a stream, also in its middle. The statement is over only when the connection starts the
 * next one, so this starts one; without a transaction it is an error, which means nothing here. */
static void stream_end(duckdb_connection conn, arc_result *r) {
    duckdb_interrupt(conn);
    result_destroy(r);
    duckdb_query(conn, "ROLLBACK", NULL);
}

static void *conn_main(void *arg) {
    arc_conn *c = arg;
    pthread_mutex_lock(&c->mu);
    for (;;) {
        while (c->st != SUBMITTED && c->st != QUIT) pthread_cond_wait(&c->cv, &c->mu);
        if (c->st == QUIT) break;
        c->st = RUNNING;
        char *sql = c->sql, *wanted = c->wanted;
        c->sql = c->wanted = NULL;
        pthread_mutex_unlock(&c->mu);
        uint64_t err = 0, rows = 0;
        arc_result *r = NULL;
        if (c->job == FETCH) rows = stream_next(c->stream, &err);
        else if (c->job == END) stream_end(c->conn, c->stream);
        else if (c->job == KEPT) r = run_kept(c, wanted, sql, &err);
        else r = run(c->conn, sql, c->job == STREAM, &c->roll_back, &err);
        /* DuckDB ends the transaction of these itself, as far as we know. This is for the case that it does not. */
        if (err || c->job == STREAM) c->roll_back = true;
        free(sql);
        pthread_mutex_lock(&c->mu);
        c->res = r;
        c->rows = rows;
        c->stream = NULL;
        c->err = err;
        c->st = DONE;
        pipe_put(c->fd[1]);
    }
    pthread_mutex_unlock(&c->mu);
    return NULL;
}

static arc_conn *conn_new(arc_db *db, bool pooled) {
    arc_conn *c = calloc(1, sizeof *c);
    if (!c) return NULL;
    c->db = db;
    c->pooled = pooled;
    if (!make_pipe(c->fd)) { free(c); return NULL; }
    if (duckdb_connect(db->db, &c->conn) != DuckDBSuccess) {
        close_pipe(c->fd);
        free(c);
        return NULL;
    }
    pthread_mutex_init(&c->mu, NULL);
    pthread_cond_init(&c->cv, NULL);
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setstacksize(&attr, STACK_BYTES);
    sigset_t old;
    block_signals(&old);
    int rc = pthread_create(&c->thread, &attr, conn_main, c);
    pthread_sigmask(SIG_SETMASK, &old, NULL);
    pthread_attr_destroy(&attr);
    if (rc != 0) {
        duckdb_disconnect(&c->conn);
        pthread_mutex_destroy(&c->mu);
        pthread_cond_destroy(&c->cv);
        close_pipe(c->fd);
        free(c);
        return NULL;
    }
    return c;
}

static void conn_free(arc_conn *c) {
    pthread_mutex_lock(&c->mu);
    c->st = QUIT;
    pthread_cond_signal(&c->cv);
    pthread_mutex_unlock(&c->mu);
    pthread_join(c->thread, NULL);
    result_destroy(c->res);
    text_free(c->err);
    free(c->sql);
    free(c->wanted);
    kept_drop(c);
    duckdb_disconnect(&c->conn);
    pthread_mutex_destroy(&c->mu);
    pthread_cond_destroy(&c->cv);
    close_pipe(c->fd);
    free(c);
}

/* Drops one reference; the last one closes the database. */
static void db_unref(arc_db *db) {
    pthread_mutex_lock(&db->mu);
    bool last = --db->refs == 0;
    pthread_mutex_unlock(&db->mu);
    if (!last) return;
    duckdb_close(&db->db);
    pthread_mutex_destroy(&db->mu);
    close_pipe(db->fd);
    free(db);
}

static void conns_free(arc_conn *c) {
    while (c) {
        arc_conn *next = c->next;
        conn_free(c);
        c = next;
    }
}

static void db_close(arc_db *db) {
    pthread_mutex_lock(&db->mu);
    db->closing = true;
    arc_conn *idle = db->idle, *apart = db->apart;
    db->idle = db->apart = NULL;
    pthread_mutex_unlock(&db->mu);
    conns_free(idle);
    conns_free(apart);
    /* Wakes tasks waiting for a connection: they see `closing`. */
    pipe_put(db->fd[1]);
    db_unref(db);
}

void arc_duck_close(uint64_t id) {
    pthread_mutex_lock(&dbs_mu);
    arc_db **at = &dbs;
    while (*at && (*at)->id != id) at = &(*at)->next;
    arc_db *db = *at;
    if (db) *at = db->next;
    pthread_mutex_unlock(&dbs_mu);
    if (db) db_close(db);
}

/* `config` holds name\0value\0 pairs for options that DuckDB takes only at open. */
int32_t arc_duck_open(const uint8_t *config, size_t config_len, uint32_t connections,
                      uint64_t *out, uint64_t *err) {
    arc_db *db = calloc(1, sizeof *db);
    if (!db) { *err = text_new("Out of Memory Error: database"); return 1; }
    db->fd[0] = db->fd[1] = -1;
    db->refs = 1;
    pthread_mutex_init(&db->mu, NULL);
    duckdb_config cfg = NULL;
    const char *bad = NULL;
    if (duckdb_create_config(&cfg) != DuckDBSuccess) bad = "cannot create the configuration";
    const char *p = (const char *)config, *end = p + config_len;
    while (!bad && p < end) {
        const char *value = p + strlen(p) + 1;
        if (duckdb_set_config(cfg, p, value) != DuckDBSuccess) bad = "invalid startup option";
        p = value + strlen(value) + 1;
    }
    char *msg = NULL;
    if (!bad) {
        sigset_t old;
        block_signals(&old);
        if (duckdb_open_ext(NULL, &db->db, cfg, &msg) != DuckDBSuccess) bad = msg ? msg : "cannot open";
        pthread_sigmask(SIG_SETMASK, &old, NULL);
    }
    if (!bad && !make_pipe(db->fd)) bad = "cannot create a pipe";
    for (uint32_t i = 0; !bad && i < connections; i++) {
        arc_conn *c = conn_new(db, true);
        if (!c) { bad = "cannot start a connection"; break; }
        c->next = db->idle;
        db->idle = c;
        db->size++;
        db->free++;
        pipe_put(db->fd[1]);
    }
    if (bad) *err = text_new(bad);
    duckdb_free(msg);
    if (cfg) duckdb_destroy_config(&cfg);
    if (bad) { db_close(db); return 1; }
    pthread_mutex_lock(&dbs_mu);
    *out = db->id = ++last_id;
    db->next = dbs;
    dbs = db;
    pthread_mutex_unlock(&dbs_mu);
    return 0;
}

/* Readable when a connection may be idle; -1 for a closed database. */
int32_t arc_duck_pool_fd(uint64_t id) {
    arc_db *db = db_get(id);
    if (!db) return -1;
    int32_t fd = db->fd[0];
    db_unref(db);
    return fd;
}

/* An idle pooled connection: 0 with a handle, 1 when none is idle, 2 when the database is closed. */
int32_t arc_duck_try_acquire(uint64_t id, uint64_t *out) {
    arc_db *db = db_get(id);
    if (!db) return 2;
    pthread_mutex_lock(&db->mu);
    int32_t rc = db->closing ? 2 : 1;
    arc_conn *c = db->closing ? NULL : db->idle;
    if (c) {
        db->idle = c->next;
        db->free--;
        c->next = NULL;
        db->refs++;
        pipe_get(db->fd[0]);
        *out = (uint64_t)(uintptr_t)c;
        rc = 0;
    }
    pthread_mutex_unlock(&db->mu);
    db_unref(db);
    return rc;
}

/* One wait for a pooled connection has ended, with or without one. */
void arc_duck_waited(uint64_t id, uint64_t ns) {
    arc_db *db = db_get(id);
    if (!db) return;
    pthread_mutex_lock(&db->mu);
    db->waits++;
    db->waited_ns += ns;
    pthread_mutex_unlock(&db->mu);
    db_unref(db);
}

/* The state of the pool at one moment; all 0 for a closed database. */
void arc_duck_pool_state(uint64_t id, uint64_t *size, uint64_t *idle, uint64_t *waits, uint64_t *waited_ns) {
    *size = *idle = *waits = *waited_ns = 0;
    arc_db *db = db_get(id);
    if (!db) return;
    pthread_mutex_lock(&db->mu);
    *size = db->size;
    *idle = db->free;
    *waits = db->waits;
    *waited_ns = db->waited_ns;
    pthread_mutex_unlock(&db->mu);
    db_unref(db);
}

/* A connection outside the pool. */
int32_t arc_duck_connect(uint64_t id, uint64_t *out, uint64_t *err) {
    arc_db *db = db_get(id); /* the connection keeps this reference */
    if (!db) { *err = text_new("Connection Error: the database is closed"); return 1; }
    arc_conn *c = conn_new(db, false);
    if (!c) {
        *err = text_new("Connection Error: cannot start a connection");
        db_unref(db);
        return 1;
    }
    *out = (uint64_t)(uintptr_t)c;
    return 0;
}

/* From its release on, a connection from arc_duck_connect stays open for arc_duck_take_apart. */
void arc_duck_set_apart(uint64_t h) { ((arc_conn *)(uintptr_t)h)->set_apart = true; }

/* An idle connection that was set apart: 0 with a handle, 1 when there is none. */
int32_t arc_duck_take_apart(uint64_t id, uint64_t *out) {
    arc_db *db = db_get(id);
    if (!db) return 1;
    pthread_mutex_lock(&db->mu);
    arc_conn *c = db->closing ? NULL : db->apart;
    if (c) {
        db->apart = c->next;
        c->next = NULL;
        db->refs++;
        *out = (uint64_t)(uintptr_t)c;
    }
    pthread_mutex_unlock(&db->mu);
    db_unref(db);
    return c ? 0 : 1;
}

/* The connection must be idle: Blood waits for every statement to end. */
void arc_duck_release(uint64_t h) {
    arc_conn *c = (arc_conn *)(uintptr_t)h;
    arc_db *db = c->db;
    /* An open or failed transaction must not reach the next user. Without one this is an error, which costs DuckDB as
     * much as a small query. */
    if (c->roll_back && (c->pooled || c->set_apart)) duckdb_query(c->conn, "ROLLBACK", NULL);
    c->roll_back = false;
    pthread_mutex_lock(&db->mu);
    bool keep = (c->pooled || c->set_apart) && !db->closing;
    if (keep && c->set_apart) {
        /* Without a byte in the pipe: that one wakes the tasks that wait for the pool. */
        c->next = db->apart;
        db->apart = c;
    } else if (keep) {
        c->next = db->idle;
        db->idle = c;
        db->free++;
        pipe_put(db->fd[1]);
    }
    pthread_mutex_unlock(&db->mu);
    if (!keep) conn_free(c);
    db_unref(db);
}

/* --- statements --- */

int32_t arc_duck_conn_fd(uint64_t h) { return ((arc_conn *)(uintptr_t)h)->fd[0]; }

/* Hands a job to the connection's thread. */
static int32_t start(arc_conn *c, job j, char *sql, char *wanted, arc_result *stream, uint64_t *err) {
    pthread_mutex_lock(&c->mu);
    bool idle = c->st == IDLE;
    if (idle) {
        c->job = j;
        c->sql = sql;
        c->wanted = wanted;
        c->stream = stream;
        c->st = SUBMITTED;
        pthread_cond_signal(&c->cv);
    }
    pthread_mutex_unlock(&c->mu);
    if (idle) return 0;
    free(sql);
    free(wanted);
    *err = text_new("Connection Error: the connection is running another statement");
    return 1;
}

/* A C string, which the C API takes: text after a NUL byte would be dropped without a word. */
static char *c_text(const uint8_t *sql, size_t n, uint64_t *err) {
    if (n && memchr(sql, 0, n)) {
        *err = text_new("Invalid Input Error: SQL must not contain a NUL byte");
        return NULL;
    }
    char *text = malloc(n + 1);
    if (!text) { *err = text_new("Out of Memory Error: SQL text"); return NULL; }
    if (n) memcpy(text, sql, n);
    text[n] = 0;
    return text;
}

/* With `stream`, the result has no rows yet: arc_duck_fetch gets them. */
int32_t arc_duck_submit(uint64_t h, const uint8_t *sql, size_t n, int32_t stream, uint64_t *err) {
    char *text = c_text(sql, n, err);
    return text ? start((arc_conn *)(uintptr_t)h, stream ? STREAM : RUN, text, NULL, NULL, err) : 1;
}

/* Runs `sql` with `value` as its only parameter. The connection keeps it prepared until another one comes. */
int32_t arc_duck_submit_kept(uint64_t h, const uint8_t *sql, size_t n, const uint8_t *value, size_t m, uint64_t *err) {
    arc_conn *c = (arc_conn *)(uintptr_t)h;
    char *text = c_text(value, m, err);
    if (!text) return 1;
    pthread_mutex_lock(&c->mu);
    /* While a job runs its thread may change `kept_sql`; `start` refuses then. One task at a time uses a connection,
     * so nothing changes between here and there. */
    bool same = c->st == IDLE && c->kept_sql && strlen(c->kept_sql) == n && !memcmp(c->kept_sql, sql, n);
    pthread_mutex_unlock(&c->mu);
    char *wanted = same ? NULL : c_text(sql, n, err);
    if (!same && !wanted) { free(text); return 1; }
    return start(c, KEPT, text, wanted, NULL, err);
}

/* Moves a stream to its next chunk; arc_duck_collect gives the row count, 0 at the end. */
int32_t arc_duck_fetch(uint64_t h, uint64_t stream, uint64_t *err) {
    return start((arc_conn *)(uintptr_t)h, FETCH, NULL, NULL, (arc_result *)(uintptr_t)stream, err);
}

/* Ends a stream and frees it. arc_duck_interrupt leaves this job alone. */
int32_t arc_duck_end(uint64_t h, uint64_t stream, uint64_t *err) {
    return start((arc_conn *)(uintptr_t)h, END, NULL, NULL, (arc_result *)(uintptr_t)stream, err);
}

/* 1 while the job runs; then 0, with either a result (for a fetch, a row count) or an error, and
 * the connection idle. */
int32_t arc_duck_collect(uint64_t h, uint64_t *res, uint64_t *err) {
    arc_conn *c = (arc_conn *)(uintptr_t)h;
    pthread_mutex_lock(&c->mu);
    bool done = c->st == DONE;
    if (done) {
        *res = c->job == FETCH ? c->rows : (uint64_t)(uintptr_t)c->res;
        *err = c->err;
        c->res = NULL;
        c->err = 0;
        c->st = IDLE;
        pipe_get(c->fd[0]);
    }
    pthread_mutex_unlock(&c->mu);
    return done ? 0 : 1;
}

/* Ends the current statement only, so a late call cannot reach the next one. DuckDB clears the
 * flag when it starts a statement: the caller repeats this until the statement is done. */
void arc_duck_interrupt(uint64_t h) {
    arc_conn *c = (arc_conn *)(uintptr_t)h;
    pthread_mutex_lock(&c->mu);
    if (c->job == END) {
        /* It interrupts by itself, and must run to free the stream. */
    } else if (c->st == RUNNING) {
        duckdb_interrupt(c->conn);
    } else if (c->st == SUBMITTED) {
        free(c->sql);
        free(c->wanted);
        c->sql = c->wanted = NULL;
        c->rows = 0;
        if (c->job == FETCH) c->stream->ended = true;
        c->stream = NULL;
        c->err = text_new("INTERRUPT Error: Interrupted!");
        c->st = DONE;
        pipe_put(c->fd[1]);
    }
    pthread_mutex_unlock(&c->mu);
}

uint64_t arc_duck_now_ns(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000u + (uint64_t)t.tv_nsec;
}

/* For a caller that cannot open a poller. */
void arc_duck_pause(void) {
    struct timespec t = {0, 1000000};
    nanosleep(&t, NULL);
}

/* Numbers of eight bytes to bytes and back, in the order of this machine. The sizes count elements. */
void arc_duck_copy_words(const void *from, size_t words, uint8_t *to, size_t cap) {
    size_t n = words < cap / 8 ? words : cap / 8;
    if (n) memcpy(to, from, n * 8);
}
/* A process that reads files of others leaves no image of its memory on the disk when it crashes. */
void arc_duck_no_core_file(void) {
    struct rlimit none = {0, 0};
    setrlimit(RLIMIT_CORE, &none);
}
void arc_duck_copy_bytes(const uint8_t *from, size_t size, void *to, size_t cap) {
    size_t n = size / 8 < cap ? size / 8 : cap;
    if (n) memcpy(to, from, n * 8);
}

/* --- results --- */

#define RESULT(h) ((arc_result *)(uintptr_t)(h))

void arc_duck_result_free(uint64_t h) { result_destroy(RESULT(h)); }
uint64_t arc_duck_rows_changed(uint64_t h) { return duckdb_rows_changed(&RESULT(h)->r); }
uint64_t arc_duck_types_len(uint64_t h) { return RESULT(h)->types.len; }
void arc_duck_types(uint64_t h, uint8_t *out, size_t cap) {
    buf *b = &RESULT(h)->types;
    if (cap && b->len) memcpy(out, b->p, b->len < cap ? b->len : cap);
}

/* Fills in the vectors of node `at` and its children; returns the node after them. */
static uint32_t bind_node(arc_result *r, uint32_t at, duckdb_vector v, uint64_t rows) {
    node *n = &r->nodes[at];
    n->vec = v;
    n->rows = rows;
    uint32_t next = at + 1;
    if (n->type == DUCKDB_TYPE_LIST) {
        next = bind_node(r, next, duckdb_list_vector_get_child(v), duckdb_list_vector_get_size(v));
    } else if (n->type == DUCKDB_TYPE_MAP) {
        duckdb_vector entries = duckdb_list_vector_get_child(v);
        uint64_t size = duckdb_list_vector_get_size(v);
        next = bind_node(r, next, duckdb_struct_vector_get_child(entries, 0), size);
        next = bind_node(r, next, duckdb_struct_vector_get_child(entries, 1), size);
    } else if (n->type == DUCKDB_TYPE_ARRAY) {
        next = bind_node(r, next, duckdb_array_vector_get_child(v), rows * n->array_size);
    } else if (n->type == DUCKDB_TYPE_STRUCT) {
        uint32_t children = n->children;
        for (uint32_t i = 0; i < children; i++)
            next = bind_node(r, next, duckdb_struct_vector_get_child(v, i), rows);
    }
    return next;
}

/* DuckDB gives no chunk at the end and also when it fails to give one. After a failure the result
 * has an error; 0 when it has none. */
uint64_t arc_duck_result_error(uint64_t h) {
    const char *why = duckdb_result_error(&RESULT(h)->r);
    return why && *why ? text_new(why) : 0;
}

/* The second check: a result is complete before its first chunk, so its row count is final. */
uint64_t arc_duck_result_rows(uint64_t h) { return duckdb_row_count(&RESULT(h)->r); }
uint64_t arc_duck_given(uint64_t h) { return RESULT(h)->given; }

/* Moves to the next chunk and returns its row count; 0 when there is none. */
uint64_t arc_duck_next(uint64_t h) {
    arc_result *r = RESULT(h);
    for (;;) {
        if (r->chunk) duckdb_destroy_data_chunk(&r->chunk);
        r->chunk = duckdb_fetch_chunk(r->r);
        if (!r->chunk) return 0;
        uint64_t rows = duckdb_data_chunk_get_size(r->chunk);
        if (rows == 0) continue;
        uint32_t at = 0;
        for (idx_t i = 0; at < r->count; i++)
            at = bind_node(r, at, duckdb_data_chunk_get_vector(r->chunk, i), rows);
        r->given += rows;
        return rows;
    }
}

uint64_t arc_duck_node_rows(uint64_t h, uint32_t at) { return RESULT(h)->nodes[at].rows; }

static bool is_valid(const uint64_t *mask, uint64_t row) {
    return !mask || (mask[row / 64] >> (row % 64) & 1);
}

/* One byte per row, 1 for a value. Returns the number of NULLs. */
uint64_t arc_duck_validity(uint64_t h, uint32_t at, uint8_t *out, size_t cap) {
    node *n = &RESULT(h)->nodes[at];
    uint64_t *mask = duckdb_vector_get_validity(n->vec);
    uint64_t nulls = 0;
    for (uint64_t i = 0; i < n->rows && i < cap; i++) {
        out[i] = is_valid(mask, i);
        nulls += !out[i];
    }
    return nulls;
}

#define COPY_INTS(T)                                                                               \
    for (uint64_t i = 0; i < rows; i++) out[i] = is_valid(mask, i) ? (int64_t)((T *)data)[i] : 0;  \
    return 0

/* Integers, booleans, dates, times, timestamps, enum indexes and decimals of up to 64 bits.
 * UBIGINT keeps its bits. Returns 1 for any other type. NULL rows are 0. */
int32_t arc_duck_ints(uint64_t h, uint32_t at, int64_t *out, size_t cap) {
    node *n = &RESULT(h)->nodes[at];
    void *data = duckdb_vector_get_data(n->vec);
    uint64_t *mask = duckdb_vector_get_validity(n->vec);
    uint64_t rows = n->rows < cap ? n->rows : cap;
    switch (n->physical) {
    case DUCKDB_TYPE_BOOLEAN: COPY_INTS(uint8_t);
    case DUCKDB_TYPE_TINYINT: COPY_INTS(int8_t);
    case DUCKDB_TYPE_SMALLINT: COPY_INTS(int16_t);
    case DUCKDB_TYPE_INTEGER:
    case DUCKDB_TYPE_DATE: COPY_INTS(int32_t);
    case DUCKDB_TYPE_UTINYINT: COPY_INTS(uint8_t);
    case DUCKDB_TYPE_USMALLINT: COPY_INTS(uint16_t);
    case DUCKDB_TYPE_UINTEGER: COPY_INTS(uint32_t);
    case DUCKDB_TYPE_BIGINT:
    case DUCKDB_TYPE_UBIGINT:
    case DUCKDB_TYPE_TIME:
    case DUCKDB_TYPE_TIME_NS:
    case DUCKDB_TYPE_TIME_TZ:
    case DUCKDB_TYPE_TIMESTAMP:
    case DUCKDB_TYPE_TIMESTAMP_S:
    case DUCKDB_TYPE_TIMESTAMP_MS:
    case DUCKDB_TYPE_TIMESTAMP_NS:
    case DUCKDB_TYPE_TIMESTAMP_TZ: COPY_INTS(int64_t);
    default: return 1;
    }
}

int32_t arc_duck_floats(uint64_t h, uint32_t at, double *out, size_t cap) {
    node *n = &RESULT(h)->nodes[at];
    void *data = duckdb_vector_get_data(n->vec);
    uint64_t *mask = duckdb_vector_get_validity(n->vec);
    if (n->type != DUCKDB_TYPE_FLOAT && n->type != DUCKDB_TYPE_DOUBLE) return 1;
    for (uint64_t i = 0; i < n->rows && i < cap; i++) {
        if (!is_valid(mask, i)) out[i] = 0;
        else out[i] = n->type == DUCKDB_TYPE_FLOAT ? (double)((float *)data)[i] : ((double *)data)[i];
    }
    return 0;
}

/* 128-bit values as (low, high) pairs. A UUID keeps DuckDB's form, with its top bit flipped. */
int32_t arc_duck_wide(uint64_t h, uint32_t at, uint64_t *out, size_t cap) {
    node *n = &RESULT(h)->nodes[at];
    if (n->physical != DUCKDB_TYPE_HUGEINT && n->physical != DUCKDB_TYPE_UHUGEINT &&
        n->physical != DUCKDB_TYPE_UUID)
        return 1;
    duckdb_hugeint *data = duckdb_vector_get_data(n->vec);
    uint64_t *mask = duckdb_vector_get_validity(n->vec);
    for (uint64_t i = 0; i < n->rows && i < cap / 2; i++) {
        bool ok = is_valid(mask, i);
        out[2 * i] = ok ? data[i].lower : 0;
        out[2 * i + 1] = ok ? (uint64_t)data[i].upper : 0;
    }
    return 0;
}

/* (months, days, microseconds) triples. */
int32_t arc_duck_intervals(uint64_t h, uint32_t at, int64_t *out, size_t cap) {
    node *n = &RESULT(h)->nodes[at];
    if (n->type != DUCKDB_TYPE_INTERVAL) return 1;
    duckdb_interval *data = duckdb_vector_get_data(n->vec);
    uint64_t *mask = duckdb_vector_get_validity(n->vec);
    for (uint64_t i = 0; i < n->rows && i < cap / 3; i++) {
        bool ok = is_valid(mask, i);
        out[3 * i] = ok ? data[i].months : 0;
        out[3 * i + 1] = ok ? data[i].days : 0;
        out[3 * i + 2] = ok ? data[i].micros : 0;
    }
    return 0;
}

static bool is_text(node *n) {
    return n->type == DUCKDB_TYPE_VARCHAR || n->type == DUCKDB_TYPE_BLOB || n->type == DUCKDB_TYPE_BIT
        || n->type == DUCKDB_TYPE_GEOMETRY || n->type == DUCKDB_TYPE_BIGNUM;
}

/* Fills rows + 1 offsets and sets the byte count. Returns 1 when the type holds no text or bytes. */
int32_t arc_duck_text_offsets(uint64_t h, uint32_t at, uint64_t *out, size_t cap, uint64_t *bytes) {
    node *n = &RESULT(h)->nodes[at];
    if (!is_text(n) || cap < n->rows + 1) return 1;
    duckdb_string_t *data = duckdb_vector_get_data(n->vec);
    uint64_t *mask = duckdb_vector_get_validity(n->vec);
    uint64_t total = 0;
    for (uint64_t i = 0; i < n->rows; i++) {
        out[i] = total;
        if (is_valid(mask, i)) total += duckdb_string_t_length(data[i]);
    }
    out[n->rows] = total;
    *bytes = total;
    return 0;
}
void arc_duck_text_bytes(uint64_t h, uint32_t at, uint8_t *out, size_t cap) {
    node *n = &RESULT(h)->nodes[at];
    if (!is_text(n)) return;
    duckdb_string_t *data = duckdb_vector_get_data(n->vec);
    uint64_t *mask = duckdb_vector_get_validity(n->vec);
    size_t total = 0;
    for (uint64_t i = 0; i < n->rows; i++) {
        if (!is_valid(mask, i)) continue;
        uint32_t len = duckdb_string_t_length(data[i]);
        if (len > cap - total) return;
        if (len) memcpy(out + total, duckdb_string_t_data(&data[i]), len);
        total += len;
    }
}

/* Start and length of each row's entries in the child of a LIST or MAP. */
int32_t arc_duck_list_entries(uint64_t h, uint32_t at, uint64_t *starts, size_t cap,
                              uint64_t *lengths, size_t cap2) {
    node *n = &RESULT(h)->nodes[at];
    if (n->type != DUCKDB_TYPE_LIST && n->type != DUCKDB_TYPE_MAP) return 1;
    duckdb_list_entry *data = duckdb_vector_get_data(n->vec);
    uint64_t *mask = duckdb_vector_get_validity(n->vec);
    for (uint64_t i = 0; i < n->rows && i < cap && i < cap2; i++) {
        bool ok = is_valid(mask, i);
        starts[i] = ok ? data[i].offset : 0;
        lengths[i] = ok ? data[i].length : 0;
    }
    return 0;
}

/* Only for an experiment, not for a merge: says who holds the memory of this process. A file `<pid>.ask` in $MEMORY_PROBE holds one
 * word, and the answer goes to `<pid>.answer`. */
#if defined(__linux__)
#include <malloc.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
extern int duckdb_je_mallctl(const char *name, void *oldp, size_t *oldlenp, void *newp, size_t newlen) __attribute__((weak));
static void *probe_loop(void *dir) {
    char ask[600], tmp[600], answer[600], word[32];
    snprintf(ask, sizeof ask, "%s/%d.ask", (char *)dir, getpid());
    snprintf(tmp, sizeof tmp, "%s/%d.tmp", (char *)dir, getpid());
    snprintf(answer, sizeof answer, "%s/%d.answer", (char *)dir, getpid());
    for (;;) {
        usleep(100000);
        FILE *f = fopen(ask, "r");
        if (!f) continue;
        int got = fscanf(f, "%31s", word);
        fclose(f);
        if (got != 1) continue;
        unlink(ask);
        FILE *o = fopen(tmp, "w");
        if (!o) continue;
        if (!strcmp(word, "trim")) fprintf(o, "trim %d\n", malloc_trim(0));
        else if (!duckdb_je_mallctl) fprintf(o, "none\n");
        else if (!strcmp(word, "purge")) fprintf(o, "purge %d\n", duckdb_je_mallctl("arena.4096.purge", NULL, NULL, NULL, 0));
        else {
            uint64_t epoch = 1; size_t n = sizeof epoch;
            duckdb_je_mallctl("epoch", &epoch, &n, &epoch, n);
            bool on = false; n = sizeof on;
            int rc = duckdb_je_mallctl("background_thread", &on, &n, NULL, 0);
            fprintf(o, "JE background_thread %d\nJE background_thread_error %d\n", on, rc);
            const char *names[] = {"allocated", "active", "metadata", "resident", "mapped", "retained"};
            for (int i = 0; i < 6; i++) {
                char name[40]; size_t v = 0; n = sizeof v; snprintf(name, sizeof name, "stats.%s", names[i]);
                rc = duckdb_je_mallctl(name, &v, &n, NULL, 0);
                fprintf(o, "JE %s %ld\n", names[i], rc ? -1L : (long)(v >> 20));
            }
            malloc_info(0, o);
        }
        fclose(o);
        rename(tmp, answer);
    }
    return NULL;
}
__attribute__((constructor)) static void probe_start(void) {
    const char *dir = getenv("MEMORY_PROBE");
    pthread_t t;
    /* The signals of the process are for the server's own thread. */
    sigset_t all, old;
    sigfillset(&all);
    pthread_sigmask(SIG_SETMASK, &all, &old);
    if (dir && *dir && !pthread_create(&t, NULL, probe_loop, strdup(dir))) pthread_detach(t);
    pthread_sigmask(SIG_SETMASK, &old, NULL);
}
#endif
