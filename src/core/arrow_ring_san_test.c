/* san_test.c — pure-C soak test for the arrow-ring core, built to run
 * under AddressSanitizer/UBSan (make san). Exercises, with no Python in
 * the loop: mixed-schema writes (fixed/struct/null/utf8/list), heavy
 * wrap, relations + stream export consumed and released in C,
 * ring-to-ring streaming (export -> ar_append_batch), wire maps,
 * pin stall/release, a pin taken in one thread while another thread
 * writes, and the live feed from a writer's ring to a reader's. Exits
 * non-zero on any failure.
 */

#include "arrow_ring.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
#define CHECK(cond, name) do { \
  if (!(cond)) { fprintf(stderr, "FAIL %s (%s:%d)\n", name, __FILE__, __LINE__); \
                 failures++; } } while (0)
/* The one Report of this test (report.h): every call is given it. */
static Report R;
#define OK(st, ring, name) do { int _s = (st); (void)(ring); \
  if (_s != REPORT_OK || R.status != REPORT_OK) { \
    fprintf(stderr, "FAIL %s: %s\n", name, R.error); failures++; } } while (0)

/* ---- hand-built ArrowSchema (stack-owned; release is a no-op mark) ---- */

static void noop_release(struct ArrowSchema *s) { s->release = NULL; }

static struct ArrowSchema mk(const char *format, const char *name,
                             int64_t flags, int64_t n_children,
                             struct ArrowSchema **children) {
  struct ArrowSchema s;
  memset(&s, 0, sizeof(s));
  s.format = format;
  s.name = name;
  s.flags = flags;
  s.n_children = n_children;
  s.children = children;
  s.release = noop_release;
  return s;
}


/* 1 when the n bytes at p hold the text. */
static int has_text(const void *p, int64_t n, const char *text) {
  int64_t len = (int64_t)strlen(text);
  for (int64_t i = 0; i + len <= n; i++)
    if (memcmp((const char *)p + i, text, (size_t)len) == 0) return 1;
  return 0;
}

/* 1 when the schema bytes of a HELLO are an encapsulated Arrow IPC
 * message: the mark, the length of the rest, a multiple of 8 bytes. */
static int is_ipc_message(const void *schema, int64_t n) {
  const unsigned char *p = schema;
  if (n < 16 || n % 8 != 0) return 0;
  uint32_t len = (uint32_t)p[4] | ((uint32_t)p[5] << 8) |
                 ((uint32_t)p[6] << 16) | ((uint32_t)p[7] << 24);
  return p[0] == 0xFF && p[1] == 0xFF && p[2] == 0xFF && p[3] == 0xFF &&
         (int64_t)len == n - 8;
}

/* Rows [lo, lo + n) of src, appended to dst at row number `at`. */
static int feed(ArRing *src, ArRing *dst, int64_t lo, int64_t n, int64_t at) {
  ArChunks *cur = NULL;
  struct ArrowArray batch;
  int64_t first = -1;
  int st = ar_chunks_open(src, lo, lo + n, n, &cur, &R);
  if (st == REPORT_OK) st = ar_chunks_next(cur, &batch, &first, &R);
  if (st == REPORT_OK) st = ar_append_batch_at(dst, &batch, at, &R);
  ar_chunks_free(cur);
  return st;
}

/* ---- two threads: one writes a ring, the other pins its oldest rows ----
 * Every row's value is its own row number, so a pinned row whose slot
 * the writer used again shows another number. */

typedef struct {
  ArRing *ring;          /* the ring under test */
  ArRing *src;           /* batches only: where the writer makes them */
  int batch_rows;        /* 0: one row at a time (ar_row_begin) */
  atomic_int stop, failed;
  atomic_llong written;  /* rows of `ring` written so far */
} Race;

static void *race_writer(void *arg) {
  Race *w = arg;
  Report rep;
  int64_t next = 0;
  while (!atomic_load(&w->stop)) {
    int st;
    if (w->batch_rows == 0) {
      int64_t seq = -1;
      st = ar_row_begin(w->ring, &seq, &rep);
      if (st == REPORT_BLOCKED) continue;       /* a pin: call again */
      if (st == REPORT_OK) st = ar_set_i64(w->ring, 0, seq, &rep);
      if (st == REPORT_OK) st = ar_commit(w->ring, NULL, &rep);
      if (st == REPORT_OK) next = seq + 1;
    } else {
      int64_t n = w->batch_rows, src_first = -1, first = -1;
      st = REPORT_OK;
      for (int64_t i = 0; i < n && st == REPORT_OK; i++) {
        int64_t s = -1;
        st = ar_row_begin(w->src, &s, &rep);
        if (i == 0) src_first = s;
        if (st == REPORT_OK) st = ar_set_i64(w->src, 0, next + i, &rep);
      }
      if (st == REPORT_OK) st = ar_commit(w->src, NULL, &rep);
      ArChunks *cur = NULL;
      struct ArrowArray batch;
      if (st == REPORT_OK)
        st = ar_chunks_open(w->src, src_first, src_first + n, n, &cur, &rep);
      if (st == REPORT_OK) st = ar_chunks_next(cur, &batch, &first, &rep);
      if (st == REPORT_OK) st = ar_append_batch_at(w->ring, &batch, next, &rep);
      ar_chunks_free(cur);
      if (st == REPORT_BLOCKED) continue;       /* a pin: the same rows again */
      if (st == REPORT_OK) next += n;
    }
    if (st != REPORT_OK) {
      fprintf(stderr, "FAIL race writer: %s\n", rep.error);
      atomic_store(&w->failed, 1);
      break;
    }
    atomic_store(&w->written, next);
  }
  return NULL;
}

/* Pin the oldest rows of w->ring `pins` times while the writer writes.
 * The answer: how many pinned rows did not have their own value while
 * their pin was held. */
static long long race_reader(Race *w, int64_t capacity, long long pins) {
  const uint8_t *data =
      (const uint8_t *)(uintptr_t)ar_leaf_data_address(w->ring, 0);
  long long wrong = 0;
  Report rep;
  while (atomic_load(&w->written) < 4 * capacity && !atomic_load(&w->failed)) {}
  for (long long i = 0; i < pins && !atomic_load(&w->failed); i++) {
    ArRecordSet *rs = NULL;
    int64_t oldest = ar_oldest_seq(w->ring);
    if (ar_pin(w->ring, oldest, oldest + 4, &rs, &rep) != REPORT_OK) {
      fprintf(stderr, "FAIL race pin: %s\n", rep.error);
      return -1;
    }
    int64_t lo = ar_recordset_lo(rs), hi = ar_recordset_hi(rs);
    for (volatile int k = 0; k < 200; k++) {}   /* time for the writer */
    for (int64_t s = lo; s < hi; s++) {
      int64_t v;
      memcpy(&v, data + (s % capacity) * 8, 8);
      if (v != s) wrong++;
    }
    ar_recordset_release(rs);
  }
  return wrong;
}

/* ---- the live feed (arrow_ring.h: THE LIVE FEED) ------------------------
 * A writer's ring, a feed, and a reader's ring: every message the feed
 * makes is put into the reader's ring, and the two rings then hold the
 * same rows. */

/* A ring of every kind of leaf: tv f64, servo{pos i32, vel i32}, mark
 * i32 nullable, label utf8 nullable, samples list<f64>, flag bool
 * nullable, code fixed_size_binary(3), pair fixed_size_list<i16>[2],
 * big large_utf8. `only`: 0 for all the columns, 1 for label and servo
 * alone, in that order. */
static ArRing *mixed_ring(int64_t capacity, int only) {
  struct ArrowSchema pos = mk("i", "pos", 0, 0, NULL);
  struct ArrowSchema vel = mk("i", "vel", 0, 0, NULL);
  struct ArrowSchema *servo_kids[] = { &pos, &vel };
  struct ArrowSchema servo = mk("+s", "servo", 0, 2, servo_kids);
  struct ArrowSchema tv = mk("g", "tv", 0, 0, NULL);
  struct ArrowSchema mark = mk("i", "mark", ARROW_FLAG_NULLABLE, 0, NULL);
  struct ArrowSchema label = mk("u", "label", ARROW_FLAG_NULLABLE, 0, NULL);
  struct ArrowSchema lchild = mk("g", "item", 0, 0, NULL);
  struct ArrowSchema *l_kids[] = { &lchild };
  struct ArrowSchema samples = mk("+l", "samples", 0, 1, l_kids);
  struct ArrowSchema flag = mk("b", "flag", ARROW_FLAG_NULLABLE, 0, NULL);
  struct ArrowSchema code = mk("w:3", "code", 0, 0, NULL);
  struct ArrowSchema pchild = mk("s", "item", 0, 0, NULL);
  struct ArrowSchema *p_kids[] = { &pchild };
  struct ArrowSchema pair = mk("+w:2", "pair", 0, 1, p_kids);
  struct ArrowSchema big = mk("U", "big", 0, 0, NULL);
  struct ArrowSchema *all[] = { &tv, &servo, &mark, &label, &samples, &flag,
                                &code, &pair, &big };
  struct ArrowSchema *two[] = { &label, &servo };
  struct ArrowSchema top = only ? mk("+s", "", 0, 2, two)
                                : mk("+s", "", 0, 9, all);
  ArRingOptions opts;
  memset(&opts, 0, sizeof(opts));
  opts.segment_bytes = 4096;
  ArRing *r = NULL;
  OK(ar_ring_new(&top, capacity, &opts, &r, &R), NULL, "feed: ring_new");
  return r;
}

/* Row i of a mixed ring: every value is made from i. */
static void mixed_row(ArRing *r, int64_t i) {
  char text[6100];
  double list[8];
  int16_t pair[2] = { (int16_t)i, (int16_t)-i };
  unsigned char code[3] = { (unsigned char)i, (unsigned char)(i >> 8), 7 };
  OK(ar_row_begin(r, NULL, &R), r, "feed: row_begin");
  OK(ar_set_f64(r, ar_leaf_index(r, "tv"), (double)i * 0.5, &R), r, "feed: tv");
  OK(ar_set_i64(r, ar_leaf_index(r, "servo.pos"), i * 10, &R), r, "feed: pos");
  OK(ar_set_i64(r, ar_leaf_index(r, "servo.vel"), -i, &R), r, "feed: vel");
  if (i % 2 == 0) OK(ar_set_i64(r, ar_leaf_index(r, "mark"), i, &R), r, "feed: mark");
  if (i % 7 == 3) {
    OK(ar_set_null(r, ar_leaf_index(r, "label"), &R), r, "feed: null label");
  } else if (i % 97 == 5) {             /* larger than a segment */
    memset(text, 'B', 6000);
    R.lines = 0;
    ar_set_bytes(r, ar_leaf_index(r, "label"), text, 6000, &R);
    CHECK(R.status == REPORT_OK, "feed: big label");
  } else {
    int n = snprintf(text, sizeof text, "value-%lld", (long long)i);
    OK(ar_set_bytes(r, ar_leaf_index(r, "label"), text, n, &R), r, "feed: label");
  }
  int nl = (int)(i % 8);
  for (int j = 0; j < nl; j++) list[j] = (double)(i + j);
  OK(ar_set_list(r, ar_leaf_index(r, "samples"), list, nl, &R), r, "feed: list");
  if (i % 3 != 0)
    OK(ar_set_bool(r, ar_leaf_index(r, "flag"), i % 3 == 1, &R), r, "feed: flag");
  OK(ar_set_bytes(r, ar_leaf_index(r, "code"), code, 3, &R), r, "feed: code");
  OK(ar_set_list(r, ar_leaf_index(r, "pair"), pair, 2, &R), r, "feed: pair");
  int n = snprintf(text, sizeof text, "%lld", (long long)(i * i));
  OK(ar_set_bytes(r, ar_leaf_index(r, "big"), text, n, &R), r, "feed: big");
}

/* 1 when row `seq` of the two rings has the same value in the leaf
 * named `path`, which both have. */
static int same_leaf(const ArRing *a, const ArRing *b, int64_t seq,
                     const char *path) {
  int32_t la = ar_leaf_index(a, path), lb = ar_leaf_index(b, path);
  if (la < 0 || lb < 0) return 0;
  Report ra, rb;
  bool na = false, nb = false;
  if (strcmp(path, "tv") == 0) {
    double x = 0, y = 1;
    return ar_get_f64(a, seq, la, &x, &na, &ra) == REPORT_OK &&
           ar_get_f64(b, seq, lb, &y, &nb, &rb) == REPORT_OK && x == y;
  }
  if (strcmp(path, "flag") == 0) {
    bool x = false, y = false;
    return ar_get_bool(a, seq, la, &x, &na, &ra) == REPORT_OK &&
           ar_get_bool(b, seq, lb, &y, &nb, &rb) == REPORT_OK &&
           na == nb && (na || x == y);
  }
  if (strcmp(path, "servo.pos") == 0 || strcmp(path, "servo.vel") == 0 ||
      strcmp(path, "mark") == 0) {
    int64_t x = 0, y = 1;
    return ar_get_i64(a, seq, la, &x, &na, &ra) == REPORT_OK &&
           ar_get_i64(b, seq, lb, &y, &nb, &rb) == REPORT_OK &&
           na == nb && (na || x == y);
  }
  const void *da = NULL, *db = NULL;
  int64_t ca = 0, cb = -1;
  if (ar_get_var(a, seq, la, &da, &ca, &na, &ra) != REPORT_OK ||
      ar_get_var(b, seq, lb, &db, &cb, &nb, &rb) != REPORT_OK)
    return 0;
  int64_t item = strcmp(path, "samples") == 0 ? 8 :
                 strcmp(path, "pair") == 0 ? 2 : 1;
  return na == nb && ca == cb && (ca == 0 || memcmp(da, db, (size_t)(ca * item)) == 0);
}

static const char *MIXED[] = { "tv", "servo.pos", "servo.vel", "mark", "label",
                               "samples", "flag", "code", "pair", "big" };

/* How many of the rows [lo, hi) differ between the two rings, in the
 * leaves both have. */
static int64_t rows_differ(const ArRing *a, const ArRing *b, int64_t lo,
                           int64_t hi) {
  int64_t wrong = 0;
  for (int64_t s = lo; s < hi; s++)
    for (int k = 0; k < 10; k++)
      if (ar_leaf_index(b, MIXED[k]) >= 0 && !same_leaf(a, b, s, MIXED[k])) {
        wrong++;
        break;
      }
  return wrong;
}

/* A feed on `ring` for the request (name "line/a"). */
static ArFeed *open_feed(ArRing *ring, int64_t first_row,
                         const char *const *columns, int32_t n_columns,
                         int64_t buffer_bytes, int want) {
  void *req = NULL;
  int64_t req_len = 0;
  OK(ar_feed_request("line/a", first_row, columns, n_columns, &req, &req_len,
                     &R), NULL, "feed: request");
  ArFeedRequest *q = NULL;
  OK(ar_feed_request_read(req, req_len, &q, &R), NULL, "feed: request_read");
  ar_feed_free(req);
  ArFeed *f = NULL;
  int st = ar_feed_open(ring, q, buffer_bytes, &f, &R);
  CHECK(st == want, "feed: open gives the status expected");
  ar_feed_request_free(q);
  return f;
}

/* Send what the feed has to the reader's ring. Returns the count of
 * messages with rows; *most_len is the longest of them. */
static int drain(ArFeed *f, ArRing *reader, int64_t revision, int64_t *most_len) {
  int messages = 0;
  for (;;) {
    const void *msg = NULL;
    int64_t len = 0, rows = -1;
    OK(ar_feed_next(f, revision, &msg, &len, &rows, &R), NULL, "feed: next");
    if (R.status != REPORT_OK || rows <= 0) break;
    ArFeedHeader h;
    OK(ar_feed_header(msg, &h, &R), NULL, "feed: header");
    CHECK(h.kind == AR_FEED_ROWS && h.rows == rows && h.revision == revision &&
          h.body_bytes == len - AR_FEED_HEADER_BYTES, "feed: the header says "
          "what the message is");
    if (most_len && len > *most_len) *most_len = len;
    OK(ar_feed_apply(reader, msg, len, &R), reader, "feed: apply");
    messages++;
  }
  return messages;
}

typedef struct {
  ArRing *ring;
  atomic_int done, failed;
  int64_t rows;
} FeedRace;

static void *feed_race_writer(void *arg) {
  FeedRace *w = arg;
  Report rep;
  char text[64];
  for (int64_t i = 0; i < w->rows; ) {
    int64_t seq = -1;
    int st = ar_row_begin(w->ring, &seq, &rep);
    if (st == REPORT_BLOCKED) continue;         /* the feed's pin: call again */
    if (st == REPORT_OK) st = ar_set_i64(w->ring, 0, seq, &rep);
    int n = snprintf(text, sizeof text, "value-%lld", (long long)seq);
    if (st == REPORT_OK) st = ar_set_bytes(w->ring, 1, text, n, &rep);
    if (st == REPORT_OK && i % 3 == 0) st = ar_commit(w->ring, NULL, &rep);
    if (st != REPORT_OK) {
      fprintf(stderr, "FAIL feed race writer: %s\n", rep.error);
      atomic_store(&w->failed, 1);
      break;
    }
    i++;
  }
  ar_commit(w->ring, NULL, &rep);
  atomic_store(&w->done, 1);
  return NULL;
}

static void feed_tests(void) {
  /* the CRC is zlib's */
  CHECK(ar_test_crc32("123456789", 9) == 0xCBF43926u, "feed: CRC-32 of 123456789");
  {
    unsigned char buf[1000];
    uint32_t c = 0xFFFFFFFFu;
    for (int i = 0; i < 1000; i++) buf[i] = (unsigned char)(i * 31 + 7);
    for (int i = 0; i < 1000; i++) {
      c ^= buf[i];
      for (int k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
    }
    CHECK(ar_test_crc32(buf, 1000) == (c ^ 0xFFFFFFFFu), "feed: CRC-32 of 1000 bytes");
    CHECK(ar_test_crc32(buf + 1, 13) != ar_test_crc32(buf + 2, 13), "feed: CRC differs");
  }

  ArRing *w = mixed_ring(64, 0);
  ArRing *rd = mixed_ring(48, 0);
  for (int64_t i = 0; i < 20; i++) mixed_row(w, i);
  OK(ar_commit(w, NULL, &R), w, "feed: commit");

  /* the request, and the feed it opens: it begins at the writer's next row */
  ArFeed *f = open_feed(w, -1, NULL, 0, 0, REPORT_OK);
  CHECK(f != NULL && ar_feed_next_row(f) == 20, "feed: begins at the next row");
  {
    void *req = NULL;
    int64_t req_len = 0;
    const char *cols[] = { "label", "servo" };
    OK(ar_feed_request("line/a", 7, cols, 2, &req, &req_len, &R), NULL, "feed: request");
    ArFeedRequest *q = NULL;
    OK(ar_feed_request_read(req, req_len, &q, &R), NULL, "feed: request_read");
    CHECK(q && strcmp(ar_feed_request_name(q), "line/a") == 0 &&
          ar_feed_request_first_row(q) == 7 &&
          ar_feed_request_column_count(q) == 2 &&
          strcmp(ar_feed_request_column(q, 1), "servo") == 0 &&
          ar_feed_request_column(q, 2) == NULL, "feed: the request reads back");
    ar_feed_request_free(q);
    /* one byte of it changed on the way */
    ((unsigned char *)req)[req_len - 1] ^= 1;
    q = NULL;
    CHECK(ar_feed_request_read(req, req_len, &q, &R) == REPORT_REFUSED &&
          q == NULL && strstr(R.error, "wrong CRC") != NULL,
          "feed: a changed byte is refused by the CRC");
    ar_feed_free(req);
    CHECK(ar_feed_request("", -1, NULL, 0, &req, &req_len, &R) == REPORT_INVALID,
          "feed: a request needs a name");
    CHECK(ar_feed_request("a", -2, NULL, 0, &req, &req_len, &R) == REPORT_INVALID,
          "feed: a request for row -2 is refused");
  }

  /* HELLO: the row the feed begins at, the leaves, the schema bytes */
  {
    const void *msg = NULL, *schema = NULL;
    int64_t len = 0, schema_len = 0;
    OK(ar_feed_hello(f, 5, &msg, &len, &R), NULL, "feed: hello");
    ArFeedHeader h;
    OK(ar_feed_header(msg, &h, &R), NULL, "feed: hello header");
    CHECK(h.kind == AR_FEED_HELLO && h.row == 20 && h.revision == 5 &&
          h.body_bytes == len - AR_FEED_HEADER_BYTES, "feed: the HELLO header");
    OK(ar_feed_hello_read(msg, len, &schema, &schema_len, &R), NULL, "feed: hello_read");
    CHECK(is_ipc_message(schema, schema_len) &&
          has_text(schema, schema_len, "tv") && has_text(schema, schema_len, "servo") &&
          has_text(schema, schema_len, "samples") && has_text(schema, schema_len, "big"),
          "feed: HELLO carries the schema of every column");
    OK(ar_feed_check(rd, msg, len, &R), rd, "feed: the reader's ring has the leaves");
    ArRing *other = mixed_ring(8, 1);
    CHECK(ar_feed_check(other, msg, len, &R) == REPORT_REFUSED &&
          strstr(R.error, "10 leaves") != NULL, "feed: a ring of other leaves is refused");
    ar_ring_free(other);
    CHECK(ar_feed_apply(rd, msg, len, &R) == REPORT_REFUSED &&
          strstr(R.error, "a HELLO message where a ROWS message belongs") != NULL,
          "feed: HELLO is not ROWS");
    void *e = NULL;
    int64_t e_len = 0, t_len = 0;
    const char *t = NULL;
    OK(ar_feed_error("unknown stream: x", &e, &e_len, &R), NULL, "feed: error");
    OK(ar_feed_error_read(e, e_len, &t, &t_len, &R), NULL, "feed: error_read");
    CHECK(t_len == 17 && memcmp(t, "unknown stream: x", 17) == 0, "feed: the error's text");
    ar_feed_free(e);
  }

  /* no row yet: a message of the header alone, that changes nothing */
  {
    const void *msg = NULL;
    int64_t len = 0, rows = -1;
    OK(ar_feed_next(f, 9, &msg, &len, &rows, &R), NULL, "feed: next, no row");
    ArFeedHeader h;
    OK(ar_feed_header(msg, &h, &R), NULL, "feed: header");
    CHECK(rows == 0 && len == AR_FEED_HEADER_BYTES && h.row == -1 &&
          h.rows == 0 && h.revision == 9, "feed: no row: the revision alone");
    OK(ar_feed_apply(rd, msg, len, &R), rd, "feed: apply no rows");
    CHECK(ar_newest_seq(rd) == -1, "feed: no rows change nothing");
  }

  /* 3000 rows through the 64-row ring, 1 to 7 at a commit: after each
   * commit the reader's ring has the writer's rows */
  int64_t next = 20, wrong = 0, messages = 0;
  while (next < 3020) {
    int64_t n = 1 + next % 7;
    for (int64_t i = 0; i < n; i++) mixed_row(w, next + i);
    OK(ar_commit(w, NULL, &R), w, "feed: commit");
    messages += drain(f, rd, 1, NULL);
    CHECK(ar_newest_seq(rd) == ar_newest_seq(w), "feed: the reader has the newest row");
    wrong += rows_differ(w, rd, next, next + n);
    next += n;
  }
  CHECK(wrong == 0, "feed: every row arrives as it was written");
  CHECK(messages > 400, "feed: a message for each commit");
  CHECK(ar_oldest_seq(rd) == next - 48, "feed: the reader's ring is full");
  CHECK(ar_pool_segment_count(rd, ar_leaf_index(rd, "label")) < 64,
        "feed: the reader's pool is bounded");

  /* the feed holds no pin between two calls: the writer goes round the
   * ring with no reader */
  for (int64_t i = 0; i < 200; i++) mixed_row(w, next + i);
  OK(ar_commit(w, NULL, &R), w, "feed: commit, reader behind");
  next += 200;
  /* The reader was more than a ring behind. THE MARGIN: it is sent the
   * rows above the oldest quarter of the writer's ring (64 rows: the
   * newest 48), its ring jumps and says so. The feed's pin was never
   * on the slot the writer needs next. */
  {
    const void *msg = NULL;
    int64_t len = 0, rows = 0;
    OK(ar_feed_next(f, 1, &msg, &len, &rows, &R), NULL, "feed: next after the lap");
    ArFeedHeader h;
    OK(ar_feed_header(msg, &h, &R), NULL, "feed: header");
    CHECK(h.row == next - 48 && rows == 48,
          "feed: a reader a ring behind is sent the newest three quarters");
    int st = ar_feed_apply(rd, msg, len, &R), said = 0;
    for (int i = 0; i < R.lines; i++)     /* a big label makes a line too */
      if (strstr(R.line[i].text, "GAP") != NULL) said = 1;
    CHECK(st == REPORT_OK && said, "feed: the reader's ring jumps and says so");
    CHECK(ar_newest_seq(rd) == next - 1 && ar_oldest_seq(rd) == next - 48,
          "feed: the reader's ring after the jump");
    CHECK(rows_differ(w, rd, next - 48, next) == 0, "feed: the rows after the jump");
  }
  /* A feed at the edge of the margin. Its row is the first above the
   * oldest quarter: it is sent. The writer begins one more row: the
   * feed's row is in the oldest quarter now, and is not sent. */
  {
    ArFeed *edge = open_feed(w, next - 48, NULL, 0, 512, REPORT_OK);
    const void *msg = NULL;
    int64_t len = 0, rows = 0;
    ArFeedHeader h;
    OK(ar_feed_next(edge, 1, &msg, &len, &rows, &R), NULL, "feed: next at the edge");
    OK(ar_feed_header(msg, &h, &R), NULL, "feed: header");
    CHECK(h.row == next - 48 && rows >= 1, "feed: the first row above the margin is sent");
    int64_t at = h.row + rows;
    for (int64_t i = 0; i < 40; i++) mixed_row(w, next + i);
    OK(ar_commit(w, NULL, &R), w, "feed: commit of 40");
    next += 40;
    OK(ar_feed_next(edge, 1, &msg, &len, &rows, &R), NULL, "feed: next in the margin");
    OK(ar_feed_header(msg, &h, &R), NULL, "feed: header");
    CHECK(at < next - 48 && h.row == next - 48,
          "feed: a message begins above the oldest quarter");
    ar_feed_close(edge);
    drain(f, rd, 1, NULL);                /* the reader of the tests below */
  }

  /* a message whose bytes changed, or are not all there, takes no row */
  {
    mixed_row(w, next);
    OK(ar_commit(w, NULL, &R), w, "feed: commit");
    const void *msg = NULL;
    int64_t len = 0, rows = 0;
    OK(ar_feed_next(f, 1, &msg, &len, &rows, &R), NULL, "feed: next");
    unsigned char *copy = malloc((size_t)len);
    memcpy(copy, msg, (size_t)len);
    copy[AR_FEED_HEADER_BYTES + 3] ^= 0x40;
    CHECK(ar_feed_apply(rd, copy, len, &R) == REPORT_REFUSED &&
          strstr(R.error, "wrong CRC") != NULL, "feed: a changed byte is refused");
    copy[AR_FEED_HEADER_BYTES + 3] ^= 0x40;
    CHECK(ar_feed_apply(rd, copy, len - 1, &R) == REPORT_REFUSED,
          "feed: a message cut short is refused");
    copy[0] = 'X';
    ArFeedHeader h;
    CHECK(ar_feed_header(copy, &h, &R) == REPORT_REFUSED &&
          strstr(R.error, "not a message of the live feed") != NULL,
          "feed: other bytes are not a header");
    copy[0] = 'S';
    copy[4] = 2;
    CHECK(ar_feed_header(copy, &h, &R) == REPORT_UNSUPPORTED,
          "feed: another version is not read");
    copy[4] = 1;
    CHECK(ar_newest_seq(rd) == next - 1, "feed: a refused message takes no row");
    /* a pin on the reader's oldest row: the rows wait, and go in after */
    ArRecordSet *held = NULL;
    OK(ar_pin(rd, ar_oldest_seq(rd), ar_oldest_seq(rd) + 1, &held, &R), rd, "feed: pin");
    CHECK(ar_feed_apply(rd, copy, len, &R) == REPORT_BLOCKED &&
          strstr(R.error, "blocked by a pin") != NULL &&
          ar_newest_seq(rd) == next - 1, "feed: a pin makes the rows wait");
    ar_recordset_release(held);
    OK(ar_feed_apply(rd, copy, len, &R), rd, "feed: apply after the pin");
    CHECK(ar_newest_seq(rd) == next && rows_differ(w, rd, next, next + 1) == 0,
          "feed: the same message goes in after the pin");
    free(copy);
    next++;
  }
  ar_feed_close(f);

  /* a small buffer: a commit of many rows goes in several messages, and
   * the buffer grows for a row that is larger than it */
  {
    ArFeed *small = open_feed(w, -1, NULL, 0, 512, REPORT_OK);
    int64_t first = next;
    while (next % 97 != 5) next++;              /* the big label is among them */
    next = first;
    for (int64_t i = 0; i < 40; i++) mixed_row(w, next + i);
    OK(ar_commit(w, NULL, &R), w, "feed: commit of 40");
    int64_t most_len = 0;
    int n = drain(small, rd, 1, &most_len);
    next += 40;
    CHECK(n > 4, "feed: a small buffer sends a commit in several messages");
    CHECK(ar_newest_seq(rd) == next - 1 && rows_differ(w, rd, next - 40, next) == 0,
          "feed: the rows of several messages");
    /* a row with a 6000-byte label through the 512-byte buffer */
    while (next % 97 != 5) { mixed_row(w, next); next++; }
    mixed_row(w, next);
    next++;
    OK(ar_commit(w, NULL, &R), w, "feed: commit with a big row");
    most_len = 0;
    drain(small, rd, 1, &most_len);
    CHECK(most_len > 6000, "feed: the buffer grows for a row larger than it");
    CHECK(ar_newest_seq(rd) == next - 1 &&
          rows_differ(w, rd, next > 48 ? next - 48 : 0, next) == 0,
          "feed: the big row arrives");
    ar_feed_close(small);
  }

  /* some of the columns, in the reader's order */
  {
    const char *cols[] = { "label", "servo" };
    ArRing *part = mixed_ring(32, 1);
    ArFeed *pf = open_feed(w, -1, cols, 2, 0, REPORT_OK);
    const void *msg = NULL;
    int64_t len = 0;
    OK(ar_feed_hello(pf, 1, &msg, &len, &R), NULL, "feed: hello, two columns");
    const void *two = NULL;
    int64_t two_len = 0;
    OK(ar_feed_hello_read(msg, len, &two, &two_len, &R), NULL, "feed: hello_read, two columns");
    CHECK(is_ipc_message(two, two_len) && has_text(two, two_len, "label") &&
          has_text(two, two_len, "servo") && !has_text(two, two_len, "samples"),
          "feed: HELLO carries the schema of the two columns");
    OK(ar_feed_check(part, msg, len, &R), part, "feed: the ring of two columns");
    CHECK(ar_feed_check(rd, msg, len, &R) == REPORT_REFUSED,
          "feed: the ring of all columns is not the feed's");
    for (int64_t i = 0; i < 100; i++) {
      mixed_row(w, next + i);
      if (i % 4 == 3) {
        OK(ar_commit(w, NULL, &R), w, "feed: commit");
        drain(pf, part, 1, NULL);
      }
    }
    next += 100;
    CHECK(ar_newest_seq(part) == next - 1 &&
          rows_differ(w, part, next - 32, next) == 0, "feed: two columns arrive");
    ar_feed_close(pf);
    const char *none[] = { "label", "nope" };
    const char *twice[] = { "label", "label" };
    CHECK(open_feed(w, -1, none, 2, 0, REPORT_REFUSED) == NULL &&
          strstr(R.error, "no column 'nope'") != NULL, "feed: a column the stream has not");
    CHECK(open_feed(w, -1, twice, 2, 0, REPORT_REFUSED) == NULL &&
          strstr(R.error, "twice") != NULL, "feed: a column named twice");
    ar_ring_free(part);
  }

  /* a feed from a row the writer still has: the reader gets it and the
   * rows after */
  {
    ArRing *late = mixed_ring(64, 0);
    ArFeed *lf = open_feed(w, next - 10, NULL, 0, 0, REPORT_OK);
    CHECK(drain(lf, late, 1, NULL) == 1 && ar_oldest_seq(late) == next - 10 &&
          ar_newest_seq(late) == next - 1 &&
          rows_differ(w, late, next - 10, next) == 0, "feed: from an earlier row");
    ar_feed_close(lf);
    ar_ring_free(late);
    /* the same ten rows into a ring of 8: its newest 8 */
    ArRing *tiny = mixed_ring(8, 0);
    lf = open_feed(w, next - 10, NULL, 0, 0, REPORT_OK);
    CHECK(drain(lf, tiny, 1, NULL) == 1 && ar_oldest_seq(tiny) == next - 8 &&
          ar_newest_seq(tiny) == next - 1 &&
          rows_differ(w, tiny, next - 8, next) == 0,
          "feed: more rows than the reader's ring holds leave its newest");
    ar_feed_close(lf);
    ar_ring_free(tiny);
  }

  /* The row a reader asks for: the earliest row it needs. With a ring
   * that took a feed, that ring's next row: a reader that was away
   * asks for the row after the rows it has, and gets the rows it
   * missed. With no row yet: row 0 for a backfill, else the row its
   * files go on from, else the writer's next row. A row the writer has
   * not written yet is refused: this writer started again, and the
   * reader's rows are an earlier run's. */
  {
    CHECK(ar_feed_first_row(NULL, 0, -1) == -1, "feed: a reader with no ring "
          "asks for the writer's next row");
    CHECK(ar_feed_first_row(NULL, 1, -1) == 0 && ar_feed_first_row(NULL, 1, 40) == 0,
          "feed: a backfill asks for row 0");
    CHECK(ar_feed_first_row(NULL, 0, 40) == 40, "feed: the row the files go on from");
    ArRing *again = mixed_ring(64, 0);
    CHECK(ar_feed_first_row(again, 0, -1) == -1 && ar_feed_first_row(again, 0, 40) == 40 &&
          ar_feed_first_row(again, 1, 40) == 0 && ar_feed_live_row(again) == -1,
          "feed: a ring that took no feed yet asks as no ring does");
    ArFeed *one = open_feed(w, next - 20, NULL, 0, 0, REPORT_OK);
    drain(one, again, 1, NULL);
    ar_feed_close(one);              /* the connection is lost here */
    CHECK(ar_feed_first_row(again, 0, -1) == next && ar_feed_first_row(again, 1, 3) == next,
          "feed: the reader's next row, whatever else it needs");
    for (int i = 0; i < 5; i++) mixed_row(w, next + i);
    OK(ar_commit(w, NULL, &R), w, "feed: commit");
    ArFeed *two = open_feed(w, ar_feed_first_row(again, 0, -1), NULL, 0, 0, REPORT_OK);
    next += 5;
    CHECK(drain(two, again, 1, NULL) == 1 && ar_oldest_seq(again) == next - 25 &&
          ar_newest_seq(again) == next - 1 &&
          rows_differ(w, again, next - 25, next) == 0,
          "feed: a reader that connects again has no gap");
    ar_feed_close(two);
    ArFeed *at = open_feed(w, next, NULL, 0, 0, REPORT_OK);
    CHECK(at != NULL, "feed: the writer's next row is a row to ask for");
    ar_feed_close(at);
    CHECK(open_feed(w, next + 1, NULL, 0, 0, REPORT_REFUSED) == NULL &&
          strstr(R.error, "started again") != NULL,
          "feed: a row the writer has not written is refused");
    ar_ring_free(again);
  }

  /* A reader's new ring begins at the row the HELLO names: before a row
   * arrives, its next row is its writer's next row, and a feed that is
   * opened on it for that row is not refused. */
  {
    ArRing *fresh = mixed_ring(64, 0);
    ArFeed *hf = open_feed(w, -1, NULL, 0, 0, REPORT_OK);
    const void *hello = NULL;
    int64_t hello_len = 0;
    OK(ar_feed_hello(hf, 1, &hello, &hello_len, &R), NULL, "feed: hello");
    void *kept = malloc((size_t)hello_len);   /* the feed's buffer is reused */
    memcpy(kept, hello, (size_t)hello_len);
    hello = kept;
    OK(ar_feed_begin(fresh, hello, hello_len, 0, &R), fresh, "feed: begin");
    CHECK(R.lines == 0, "feed: a new ring that begins at the writer's row "
          "says nothing of a gap");
    CHECK(ar_feed_first_row(fresh, 0, -1) == next && ar_newest_seq(fresh) == next - 1,
          "feed: a new ring begins at the row the HELLO names");
    CHECK(ar_feed_first_row(fresh, 1, 5) == next, "feed: a ring that took a "
          "feed asks for its next row, before a row arrived");
    /* a feed from the writer's next row: its live row is its first row */
    ArFeedHeader hh;
    OK(ar_feed_header(hello, &hh, &R), fresh, "feed: the HELLO's header");
    CHECK(hh.row == next && hh.live_row == next && hh.rows == 0 &&
          ar_feed_live_row(fresh) == next, "feed: the live row of a feed "
          "from the writer's next row");
    /* such a ring has caught up at once: nothing is waited for */
    CHECK(ar_feed_caught_up(fresh) == 1 && ar_feed_caught_up(w) == 1 &&
          ar_feed_caught_up(NULL) == 0, "feed: a ring whose feed begins at "
          "the live row has caught up; so has a ring that took no feed");
    /* a read cursor: the live row for one that waited for the stream;
     * else the row after the newest, or the live row when that is later */
    CHECK(ar_read_cursor_start(w, 0, 1, 17) == 17, "feed: a read cursor that "
          "waited, on a ring that took no feed, begins at the next row");
    CHECK(ar_read_cursor_start(fresh, 0, 1, 0) == next &&
          ar_read_cursor_start(fresh, 0, 0, next - 3) == next &&
          ar_read_cursor_start(fresh, 0, 0, next + 2) == next + 2 &&
          ar_read_cursor_start(fresh, 1, 0, next + 2) == ar_oldest_seq(fresh) &&
          ar_read_cursor_start(NULL, 0, 0, 7) == 0, "feed: where a read cursor begins");
    ArFeed *down = open_feed(fresh, next, NULL, 0, 0, REPORT_OK);
    CHECK(down != NULL, "feed: a feed on the new ring for the writer's next row");
    ar_feed_close(down);
    mixed_row(w, next);
    OK(ar_commit(w, NULL, &R), w, "feed: commit");
    next++;
    CHECK(drain(hf, fresh, 1, NULL) == 1 && ar_oldest_seq(fresh) == next - 1 &&
          ar_newest_seq(fresh) == next - 1 &&
          rows_differ(w, fresh, next - 1, next) == 0, "feed: the first row after the HELLO");
    /* a HELLO at the ring's next row, or below it, changes nothing */
    OK(ar_feed_begin(fresh, hello, hello_len, 0, &R), fresh, "feed: begin again");
    CHECK(ar_feed_first_row(fresh, 0, -1) == next, "feed: a HELLO below the ring's next row");
    free(kept);
    ar_feed_close(hf);
    ar_ring_free(fresh);
  }

  /* A backfill: the reader asks for row 0 and its ring takes the rows
   * the writer still holds. The HELLO's live row is the writer's next
   * row, so a read cursor made before the ring begins there and does
   * not give the backfill. A HELLO from a writer of before the live row
   * (flags 0, bytes 32..39 0) is read; a backfill from it is refused. */
  {
    ArRing *back = mixed_ring(64, 0);
    ArFeed *bf = open_feed(w, ar_feed_first_row(NULL, 1, -1), NULL, 0, 0, REPORT_OK);
    const void *hello = NULL;
    int64_t hello_len = 0;
    OK(ar_feed_hello(bf, 1, &hello, &hello_len, &R), NULL, "backfill: hello");
    uint8_t *kept = malloc((size_t)hello_len);
    memcpy(kept, hello, (size_t)hello_len);
    ArFeedHeader hh;
    OK(ar_feed_header(kept, &hh, &R), back, "backfill: the HELLO's header");
    CHECK(hh.row == 0 && hh.live_row == next, "backfill: the feed begins at "
          "the row asked for, and its live row is the writer's next row");
    OK(ar_feed_begin(back, kept, hello_len, 1, &R), back, "backfill: begin");
    CHECK(ar_feed_live_row(back) == next, "backfill: the ring keeps the live row");
    CHECK(ar_feed_caught_up(back) == 0, "backfill: the ring has not caught "
          "up before its rows arrived");
    CHECK(drain(bf, back, 1, NULL) >= 1 && ar_newest_seq(back) == next - 1 &&
          ar_oldest_seq(back) > 0 && ar_oldest_seq(back) < next - 1 &&
          rows_differ(w, back, ar_oldest_seq(back), next) == 0,
          "backfill: the reader's ring has the rows the writer still held");
    CHECK(ar_feed_caught_up(back) == 1, "backfill: the ring has caught up "
          "when it has the rows up to the live row");
    CHECK(ar_read_cursor_start(back, 0, 1, 0) == next &&
          ar_read_cursor_start(back, 0, 0, ar_newest_seq(back) + 1) == next &&
          ar_read_cursor_start(back, 1, 1, 0) == ar_oldest_seq(back),
          "backfill: a read cursor begins at the live row, or at the oldest "
          "row when asked");
    ar_feed_close(bf);
    /* the same HELLO as a writer of before the live row made it */
    kept[6] = 0;
    memset(kept + 32, 0, 8);
    memset(kept + 12, 0, 4);
    uint32_t crc = ar_test_crc32(kept, hello_len);
    memcpy(kept + 12, &crc, 4);
    OK(ar_feed_header(kept, &hh, &R), back, "backfill: an earlier writer's header");
    CHECK(hh.live_row == -1 && hh.row == 0, "backfill: an earlier writer's "
          "HELLO says no live row");
    ArRing *old = mixed_ring(64, 0);
    CHECK(ar_feed_begin(old, kept, hello_len, 1, &R) == REPORT_UNSUPPORTED &&
          strstr(R.error, "backfill") != NULL && ar_feed_first_row(old, 0, -1) == -1,
          "backfill: refused when the writer does not say its live row, and "
          "the ring took no feed");
    OK(ar_feed_begin(old, kept, hello_len, 0, &R), old, "backfill: an earlier "
       "writer's HELLO with no backfill");
    CHECK(ar_feed_live_row(old) == -1 && ar_feed_caught_up(old) == 1 &&
          ar_read_cursor_start(old, 0, 1, 5) == 5,
          "backfill: with no live row the ring has caught up at once, and a "
          "read cursor that waited begins at the next row");
    /* a live row below the feed's first row is not a HELLO */
    kept[6] = 1;
    kept[16] = 9;                       /* the feed begins at row 9 */
    memset(kept + 32, 0, 8);
    kept[32] = 3;                       /* and its live row is 3 */
    CHECK(ar_feed_header(kept, &hh, &R) == REPORT_REFUSED &&
          strstr(R.error, "live row") != NULL, "backfill: a live row below "
          "the feed's first row is refused");
    free(kept);
    ar_ring_free(old);
    ar_ring_free(back);
  }

  /* A row number that no ring has. A header with one is refused, and a
   * request for one is not made. (2026-12-05: with a row near the
   * largest int64, the sum of the row and the count of rows went past
   * an int64 and the rows were put outside the ring.) */
  {
    mixed_row(w, next);
    OK(ar_commit(w, NULL, &R), w, "feed: commit");
    ArFeed *of = open_feed(w, next, NULL, 0, 0, REPORT_OK);
    next++;
    const void *msg = NULL;
    int64_t len = 0, rows = 0;
    OK(ar_feed_next(of, 1, &msg, &len, &rows, &R), NULL, "feed: next");
    unsigned char *copy = malloc((size_t)len);
    int64_t far[] = { INT64_MAX, INT64_MAX - 10, AR_FEED_MOST_ROW + 1, -2 };
    int refused = 0;
    for (int i = 0; i < 4; i++) {
      memcpy(copy, msg, (size_t)len);
      memcpy(copy + 16, &far[i], 8);
      memset(copy + 12, 0, 4);
      uint32_t crc = ar_test_crc32(copy, len);
      memcpy(copy + 12, &crc, 4);
      refused += ar_feed_apply(rd, copy, len, &R) == REPORT_REFUSED &&
                 strstr(R.error, "row number") != NULL;
    }
    CHECK(refused == 4, "feed: a row number that no ring has is refused");
    /* the largest row number there is: the ring jumps to it */
    ArRing *top = mixed_ring(8, 0);
    int64_t most = AR_FEED_MOST_ROW;
    memcpy(copy, msg, (size_t)len);
    memcpy(copy + 16, &most, 8);
    memset(copy + 12, 0, 4);
    uint32_t crc = ar_test_crc32(copy, len);
    memcpy(copy + 12, &crc, 4);
    CHECK(rows == 1 && ar_feed_apply(top, copy, len, &R) == REPORT_OK &&
          ar_newest_seq(top) == AR_FEED_MOST_ROW,
          "feed: the largest row number goes in");
    ar_ring_free(top);
    free(copy);
    void *req = NULL;
    int64_t req_len = 0;
    CHECK(ar_feed_request("line/a", INT64_MAX, NULL, 0, &req, &req_len, &R) ==
          REPORT_INVALID && req == NULL,
          "feed: a request for a row that no ring has is not made");
    ar_feed_close(of);
  }
  ar_ring_free(w);
  ar_ring_free(rd);

  /* A schema with fixed_size_binary(-1) makes no ring. A reader makes
   * its ring from the schema that the writer's HELLO has. (2026-12-05:
   * ar_ring_new took the schema, and the reader of a message's body
   * then went backwards by the count of rows.) */
  {
    struct ArrowSchema a = mk("w:-1", "a", 0, 0, NULL);
    struct ArrowSchema b = mk("w:8", "b", 0, 0, NULL);
    struct ArrowSchema *kids[] = { &a, &b };
    struct ArrowSchema top = mk("+s", "", 0, 2, kids);
    ArRing *neg = NULL;
    CHECK(ar_ring_new(&top, 1000, NULL, &neg, &R) == REPORT_INVALID &&
          neg == NULL && strstr(R.error, "width -1") != NULL,
          "a fixed_size_binary of width -1 makes no ring");
  }

  /* two threads: one writes a ring of 256 rows, the other sends it to a
   * reader's ring through a feed. Every row the reader has is the row
   * the writer wrote, and no row is missing unless the writer lapped
   * the feed. */
  {
    struct ArrowSchema v = mk("l", "v", 0, 0, NULL);
    struct ArrowSchema t = mk("u", "t", 0, 0, NULL);
    struct ArrowSchema *kids[] = { &v, &t };
    struct ArrowSchema top = mk("+s", "", 0, 2, kids);
    ArRingOptions opts;
    memset(&opts, 0, sizeof(opts));
    opts.segment_bytes = 4096;
    FeedRace race;
    memset(&race, 0, sizeof race);
    race.rows = 400000;
    OK(ar_ring_new(&top, 256, &opts, &race.ring, &R), NULL, "feed race: ring");
    v = mk("l", "v", 0, 0, NULL);
    t = mk("u", "t", 0, 0, NULL);
    top = mk("+s", "", 0, 2, kids);
    ArRing *reader = NULL;
    OK(ar_ring_new(&top, 256, &opts, &reader, &R), NULL, "feed race: reader");
    ArFeed *rf = open_feed(race.ring, 0, NULL, 0, 0, REPORT_OK);
    pthread_t th;
    pthread_create(&th, NULL, feed_race_writer, &race);
    int64_t got = 0, bad = 0, gaps = 0, expect = 0;
    for (;;) {
      int was_done = atomic_load(&race.done);
      const void *msg = NULL;
      int64_t len = 0, rows = 0;
      Report rep;
      if (ar_feed_next(rf, 0, &msg, &len, &rows, &rep) != REPORT_OK) {
        fprintf(stderr, "FAIL feed race next: %s\n", rep.error);
        bad++;
        break;
      }
      if (rows == 0) {
        if (was_done) break;
        continue;
      }
      ArFeedHeader h;
      ar_feed_header(msg, &h, &rep);
      if (h.row != expect) gaps++;
      if (ar_feed_apply(reader, msg, len, &rep) != REPORT_OK) {
        fprintf(stderr, "FAIL feed race apply: %s\n", rep.error);
        bad++;
        break;
      }
      for (int64_t s = h.row; s < h.row + rows; s++) {
        int64_t x = -1, count = 0;
        const void *d = NULL;
        bool nul = false;
        char want[64];
        int n = snprintf(want, sizeof want, "value-%lld", (long long)s);
        if (ar_get_i64(reader, s, 0, &x, &nul, &rep) != REPORT_OK || x != s ||
            ar_get_var(reader, s, 1, &d, &count, &nul, &rep) != REPORT_OK ||
            count != n || memcmp(d, want, (size_t)n) != 0)
          bad++;
      }
      got += rows;
      expect = h.row + rows;
    }
    pthread_join(th, NULL);
    CHECK(!atomic_load(&race.failed) && bad == 0, "feed race: every row is the row written");
    CHECK(expect == race.rows, "feed race: the feed reaches the last row");
    CHECK(got > 0 && (gaps > 0 || got == race.rows),
          "feed race: no row is missing unless the writer lapped the feed");
    ar_feed_close(rf);
    ar_ring_free(reader);
    ar_ring_free(race.ring);
  }
}

int main(void) {
  /* schema: tv f64, servo{pos i32, vel i32}, mark i32 nullable,
   *         label utf8, samples list<f64> */
  struct ArrowSchema pos = mk("i", "pos", 0, 0, NULL);
  struct ArrowSchema vel = mk("i", "vel", 0, 0, NULL);
  struct ArrowSchema *servo_kids[] = { &pos, &vel };
  struct ArrowSchema servo = mk("+s", "servo", 0, 2, servo_kids);
  struct ArrowSchema tv = mk("g", "tv", 0, 0, NULL);
  struct ArrowSchema mark = mk("i", "mark", ARROW_FLAG_NULLABLE, 0, NULL);
  struct ArrowSchema label = mk("u", "label", 0, 0, NULL);
  struct ArrowSchema lchild = mk("g", "item", 0, 0, NULL);
  struct ArrowSchema *l_kids[] = { &lchild };
  struct ArrowSchema samples = mk("+l", "samples", 0, 1, l_kids);
  struct ArrowSchema *top_kids[] = { &tv, &servo, &mark, &label, &samples };
  struct ArrowSchema top = mk("+s", "", 0, 5, top_kids);

  ArRingOptions opts;
  memset(&opts, 0, sizeof(opts));
  opts.segment_bytes = 4096;    /* small segments: exercise reclaim */

  ArRing *a = NULL;
  OK(ar_ring_new(&top, 512, &opts, &a, &R), NULL, "ring_new");
  if (!a) return 1;

  int32_t L_tv = ar_leaf_index(a, "tv");
  int32_t L_pos = ar_leaf_index(a, "servo.pos");
  int32_t L_vel = ar_leaf_index(a, "servo.vel");
  int32_t L_mark = ar_leaf_index(a, "mark");
  int32_t L_label = ar_leaf_index(a, "label");
  int32_t L_samp = ar_leaf_index(a, "samples");
  CHECK(L_tv >= 0 && L_samp >= 0 && L_pos >= 0, "leaf indices");

  /* second ring, ingest target -- rebuild the schema (consumed above) */
  pos = mk("i", "pos", 0, 0, NULL); vel = mk("i", "vel", 0, 0, NULL);
  servo = mk("+s", "servo", 0, 2, servo_kids);
  tv = mk("g", "tv", 0, 0, NULL);
  mark = mk("i", "mark", ARROW_FLAG_NULLABLE, 0, NULL);
  label = mk("u", "label", 0, 0, NULL);
  lchild = mk("g", "item", 0, 0, NULL);
  samples = mk("+l", "samples", 0, 1, l_kids);
  top = mk("+s", "", 0, 5, top_kids);
  ArRing *b = NULL;
  OK(ar_ring_new(&top, 2048, &opts, &b, &R), NULL, "ring_new b");

  /* ---- soak: 100k rows through a 512 ring; relation + stream every
   * 1000; every stream fed into ring b ---------------------------------- */
  const int64_t N = 100000;
  char strbuf[128];
  double listbuf[8];
  int64_t b_ingested = 0;
  for (int64_t i = 0; i < N; i++) {
    OK(ar_row_begin(a, NULL, &R), a, "row_begin");
    OK(ar_set_f64(a, L_tv, (double)i * 0.5, &R), a, "set tv");
    OK(ar_set_i64(a, L_pos, i * 10, &R), a, "set pos");
    OK(ar_set_i64(a, L_vel, -i, &R), a, "set vel");
    if (i % 2 == 0) OK(ar_set_i64(a, L_mark, i, &R), a, "set mark");
    /* every 97th value oversized (> 4096-byte segment) */
    if (i % 97 == 0) {
      static char big[6000];
      memset(big, 'B', sizeof(big));
      OK(ar_set_bytes(a, L_label, big, sizeof(big), &R), a, "set big label");
      /* the oversized value is taken, and the call's report says so in
       * one warning line: the core wrote nothing anywhere */
      CHECK(R.lines == 1 && R.dropped == 0 &&
            R.line[0].level == REPORT_WARNING &&
            strstr(R.line[0].text, "oversized value: 6000 elements") != NULL &&
            R.line[0].mono > 0 && R.line[0].wall > 1e9,
            "an oversized value makes one warning line");
    } else {
      int len = snprintf(strbuf, sizeof(strbuf), "value-%lld", (long long)i);
      OK(ar_set_bytes(a, L_label, strbuf, len, &R), a, "set label");
      CHECK(R.lines == 0, "a value that fits makes no line");
    }
    int nl = (int)(i % 8);
    for (int j = 0; j < nl; j++) listbuf[j] = (double)j;
    OK(ar_set_list(a, L_samp, listbuf, nl, &R), a, "set list");
    if (i % 5 == 4) OK(ar_commit(a, NULL, &R), a, "commit");

    if (i % 1000 == 999) {
      OK(ar_commit(a, NULL, &R), a, "commit@rel");
      ArRecordSet *rs = NULL;
      OK(ar_pin(a, 0, INT64_MAX, &rs, &R), a, "relation");
      CHECK(ar_recordset_hi(rs) - ar_recordset_lo(rs) > 0, "relation size");
      struct ArrowArrayStream stream;
      OK(ar_recordset_stream(rs, &stream, &R), a, "stream");
      /* release BEFORE draining: batches must keep everything alive */
      ar_recordset_release(rs);
      OK(ar_append_stream(b, &stream, &R), b, "append_stream");
      b_ingested = ar_newest_seq(b) + 1;
    }
  }
  OK(ar_commit(a, NULL, &R), a, "final commit");
  CHECK(ar_newest_seq(a) == N - 1, "a newest");
  CHECK(b_ingested > 0 && ar_newest_seq(b) == b_ingested - 1, "b ingested");

  /* spot-check content parity for the newest shared row */
  {
    int64_t seq_b = ar_newest_seq(b);
    double tvb = 0; bool nul = false;
    OK(ar_get_f64(b, seq_b, L_tv, &tvb, &nul, &R), b, "b get tv");
    const void *d; int64_t n;
    OK(ar_get_var(b, seq_b, L_label, &d, &n, &nul, &R), b, "b get label");
    CHECK(!nul && n > 0, "b label present");
  }

  /* pool bounded despite 100k strings through 4KB segments */
  CHECK(ar_pool_segment_count(a, L_label) < 64, "label pool bounded");
  CHECK(ar_pool_segment_count(a, L_samp) < 64, "samples pool bounded");
  CHECK(ar_pool_oversized_count(a, L_label) == (N + 96) / 97, "oversized count");

  /* ---- pin stall + staleness ------------------------------------------- */
  {
    ArRecordSet *rs = NULL;
    OK(ar_pin(a, 0, INT64_MAX, &rs, &R), a, "pin relation");
    /* the writer does not wait in the core: the call answers
     * REPORT_BLOCKED at once, names the pin and its age by the core's
     * clock, and changes nothing */
    int64_t newest = ar_newest_seq(a);
    ar_test_set_clock(1, 2e9, 1e9 + 12.5);
    int st = ar_row_begin(a, NULL, &R);
    ar_test_set_clock(0, 0, 0);
    CHECK(st == REPORT_BLOCKED && R.status == REPORT_BLOCKED,
          "pin stalls writer");
    CHECK(strstr(R.error, "is blocked by a pin on [") != NULL &&
          strstr(R.error, "a whole ring behind the writer") != NULL,
          "the stall names the pin");
    CHECK(R.lines == 0, "a stall makes no line");
    st = ar_row_begin(a, NULL, &R);
    CHECK(st == REPORT_BLOCKED, "still blocked: the call may be made again");
    OK(ar_commit(a, NULL, &R), a, "commit while blocked");
    CHECK(ar_newest_seq(a) == newest, "a blocked call took no row");
    ar_recordset_release(rs);
    OK(ar_row_begin(a, NULL, &R), a, "unblocked");
    OK(ar_commit(a, NULL, &R), a, "commit after pin");
    double x; bool nul;
    st = ar_get_f64(a, 0, L_tv, &x, &nul, &R);
    CHECK(st == REPORT_STALE && R.error[0] != 0, "old seq stale");
    /* a call must be given a report */
    CHECK(ar_get_f64(a, ar_newest_seq(a), L_tv, &x, &nul, NULL)
          == REPORT_INVALID, "no report: refused");
    newest = ar_newest_seq(a);
    CHECK(ar_row_begin(a, NULL, NULL) == REPORT_INVALID,
          "no report: refused");
    OK(ar_commit(a, NULL, &R), a, "commit after a refused call");
    CHECK(ar_newest_seq(a) == newest, "no report: no row taken");
  }

  /* ---- wire map ---------------------------------------------------------- */
  {
    int32_t leaves[] = { L_tv, L_pos };
    int32_t offs[] = { 0, 8 };
    int32_t sizes[] = { 8, 4 };
    ArWireMap *wm = NULL;
    OK(ar_wiremap_new(a, leaves, offs, sizes, 2, &wm, &R), a, "wiremap");
    unsigned char frame[12];
    double fv = 123.25; int32_t fp = 77;
    memcpy(frame, &fv, 8); memcpy(frame + 8, &fp, 4);
    OK(ar_row_begin(a, NULL, &R), a, "row for wire");
    OK(ar_from_wire(a, wm, frame, 12, &R), a, "from_wire");
    OK(ar_set_bytes(a, L_label, "w", 1, &R), a, "wire label");
    OK(ar_set_list(a, L_samp, listbuf, 0, &R), a, "wire list");
    OK(ar_commit(a, NULL, &R), a, "wire commit");
    unsigned char back[12];
    OK(ar_to_wire(a, wm, ar_newest_seq(a), back, 12, &R), a, "to_wire");
    CHECK(memcmp(frame, back, 12) == 0, "wire roundtrip");
    ar_wiremap_free(wm);
  }

  ar_ring_free(a);
  ar_ring_free(b);

  /* ---- a pin's age is counted on the core's clock ---------------------- */
  {
    struct ArrowSchema f0 = mk("l", "v", 0, 0, NULL);
    struct ArrowSchema *kids2[] = { &f0 };
    struct ArrowSchema top2 = mk("+s", "", 0, 1, kids2);
    ArRing *r2 = NULL;
    OK(ar_ring_new(&top2, 4, NULL, &r2, &R), NULL, "age ring");
    for (int i = 0; i < 4; i++) {
      OK(ar_row_begin(r2, NULL, &R), r2, "age row");
      OK(ar_set_i64(r2, 0, i, &R), r2, "age set");
    }
    OK(ar_commit(r2, NULL, &R), r2, "age commit");
    ar_test_set_clock(1, 2e9, 1000.0);
    ArRecordSet *held = NULL;
    OK(ar_pin(r2, 0, 1, &held, &R), r2, "age pin");
    ar_test_set_clock(1, 2e9, 1012.5);
    CHECK(ar_row_begin(r2, NULL, &R) == REPORT_BLOCKED &&
          strstr(R.error, "a pin on [0, 1) held 12.5s") != NULL,
          "the stall says how long the pin was held");
    ar_test_set_clock(0, 0, 0);
    ar_recordset_release(held);
    OK(ar_row_begin(r2, NULL, &R), r2, "age unblocked");
    ar_ring_free(r2);
  }

  /* ---- a jump in the row numbers: taken, with one warning line ---- */
  {
    struct ArrowSchema f0 = mk("l", "v", 0, 0, NULL);
    struct ArrowSchema *kids2[] = { &f0 };
    struct ArrowSchema top2 = mk("+s", "", 0, 1, kids2);
    ArRing *src = NULL, *dst = NULL;
    OK(ar_ring_new(&top2, 64, NULL, &src, &R), NULL, "gap source");
    f0 = mk("l", "v", 0, 0, NULL);
    top2 = mk("+s", "", 0, 1, kids2);
    OK(ar_ring_new(&top2, 64, NULL, &dst, &R), NULL, "gap target");
    for (int i = 0; i < 8; i++) {
      OK(ar_row_begin(src, NULL, &R), src, "gap row");
      OK(ar_set_i64(src, 0, i, &R), src, "gap set");
    }
    OK(ar_commit(src, NULL, &R), src, "gap commit");
    int64_t at[] = { 0, 100 };      /* rows 0..3 at 0, rows 4..7 at 100 */
    for (int k = 0; k < 2; k++) {
      ArChunks *cur = NULL;
      OK(ar_chunks_open(src, k * 4, k * 4 + 4, 4, &cur, &R), src, "gap open");
      struct ArrowArray batch;
      int64_t first = -1;
      OK(ar_chunks_next(cur, &batch, &first, &R), src, "gap next");
      CHECK(batch.release != NULL && first == k * 4, "gap batch");
      OK(ar_append_batch_at(dst, &batch, at[k], &R), dst, "gap append");
      if (k == 0)
        CHECK(R.lines == 0, "rows in order make no line");
      else
        CHECK(R.lines == 1 && R.line[0].level == REPORT_WARNING &&
              strstr(R.line[0].text, "GAP: jumped seq 4 -> 100 (96 rows "
                     "never received)") != NULL,
              "a jump makes one warning line");
      if (batch.release) batch.release(&batch);
      ar_chunks_free(cur);
    }
    CHECK(ar_newest_seq(dst) == 103 && ar_oldest_seq(dst) == 100, "gap axis");
    ar_ring_free(src);
    ar_ring_free(dst);
  }

  /* ---- a pin taken before a jump in the row numbers holds its slots:
   * after a jump the row that has a slot is not always the row a whole
   * ring behind the writer ---- */
  {
    struct ArrowSchema f0 = mk("l", "v", 0, 0, NULL);
    struct ArrowSchema *kids2[] = { &f0 };
    struct ArrowSchema top2 = mk("+s", "", 0, 1, kids2);
    ArRing *src = NULL, *dst = NULL;
    OK(ar_ring_new(&top2, 64, NULL, &src, &R), NULL, "jump source");
    f0 = mk("l", "v", 0, 0, NULL);
    top2 = mk("+s", "", 0, 1, kids2);
    OK(ar_ring_new(&top2, 8, NULL, &dst, &R), NULL, "jump target");
    for (int i = 0; i < 16; i++) {
      OK(ar_row_begin(src, NULL, &R), src, "jump row");
      OK(ar_set_i64(src, 0, i, &R), src, "jump set");
    }
    OK(ar_commit(src, NULL, &R), src, "jump commit");
    const int64_t *slots =
        (const int64_t *)(uintptr_t)ar_leaf_data_address(dst, 0);
    OK(feed(src, dst, 0, 8, 0), dst, "rows 0..7: the ring is full");
    ArRecordSet *held = NULL;
    OK(ar_pin(dst, 2, 4, &held, &R), dst, "pin rows 2 and 3");
    /* rows 100..103 go in slots 4..7, which the pin does not hold */
    OK(feed(src, dst, 8, 4, 100), dst, "a jump past the pin's slots");
    CHECK(ar_newest_seq(dst) == 103 && ar_oldest_seq(dst) == 100, "jump axis");
    /* rows 104..107 need slots 0..3; rows 2 and 3 are still pinned there */
    int st = feed(src, dst, 12, 4, 104);
    CHECK(st == REPORT_BLOCKED &&
          strstr(R.error, "writer stalled at seq 106") != NULL &&
          strstr(R.error, "a pin on [2, 4)") != NULL,
          "a pin from before the jump stalls the writer at its slot");
    CHECK(ar_newest_seq(dst) == 103, "no row of the refused batch is taken");
    CHECK(slots[0] == 0 && slots[1] == 1 && slots[2] == 2 && slots[3] == 3,
          "the pinned rows have their own values");
    ar_recordset_release(held);
    OK(feed(src, dst, 12, 4, 104), dst, "the pin is gone: the rows are taken");
    CHECK(ar_newest_seq(dst) == 107 && slots[2] == 14, "rows after the pin");
    ar_ring_free(src);
    ar_ring_free(dst);
  }

  /* ---- a pin on the oldest rows of a full ring holds them while
   * another thread writes: one row at a time, then in batches (a pin
   * and the writer chose at the same moment, and the pinned rows were
   * written over; found 2026-12-05) ---- */
  for (int batch_rows = 0; batch_rows <= 16; batch_rows += 16) {
    struct ArrowSchema f0 = mk("l", "v", 0, 0, NULL);
    struct ArrowSchema *kids2[] = { &f0 };
    struct ArrowSchema top2 = mk("+s", "", 0, 1, kids2);
    Race w;
    memset(&w, 0, sizeof(w));
    atomic_init(&w.stop, 0);
    atomic_init(&w.failed, 0);
    atomic_init(&w.written, 0);
    w.batch_rows = batch_rows;
    OK(ar_ring_new(&top2, 256, NULL, &w.ring, &R), NULL, "race ring");
    f0 = mk("l", "v", 0, 0, NULL);
    top2 = mk("+s", "", 0, 1, kids2);
    OK(ar_ring_new(&top2, 64, NULL, &w.src, &R), NULL, "race source");
    pthread_t t;
    pthread_create(&t, NULL, race_writer, &w);
    long long wrong = race_reader(&w, 256, 300000);
    long long before = atomic_load(&w.written);
    atomic_store(&w.stop, 1);
    pthread_join(t, NULL);
    CHECK(!atomic_load(&w.failed), "the writer had no error");
    CHECK(before > 8 * 256, "the writer wrote while the reader pinned");
    if (wrong)
      fprintf(stderr, "  %lld pinned rows had another row's value (%s)\n",
              wrong, batch_rows ? "batches" : "one row at a time");
    CHECK(wrong == 0, batch_rows ? "a pin holds its rows against batches"
                                 : "a pin holds its rows against row writes");
    ar_ring_free(w.ring);
    ar_ring_free(w.src);
  }

  /* ---- allocator fault injection: every alloc failure is a loud
   * REPORT_NO_MEMORY, never a crash or a leak (ASan verifies) ---- */
  {
    int built = 0, refused = 0;
    for (int budget = 0; budget < 64; budget++) {
      struct ArrowSchema g0 = mk("l", "v", 0, 0, NULL);
      struct ArrowSchema g1 = mk("u", "s", 2, 0, NULL);
      struct ArrowSchema *gk[] = { &g0, &g1 };
      struct ArrowSchema gt2 = mk("+s", "", 0, 2, gk);
      ArRing *rr = NULL;
      ar_test_set_alloc_budget(budget);
      int st = ar_ring_new(&gt2, 128, NULL, &rr, &R);
      ar_test_set_alloc_budget(-1);
      if (st != REPORT_OK) {
        CHECK(st == REPORT_NO_MEMORY && R.error[0] != 0 && rr == NULL,
              "nomem is the only failure mode");
        refused++;
        continue;
      }
      for (int i = 0; i < 10; i++) {
        OK(ar_row_begin(rr, NULL, &R), rr, "fi row");
        OK(ar_set_i64(rr, 0, i, &R), rr, "fi set");
        OK(ar_set_bytes(rr, 1, "abc", 3, &R), rr, "fi str");
      }
      OK(ar_commit(rr, NULL, &R), rr, "fi commit");
      ar_ring_free(rr);
      built++;
    }
    CHECK(built > 0, "some budgets succeed");
    CHECK(refused > 0, "some budgets fail");
  }

  feed_tests();

  if (failures == 0) printf("san_test: all checks passed\n");
  return failures ? 1 : 0;
}
