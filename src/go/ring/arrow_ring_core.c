/* arrow_ring.c — v1 implementation of the arrow-ring C core.
 *
 * Covers: ring lifecycle over an ArrowSchema, leaf-indexed set/get,
 * commit/pins, the segmented var-width pool, and record-set
 * export as ArrowArrayStream (zero-copy chunks).
 *
 * How a call reports is report.h: a status, and the reason and the
 * lines for the host's log in the Report the caller passed. The core
 * writes nowhere, calls no host function and never waits.
 *
 * C11. Single writer thread per ring; readers on any thread; pins are
 * mutex-guarded; the row counts are atomics so readers see committed counts
 * without locks.
 */

#include "arrow_ring.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* ---- how a call reports (report.h) -------------------------------------- */

/* The call failed: the status and the reason, into its report. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((format(printf, 3, 4)))
#endif
static int err(Report *report, int s, const char *fmt, ...) {
  __builtin_va_list ap;
  __builtin_va_start(ap, fmt);
  vsnprintf(report->error, sizeof(report->error), fmt, ap);
  __builtin_va_end(ap);
  return report->status = s;
}

/* The first line of every public function that takes a Report. */
#define BEGIN(report) \
  do { if (!report_begin(report)) return REPORT_INVALID; } while (0)

/* ---- allocator --------------------------------------------------------- */

/* For tests: how many more allocations work; under 0, all of them. */
static atomic_llong g_alloc_budget = -1;

void ar_test_set_alloc_budget(int64_t allow) {
  atomic_store(&g_alloc_budget, allow);
}

static void *default_alloc(int64_t n) {
  long long budget = atomic_load(&g_alloc_budget);
  if (budget >= 0) {
    if (budget == 0) return NULL;
    atomic_store(&g_alloc_budget, budget - 1);
  }
  void *p = NULL;
  if (posix_memalign(&p, 64, (size_t)(n > 0 ? n : 1)) != 0) return NULL;
  memset(p, 0, (size_t)n);
  return p;
}

static void default_free(void *p, int64_t n) {
  (void)n;
  free(p);
}

/* ---- the clock (report.h: TIME) ------------------------------------------ */

static ReportClock g_clock;

static double now_mono(void) { return report_mono(&g_clock); }

void ar_test_set_clock(int fixed, double wall, double mono) {
  g_clock.fixed = fixed;
  g_clock.wall = wall;
  g_clock.mono = mono;
}

/* ---- half floats --------------------------------------------------------- */

static uint16_t f32_to_f16(float f) {
  union { float f; uint32_t u; } v = { f };
  uint32_t x = v.u;
  uint32_t sign = (x >> 16) & 0x8000u;
  int32_t exp = (int32_t)((x >> 23) & 0xffu) - 127 + 15;
  uint32_t man = x & 0x7fffffu;
  if (exp <= 0) return (uint16_t)sign;            /* flush to zero */
  if (exp >= 31) return (uint16_t)(sign | 0x7c00u);
  return (uint16_t)(sign | ((uint32_t)exp << 10) | (man >> 13));
}

static float f16_to_f32(uint16_t h) {
  uint32_t sign = ((uint32_t)h & 0x8000u) << 16;
  int32_t exp = (h >> 10) & 0x1f;
  uint32_t man = h & 0x3ffu;
  uint32_t x;
  if (exp == 0) {
    if (man == 0) {
      x = sign;
    } else {
      int32_t e = 127 - 15 + 1;
      while (!(man & 0x400u)) { man <<= 1; e--; }
      man &= 0x3ffu;
      x = sign | ((uint32_t)e << 23) | (man << 13);
    }
  } else if (exp == 31) {
    x = sign | 0x7f800000u | (man << 13);
  } else {
    x = sign | ((uint32_t)(exp - 15 + 127) << 23) | (man << 13);
  }
  union { uint32_t u; float f; } v = { x };
  return v.f;
}

/* ---- bit helpers --------------------------------------------------------- */

static inline void bit_set(uint8_t *b, int64_t i)   { b[i >> 3] |= (uint8_t)(1u << (i & 7)); }
static inline void bit_clear(uint8_t *b, int64_t i) { b[i >> 3] &= (uint8_t)~(1u << (i & 7)); }
static inline bool bit_test(const uint8_t *b, int64_t i) { return (b[i >> 3] >> (i & 7)) & 1u; }

/* ---- leaf model ----------------------------------------------------------- */

enum { K_PRIM, K_BOOL, K_BYTES, K_FSL, K_VAR };
enum { C_SIGNED, C_UNSIGNED, C_FLOAT };   /* prim class */

typedef struct Seg { int64_t start, n; uint8_t *data; int64_t nbytes; } Seg;

/* THE SEGMENT TABLE. `segs` and `n_segs` are changed by the writer's
 * thread alone, and only with *mu held (the ring's seg_mu): a new
 * segment (pool_append) and segments dropped (pool_reclaim). A thread
 * that is not the writer's reads the table with *mu held, and only
 * through pool_find, which copies the entry out. The writer's thread
 * reads its own table with no lock. A segment's bytes stay where they
 * are while a pin holds a row in them, so a reader copies from the
 * entry it took after the lock is gone. Before 2026-12-06 no lock was
 * taken: a reader's look in the table could meet the writer's realloc
 * or memmove of it. */
typedef struct Pool {
  int64_t itemsize, seg_elems, cursor;
  pthread_mutex_t *mu;
  Seg *segs; int32_t n_segs, cap_segs;
  uint8_t **freelist; int32_t n_free, cap_free;
  int64_t oversized, skipped;
} Pool;

typedef struct Leaf {
  char *path;
  int kind;
  int cls;            /* prim/fsl element class */
  int64_t itemsize;   /* prim/fsl element bytes; var element bytes */
  int64_t width;      /* bytes: row bytes; fsl: elements per row */
  bool nullable;
  bool large_offsets; /* var */
  bool is_list;       /* var: list vs utf8/binary */
  uint8_t *data;      /* prim/bytes/fsl storage; bool bits */
  uint8_t *valid;     /* bitmap or NULL */
  int64_t *starts, *lens;  /* var */
  Pool pool;
  int64_t data_nbytes, valid_nbytes;
} Leaf;

typedef struct Pin {
  int64_t lo, hi;
  double t0_mono;
  int64_t *var_lo;    /* per var-leaf elem_lo, indexed by var ordinal */
  struct Pin *next;
} Pin;

struct ArRing {
  atomic_int refs;
  struct ArrowSchema schema;      /* deep copy, owned */
  Leaf *leaves; int32_t n_leaves;
  int32_t *var_leaves; int32_t n_var;
  int32_t *nullable_leaves; int32_t n_nullable;
  int64_t capacity;
  atomic_llong pending, committed;
  atomic_int fed;            /* 1: the ring took a feed (ar_feed_begin) */
  atomic_llong live_row;     /* of the feed it took last; -1: not known */
  atomic_llong read_floor;   /* seqs below this are unreadable: rows
                                skipped by a gap-advance (never
                                received locally), and rows a batch
                                is writing over (THE PIN RULE) */
  Pin *pins;
  pthread_mutex_t pin_mu;
  pthread_mutex_t seg_mu;    /* the pools' segment tables (Pool) */
  int64_t segment_bytes;
};

struct ArRecordSet {
  atomic_int refs;
  ArRing *ring;
  int64_t lo, hi;
  Pin *pin;           /* NULL when unpinned (empty set) or released */
  bool released;
};

/* ---- ring ref counting ------------------------------------------------ */

static void ring_ref(ArRing *r) { atomic_fetch_add(&r->refs, 1); }
static void ring_free_now(ArRing *r);
static void ring_unref(ArRing *r) {
  if (atomic_fetch_sub(&r->refs, 1) == 1) ring_free_now(r);
}

/* ---- schema deep copy --------------------------------------------------- */

static void schema_release(struct ArrowSchema *s) {
  if (s->release == NULL) return;
  for (int64_t i = 0; i < s->n_children; i++) {
    if (s->children[i] && s->children[i]->release)
      s->children[i]->release(s->children[i]);
    free(s->children[i]);
  }
  free(s->children);
  free((void *)s->format);
  free((void *)s->name);
  free((void *)s->metadata);
  s->release = NULL;
}

static char *dupstr(const char *s) {
  if (s == NULL) return NULL;
  size_t n = strlen(s) + 1;
  char *d = malloc(n);
  if (d) memcpy(d, s, n);
  return d;
}

/* The bytes of an ArrowSchema's metadata: a count of pairs, and for
 * each pair the key's length, the key, the value's length, the value
 * (the C Data Interface). 0 for none. */
static int64_t metadata_bytes(const char *md) {
  if (md == NULL) return 0;
  int32_t n, len;
  memcpy(&n, md, 4);
  int64_t at = 4;
  for (int32_t i = 0; i < 2 * n; i++) {
    memcpy(&len, md + at, 4);
    at += 4 + len;
  }
  return n > 0 ? at : 0;
}

/* with_metadata: the ring's own copy has the metadata, for the schema
 * that a HELLO of the live feed carries. A copy that a consumer of the
 * rows gets has none. */
static int schema_copy(const struct ArrowSchema *src, struct ArrowSchema *dst,
                       int with_metadata) {
  memset(dst, 0, sizeof(*dst));
  dst->format = dupstr(src->format ? src->format : "");
  dst->name = dupstr(src->name);
  dst->metadata = NULL;
  int64_t md = with_metadata ? metadata_bytes(src->metadata) : 0;
  if (md > 0) {
    char *m = malloc((size_t)md);
    if (!m) return -1;
    memcpy(m, src->metadata, (size_t)md);
    dst->metadata = m;
  }
  dst->flags = src->flags;
  dst->n_children = src->n_children;
  dst->dictionary = NULL;
  if (src->n_children > 0) {
    dst->children = calloc((size_t)src->n_children, sizeof(void *));
    if (!dst->children) return -1;
    for (int64_t i = 0; i < src->n_children; i++) {
      dst->children[i] = calloc(1, sizeof(struct ArrowSchema));
      if (!dst->children[i]) return -1;
      if (schema_copy(src->children[i], dst->children[i], with_metadata) != 0)
        return -1;
    }
  }
  dst->release = schema_release;
  return 0;
}

/* ---- format-string parsing ------------------------------------------------ */

static int parse_prim(const char *f, int *cls, int64_t *itemsize) {
  if (strcmp(f, "c") == 0) { *cls = C_SIGNED;   *itemsize = 1; return 0; }
  if (strcmp(f, "s") == 0) { *cls = C_SIGNED;   *itemsize = 2; return 0; }
  if (strcmp(f, "i") == 0) { *cls = C_SIGNED;   *itemsize = 4; return 0; }
  if (strcmp(f, "l") == 0) { *cls = C_SIGNED;   *itemsize = 8; return 0; }
  if (strcmp(f, "C") == 0) { *cls = C_UNSIGNED; *itemsize = 1; return 0; }
  if (strcmp(f, "S") == 0) { *cls = C_UNSIGNED; *itemsize = 2; return 0; }
  if (strcmp(f, "I") == 0) { *cls = C_UNSIGNED; *itemsize = 4; return 0; }
  if (strcmp(f, "L") == 0) { *cls = C_UNSIGNED; *itemsize = 8; return 0; }
  if (strcmp(f, "e") == 0) { *cls = C_FLOAT;    *itemsize = 2; return 0; }
  if (strcmp(f, "f") == 0) { *cls = C_FLOAT;    *itemsize = 4; return 0; }
  if (strcmp(f, "g") == 0) { *cls = C_FLOAT;    *itemsize = 8; return 0; }
  /* temporal: raw integer ticks */
  if (strcmp(f, "tdD") == 0) { *cls = C_SIGNED; *itemsize = 4; return 0; }
  if (strcmp(f, "tdm") == 0) { *cls = C_SIGNED; *itemsize = 8; return 0; }
  if (strcmp(f, "tts") == 0 || strcmp(f, "ttm") == 0) { *cls = C_SIGNED; *itemsize = 4; return 0; }
  if (strcmp(f, "ttu") == 0 || strcmp(f, "ttn") == 0) { *cls = C_SIGNED; *itemsize = 8; return 0; }
  if (strncmp(f, "ts", 2) == 0 && (f[2]=='s'||f[2]=='m'||f[2]=='u'||f[2]=='n') && f[3]==':')
    { *cls = C_SIGNED; *itemsize = 8; return 0; }
  if (strncmp(f, "tD", 2) == 0 && (f[2]=='s'||f[2]=='m'||f[2]=='u'||f[2]=='n') && f[3]==0)
    { *cls = C_SIGNED; *itemsize = 8; return 0; }
  return -1;
}

/* ---- leaf construction ---------------------------------------------------- */

typedef struct Flatten {
  Leaf *leaves; int32_t n, cap;
} Flatten;

static Leaf *flat_add(Flatten *fl) {
  if (fl->n == fl->cap) {
    fl->cap = fl->cap ? fl->cap * 2 : 8;
    fl->leaves = realloc(fl->leaves, (size_t)fl->cap * sizeof(Leaf));
  }
  Leaf *lf = &fl->leaves[fl->n++];
  memset(lf, 0, sizeof(*lf));
  return lf;
}

static int flatten(const struct ArrowSchema *s, const char *prefix,
                        Flatten *fl, Report *report) {
  for (int64_t i = 0; i < s->n_children; i++) {
    const struct ArrowSchema *c = s->children[i];
    const char *f = c->format;
    char path[512];
    snprintf(path, sizeof(path), "%s%s%s", prefix, prefix[0] ? "." : "",
             c->name ? c->name : "");
    bool nullable = (c->flags & ARROW_FLAG_NULLABLE) != 0;
    if (c->dictionary != NULL)
      return err(report, REPORT_UNSUPPORTED,
                 "field '%s': dictionary unsupported (an encoding, not a "
                 "logical type)", path);
    if (strcmp(f, "+s") == 0) {
      if (nullable)
        return err(report, REPORT_UNSUPPORTED,
                   "field '%s': nullable struct unsupported (declare the "
                   "struct non-nullable; leaves may be nullable)", path);
      int st = flatten(c, path, fl, report);
      if (st != REPORT_OK) return st;
      continue;
    }
    Leaf lf0;
    memset(&lf0, 0, sizeof(lf0));
    lf0.nullable = nullable;
    int cls; int64_t isz;
    if (strcmp(f, "b") == 0) {
      lf0.kind = K_BOOL;
    } else if (parse_prim(f, &cls, &isz) == 0) {
      lf0.kind = K_PRIM; lf0.cls = cls; lf0.itemsize = isz;
    } else if (f[0] == 'd' && f[1] == ':') {
      lf0.kind = K_BYTES;
      lf0.width = strstr(f, ",256") ? 32 : 16;
    } else if (f[0] == 'w' && f[1] == ':') {
      lf0.kind = K_BYTES; lf0.width = atoll(f + 2);
      if (lf0.width < 0)
        return err(report, REPORT_INVALID, "field '%s': fixed_size_binary of "
                   "width %lld; a width is 0 or more", path,
                   (long long)lf0.width);
    } else if (strcmp(f, "u") == 0 || strcmp(f, "U") == 0 ||
               strcmp(f, "z") == 0 || strcmp(f, "Z") == 0) {
      lf0.kind = K_VAR; lf0.itemsize = 1;
      lf0.large_offsets = (f[0] == 'U' || f[0] == 'Z');
    } else if (strcmp(f, "+l") == 0 || strcmp(f, "+L") == 0 ||
               strncmp(f, "+w:", 3) == 0) {
      if (c->n_children != 1)
        return err(report, REPORT_INVALID, "field '%s': malformed list", path);
      const char *cf = c->children[0]->format;
      if (parse_prim(cf, &cls, &isz) != 0)
        return err(report, REPORT_UNSUPPORTED,
                   "field '%s': list of '%s' unsupported (fixed-width "
                   "primitive elements only)", path, cf);
      if (f[1] == 'w') {
        lf0.kind = K_FSL; lf0.cls = cls; lf0.itemsize = isz;
        lf0.width = atoll(f + 3);
        if (lf0.width <= 0)
          return err(report, REPORT_INVALID, "field '%s': bad fixed_size_list", path);
      } else {
        lf0.kind = K_VAR; lf0.cls = cls; lf0.itemsize = isz;
        lf0.is_list = true;
        lf0.large_offsets = (f[1] == 'L');
      }
    } else {
      return err(report, REPORT_UNSUPPORTED,
                 "field '%s': type '%s' unsupported (see arrow_ring "
                 "README for the supported set)", path, f);
    }
    lf0.path = dupstr(path);
    *flat_add(fl) = lf0;
  }
  return REPORT_OK;
}

/* ---- pool ------------------------------------------------------------------ */

static void pool_init(Pool *p, int64_t itemsize, int64_t segment_bytes,
                      pthread_mutex_t *mu) {
  memset(p, 0, sizeof(*p));
  p->mu = mu;
  p->itemsize = itemsize;
  p->seg_elems = segment_bytes / itemsize;
  if (p->seg_elems < 1) p->seg_elems = 1;
}

static void pool_destroy(Pool *p) {
  for (int32_t i = 0; i < p->n_segs; i++)
    default_free(p->segs[i].data, p->segs[i].nbytes);
  for (int32_t i = 0; i < p->n_free; i++)
    default_free(p->freelist[i], p->seg_elems * p->itemsize);
  free(p->segs);
  free(p->freelist);
}

static Seg *pool_append(Pool *p, int64_t start, int64_t n, uint8_t *data,
                        int64_t nbytes) {
  pthread_mutex_lock(p->mu);              /* THE SEGMENT TABLE */
  if (p->n_segs == p->cap_segs) {
    p->cap_segs = p->cap_segs ? p->cap_segs * 2 : 8;
    p->segs = realloc(p->segs, (size_t)p->cap_segs * sizeof(Seg));
  }
  Seg *s = &p->segs[p->n_segs];
  s->start = start; s->n = n; s->data = data; s->nbytes = nbytes;
  p->n_segs++;
  pthread_mutex_unlock(p->mu);
  return s;
}

static Seg *pool_current(Pool *p) {
  if (p->n_segs) {
    Seg *s = &p->segs[p->n_segs - 1];
    if (s->start <= p->cursor && p->cursor < s->start + s->n) return s;
  }
  return NULL;
}

/* The writer's thread, or a caller that holds *mu. */
static int32_t pool_index_of(const Pool *p, int64_t elem) {
  int32_t lo = 0, hi = p->n_segs;
  while (lo < hi) {
    int32_t mid = (lo + hi) / 2;
    if (elem < p->segs[mid].start) hi = mid;
    else if (elem >= p->segs[mid].start + p->segs[mid].n) lo = mid + 1;
    else return mid;
  }
  return -1;
}

/* The segment that holds element `elem`, copied into *out: for a thread
 * that is not the writer's (THE SEGMENT TABLE). false when no segment
 * holds it. */
static bool pool_find(const Pool *p, int64_t elem, Seg *out) {
  pthread_mutex_lock(p->mu);
  int32_t i = pool_index_of(p, elem);
  if (i >= 0) *out = p->segs[i];
  pthread_mutex_unlock(p->mu);
  return i >= 0;
}

/* True when elements a and b are in one segment. *seg is the caller's
 * memory of the last segment found (n 0 to begin): rows that follow
 * each other are in the same one nearly always, and then no lock is
 * taken. */
static bool pool_same_segment(const Pool *p, int64_t a, int64_t b, Seg *seg) {
  if (seg->n == 0 || a < seg->start || a >= seg->start + seg->n)
    if (!pool_find(p, a, seg)) { seg->n = 0; return false; }
  return b >= seg->start && b < seg->start + seg->n;
}

static int pool_alloc(Pool *p, const char *path, const void *data,
                      int64_t nbytes, int64_t *out_start, int64_t *out_n,
                      Report *report) {
  int64_t n = nbytes / p->itemsize;
  if (n == 0) { *out_start = p->cursor; *out_n = 0; return REPORT_OK; }
  if (n > p->seg_elems) {
    Seg *cur = pool_current(p);
    if (cur) p->cursor = cur->start + cur->n;
    uint8_t *buf = default_alloc(nbytes);
    if (!buf) return err(report, REPORT_NO_MEMORY, "pool alloc %lld bytes", (long long)nbytes);
    memcpy(buf, data, (size_t)nbytes);
    pool_append(p, p->cursor, n, buf, nbytes);
    *out_start = p->cursor;
    p->cursor += n;
    *out_n = n;
    p->oversized++;
    report_line(report, &g_clock, REPORT_WARNING,
                "[arrow_ring] oversized value: %lld elements (%lld bytes) in "
                "%s (#%lld)", (long long)n, (long long)nbytes, path,
                (long long)p->oversized);
    return REPORT_OK;
  }
  Seg *cur = pool_current(p);
  if (cur == NULL || (p->cursor - cur->start) + n > cur->n) {
    if (cur) {
      p->skipped += cur->n - (p->cursor - cur->start);
      p->cursor = cur->start + cur->n;
    }
    uint8_t *buf;
    int64_t nb = p->seg_elems * p->itemsize;
    if (p->n_free) buf = p->freelist[--p->n_free];
    else {
      buf = default_alloc(nb);
      if (!buf) return err(report, REPORT_NO_MEMORY, "pool segment %lld bytes", (long long)nb);
    }
    cur = pool_append(p, p->cursor, p->seg_elems, buf, nb);
  }
  int64_t off = (p->cursor - cur->start) * p->itemsize;
  memcpy(cur->data + off, data, (size_t)nbytes);
  *out_start = p->cursor;
  p->cursor += n;
  *out_n = n;
  return REPORT_OK;
}

/* Spare segments kept for reuse. Steady state cycles the freelist
 * 0..1 deep (a dying segment is immediately wanted for the next
 * fill), so two spares mean no allocator traffic in normal running.
 * Anything beyond two is spike residue -- a burst that grew the pool
 * while pins held the reclaim floor -- and is returned to the
 * allocator as the wrap passes it. The invariant: pool memory ~=
 * live window + pinned sets + current segment + two spares, with
 * transients decaying at wrap speed (nothing is immortal). */
#define POOL_SPARES 2

static void pool_reclaim(Pool *p, int64_t floor) {
  int32_t drop = 0;
  while (drop < p->n_segs &&
         p->segs[drop].start + p->segs[drop].n <= floor)
    drop++;
  for (int32_t i = 0; i < drop; i++) {
    Seg *s = &p->segs[i];
    if (s->n == p->seg_elems && p->n_free < POOL_SPARES) {
      if (p->n_free == p->cap_free) {
        p->cap_free = p->cap_free ? p->cap_free * 2 : 8;
        p->freelist = realloc(p->freelist,
                              (size_t)p->cap_free * sizeof(void *));
      }
      p->freelist[p->n_free++] = s->data;
    } else {
      default_free(s->data, s->nbytes);
    }
  }
  if (drop) {
    pthread_mutex_lock(p->mu);            /* THE SEGMENT TABLE */
    memmove(p->segs, p->segs + drop,
            (size_t)(p->n_segs - drop) * sizeof(Seg));
    p->n_segs -= drop;
    pthread_mutex_unlock(p->mu);
  }
}

/* Reclaim retired segments of a var leaf before growing its pool.
 * Floor = the pool start of `oldest`, the oldest row still live once
 * the caller's write lands, held down by every pin's var_lo. The
 * caller names that row: its slot must not have been overwritten yet
 * (a batch wrapping past the ring's end is ingested in two spans, and
 * the second span once read the floor from a slot the first had just
 * overwritten, freeing live rows' strings -- found 2026-10-27). Runs
 * on EVERY allocation path into the pool -- the setters AND bulk
 * ingest (a ring fed only by ar_append_batch, i.e. every connected
 * subscriber, must reclaim too; missing this grew subscriber pools
 * without bound, found by the torture rig). */
static void pool_retire(ArRing *r, Leaf *lf, int64_t oldest) {
  if (atomic_load(&r->committed) <= 0) return;
  int32_t leaf = (int32_t)(lf - r->leaves);
  if (oldest < 0) oldest = 0;
  int64_t floor = lf->starts[oldest % r->capacity];
  pthread_mutex_lock(&r->pin_mu);
  int32_t vi = 0;
  for (int32_t i = 0; i < r->n_var; i++)
    if (r->var_leaves[i] == leaf) { vi = i; break; }
  for (Pin *p = r->pins; p; p = p->next)
    if (p->var_lo[vi] < floor) floor = p->var_lo[vi];
  pthread_mutex_unlock(&r->pin_mu);
  pool_reclaim(&lf->pool, floor);
}

/* ---- ring lifecycle ---------------------------------------------------------- */

int ar_ring_new(const struct ArrowSchema *schema, int64_t capacity,
                     const ArRingOptions *opts, ArRing **out,
                     Report *report) {
  BEGIN(report);
  *out = NULL;
  if (schema == NULL || strcmp(schema->format, "+s") != 0)
    return err(report, REPORT_INVALID, "schema must be a struct-typed ArrowSchema");
  if (schema->n_children == 0)
    return err(report, REPORT_INVALID, "schema has no fields");
  if (capacity <= 0)
    return err(report, REPORT_INVALID, "capacity must be positive");

  ArRing *r = calloc(1, sizeof(ArRing));
  if (!r) return err(report, REPORT_NO_MEMORY, "ring alloc");
  atomic_init(&r->refs, 1);
  atomic_init(&r->pending, 0);
  atomic_init(&r->committed, 0);
  atomic_init(&r->fed, 0);
  atomic_init(&r->live_row, -1);
  pthread_mutex_init(&r->pin_mu, NULL);
  pthread_mutex_init(&r->seg_mu, NULL);
  r->capacity = capacity;
  r->segment_bytes = 1 << 20;
  if (opts) {
    if (opts->segment_bytes > 0) r->segment_bytes = opts->segment_bytes;
  }

  Flatten fl = {0};
  int st = flatten(schema, "", &fl, report);
  if (st != REPORT_OK) { free(fl.leaves); free(r); return st; }
  r->leaves = fl.leaves;
  r->n_leaves = fl.n;

  if (schema_copy(schema, &r->schema, 1) != 0) {
    free(r);
    return err(report, REPORT_NO_MEMORY, "schema copy");
  }

  int64_t nbits = (capacity + 7) / 8;
  bool oom = false;    /* every allocation checked; partial builds are
                          torn down by ring_free_now (NULL-tolerant) */
  for (int32_t i = 0; i < r->n_leaves; i++) {
    Leaf *lf = &r->leaves[i];
    if (lf->nullable) {
      lf->valid_nbytes = nbits;
      lf->valid = default_alloc(nbits);
      if (!lf->valid) oom = true;
    }
    switch (lf->kind) {
      case K_PRIM: lf->data_nbytes = capacity * lf->itemsize; break;
      case K_BOOL: lf->data_nbytes = nbits; break;
      case K_BYTES: lf->data_nbytes = capacity * lf->width; break;
      case K_FSL: lf->data_nbytes = capacity * lf->width * lf->itemsize; break;
      case K_VAR:
        lf->starts = default_alloc(capacity * 8);
        lf->lens = default_alloc(capacity * 8);
        if (!lf->starts || !lf->lens) oom = true;
        pool_init(&lf->pool, lf->itemsize, r->segment_bytes, &r->seg_mu);
        r->n_var++;
        break;
    }
    if (lf->data_nbytes) {
      lf->data = default_alloc(lf->data_nbytes);
      if (!lf->data) oom = true;
    }
    if (lf->nullable) r->n_nullable++;
  }
  r->var_leaves = calloc((size_t)(r->n_var ? r->n_var : 1), sizeof(int32_t));
  r->nullable_leaves = calloc((size_t)(r->n_nullable ? r->n_nullable : 1),
                              sizeof(int32_t));
  if (oom || r->var_leaves == NULL || r->nullable_leaves == NULL) {
    ring_free_now(r);
    return err(report, REPORT_NO_MEMORY, "ring storage allocation failed "
               "(capacity %lld rows)", (long long)capacity);
  }
  int32_t v = 0, nn = 0;
  for (int32_t i = 0; i < r->n_leaves; i++) {
    if (r->leaves[i].kind == K_VAR) r->var_leaves[v++] = i;
    if (r->leaves[i].nullable) r->nullable_leaves[nn++] = i;
  }
  /* We consumed the caller's schema (C-interface ownership transfer). */
  if (schema->release)
    ((struct ArrowSchema *)schema)->release((struct ArrowSchema *)schema);
  *out = r;
  return REPORT_OK;
}

static void ring_free_now(ArRing *r) {
  for (int32_t i = 0; i < r->n_leaves; i++) {
    Leaf *lf = &r->leaves[i];
    if (lf->data) default_free(lf->data, lf->data_nbytes);
    if (lf->valid) default_free(lf->valid, lf->valid_nbytes);
    if (lf->starts) default_free(lf->starts, r->capacity * 8);
    if (lf->lens) default_free(lf->lens, r->capacity * 8);
    if (lf->kind == K_VAR) pool_destroy(&lf->pool);
    free(lf->path);
  }
  free(r->leaves);
  free(r->var_leaves);
  free(r->nullable_leaves);
  if (r->schema.release) r->schema.release(&r->schema);
  pthread_mutex_destroy(&r->pin_mu);
  pthread_mutex_destroy(&r->seg_mu);
  free(r);
}

void ar_ring_free(ArRing *ring) {
  if (ring) ring_unref(ring);
}

/* ---- leaves --------------------------------------------------------------- */

int32_t ar_leaf_index(const ArRing *r, const char *path) {
  for (int32_t i = 0; i < r->n_leaves; i++)
    if (strcmp(r->leaves[i].path, path) == 0) return i;
  return -1;
}

int32_t ar_leaf_count(const ArRing *r) { return r->n_leaves; }

const char *ar_leaf_path(const ArRing *r, int32_t leaf) {
  return (leaf >= 0 && leaf < r->n_leaves) ? r->leaves[leaf].path : NULL;
}

/* ---- pins ------------------------------------------------------------------- */

/* THE PIN RULE. A pin holds the SLOTS of its rows: while it is linked,
 * the writer writes into none of them. Two steps make that true, and
 * each is one hold of pin_mu:
 *   - a pin reads the readable window, takes its rows from it and links
 *     itself (pin_rows);
 *   - the writer looks for a pin on the slots it needs and takes the
 *     rows in those slots out of the readable window: `pending` for one
 *     row (ar_row_begin), `read_floor` for a batch (append_at).
 * So one of the two went first. The pin went first: the writer finds it
 * and answers REPORT_BLOCKED. The writer went first: the pin does not
 * include the rows the writer is about to write over.
 * Before 2026-12-05 neither step was one hold. A pin chose the oldest
 * row, the writer found no pin and used that row's slot, and then the
 * pin was linked: a held record set showed a newer row's values. A
 * batch moved `pending` only after its copy, so the rows it was writing
 * over were still called readable. */

/* The first row of [seq, seq + n) whose slot a pin holds, and that pin;
 * NULL when no pin holds any of them. A pin on [lo, hi) holds the slot
 * of a row when one of its own rows has that slot: (row - lo) modulo
 * the capacity is below hi - lo. With no jump in the row numbers that
 * pinned row is `row - capacity`. After a jump (ar_append_batch_at) it
 * can be an older row, so the test is on the slot and not on the row a
 * whole ring behind. The caller holds pin_mu. */
static const Pin *pin_on_slots(const ArRing *r, int64_t seq, int64_t n,
                               int64_t *at) {
  const Pin *found = NULL;
  for (const Pin *p = r->pins; p; p = p->next) {
    int64_t d = (seq - p->lo) % r->capacity;  /* seq has the slot of lo + d */
    if (d < 0) d += r->capacity;
    int64_t i;                    /* the first of the n rows this pin holds */
    if (d < p->hi - p->lo) i = 0;
    else if (r->capacity - d < n) i = r->capacity - d;
    else continue;
    if (found == NULL || seq + i < *at) { found = p; *at = seq + i; }
  }
  return found;
}

/* REPORT_BLOCKED: the writer needs the slot of row `seq`, and `pin`
 * (the caller's copy) holds it. The reason names the pin. The core does
 * not wait (report.h): the host waits and calls again. */
static int blocked(const ArRing *r, int64_t seq, const Pin *pin,
                   Report *report) {
  int64_t d = (seq - pin->lo) % r->capacity;
  if (d < 0) d += r->capacity;
  int64_t held = pin->lo + d;
  return err(report, REPORT_BLOCKED,
             "writer stalled at seq %lld: recycling seq %lld is blocked "
             "by a pin on [%lld, %lld) held %.1fs, %s", (long long)seq,
             (long long)held, (long long)pin->lo, (long long)pin->hi,
             now_mono() - pin->t0_mono,
             held == seq - r->capacity
                 ? "a whole ring behind the writer"
                 : "taken before a jump in the row numbers");
}

/* ---- write side ---------------------------------------------------------------- */

int ar_row_begin(ArRing *r, int64_t *out_seq, Report *report) {
  BEGIN(report);
  /* THE PIN RULE: the look for a pin and the step of `pending` are one
   * hold of pin_mu. */
  pthread_mutex_lock(&r->pin_mu);
  int64_t pending = atomic_load(&r->pending), at = 0;
  const Pin *pin = pin_on_slots(r, pending, 1, &at);
  if (pin) {
    Pin copy = *pin;
    pthread_mutex_unlock(&r->pin_mu);
    return blocked(r, at, &copy, report);
  }
  atomic_store(&r->pending, pending + 1);
  pthread_mutex_unlock(&r->pin_mu);
  int64_t slot = pending % r->capacity;
  for (int32_t i = 0; i < r->n_nullable; i++)
    bit_clear(r->leaves[r->nullable_leaves[i]].valid, slot);
  for (int32_t i = 0; i < r->n_var; i++) {
    Leaf *lf = &r->leaves[r->var_leaves[i]];
    lf->starts[slot] = lf->pool.cursor;
    lf->lens[slot] = 0;
  }
  if (out_seq) *out_seq = pending;
  return REPORT_OK;
}

static int leaf_check(const ArRing *r, int32_t leaf, Leaf **out,
                           Report *report) {
  if (leaf < 0 || leaf >= r->n_leaves)
    return err(report, REPORT_INVALID, "leaf index %d out of range", leaf);
  *out = &((ArRing *)r)->leaves[leaf];
  return REPORT_OK;
}

static int64_t open_slot(ArRing *r) {
  return (atomic_load(&r->pending) - 1) % r->capacity;
}

static void mark_valid(Leaf *lf, int64_t slot) {
  if (lf->valid) bit_set(lf->valid, slot);
}

static int write_int(Leaf *lf, int64_t slot, int64_t v, bool from_unsigned,
                          uint64_t uv, Report *report) {
  uint8_t *p = lf->data + slot * lf->itemsize;
  if (lf->cls == C_FLOAT)
    return err(report, REPORT_INVALID, "field '%s': integer setter on float leaf",
               lf->path);
  if (lf->cls == C_UNSIGNED) {
    uint64_t u = from_unsigned ? uv : (uint64_t)v;
    if (!from_unsigned && v < 0)
      return err(report, REPORT_WIDTH, "field '%s': negative into unsigned", lf->path);
    if (lf->itemsize < 8 && u >> (lf->itemsize * 8))
      return err(report, REPORT_WIDTH, "field '%s': %llu overflows %lld-byte leaf",
                 lf->path, (unsigned long long)u, (long long)lf->itemsize);
    memcpy(p, &u, (size_t)lf->itemsize);   /* little-endian hosts */
    return REPORT_OK;
  }
  int64_t x = from_unsigned ? (int64_t)uv : v;
  if (from_unsigned && uv > INT64_MAX)
    return err(report, REPORT_WIDTH, "field '%s': u64 overflows signed leaf", lf->path);
  if (lf->itemsize < 8) {
    int64_t lim = (int64_t)1 << (lf->itemsize * 8 - 1);
    if (x < -lim || x >= lim)
      return err(report, REPORT_WIDTH, "field '%s': %lld overflows %lld-byte leaf",
                 lf->path, (long long)x, (long long)lf->itemsize);
  }
  memcpy(p, &x, (size_t)lf->itemsize);
  return REPORT_OK;
}

int ar_set_i64(ArRing *r, int32_t leaf, int64_t v, Report *report) {
  BEGIN(report);
  Leaf *lf; int st = leaf_check(r, leaf, &lf, report);
  if (st != REPORT_OK) return st;
  if (lf->kind != K_PRIM)
    return err(report, REPORT_INVALID, "field '%s': not an integer leaf", lf->path);
  st = write_int(lf, open_slot(r), v, false, 0, report);
  if (st == REPORT_OK) mark_valid(lf, open_slot(r));
  return st;
}

int ar_set_u64(ArRing *r, int32_t leaf, uint64_t v,
                    Report *report) {
  BEGIN(report);
  Leaf *lf; int st = leaf_check(r, leaf, &lf, report);
  if (st != REPORT_OK) return st;
  if (lf->kind != K_PRIM)
    return err(report, REPORT_INVALID, "field '%s': not an integer leaf", lf->path);
  st = write_int(lf, open_slot(r), 0, true, v, report);
  if (st == REPORT_OK) mark_valid(lf, open_slot(r));
  return st;
}

int ar_set_f64(ArRing *r, int32_t leaf, double v, Report *report) {
  BEGIN(report);
  Leaf *lf; int st = leaf_check(r, leaf, &lf, report);
  if (st != REPORT_OK) return st;
  if (lf->kind != K_PRIM || lf->cls != C_FLOAT)
    return err(report, REPORT_INVALID, "field '%s': not a float leaf", lf->path);
  int64_t slot = open_slot(r);
  uint8_t *p = lf->data + slot * lf->itemsize;
  if (lf->itemsize == 8) memcpy(p, &v, 8);
  else if (lf->itemsize == 4) { float f = (float)v; memcpy(p, &f, 4); }
  else { uint16_t h = f32_to_f16((float)v); memcpy(p, &h, 2); }
  mark_valid(lf, slot);
  return REPORT_OK;
}

int ar_set_bool(ArRing *r, int32_t leaf, bool v, Report *report) {
  BEGIN(report);
  Leaf *lf; int st = leaf_check(r, leaf, &lf, report);
  if (st != REPORT_OK) return st;
  if (lf->kind != K_BOOL)
    return err(report, REPORT_INVALID, "field '%s': not a bool leaf", lf->path);
  int64_t slot = open_slot(r);
  if (v) bit_set(lf->data, slot); else bit_clear(lf->data, slot);
  mark_valid(lf, slot);
  return REPORT_OK;
}

int ar_set_bytes(ArRing *r, int32_t leaf, const void *data,
                      int64_t nbytes, Report *report) {
  BEGIN(report);
  Leaf *lf; int st = leaf_check(r, leaf, &lf, report);
  if (st != REPORT_OK) return st;
  int64_t slot = open_slot(r);
  if (lf->kind == K_BYTES) {
    if (nbytes != lf->width)
      return err(report, REPORT_WIDTH, "field '%s': needs exactly %lld bytes, got "
                 "%lld", lf->path, (long long)lf->width, (long long)nbytes);
    memcpy(lf->data + slot * lf->width, data, (size_t)nbytes);
    mark_valid(lf, slot);
    return REPORT_OK;
  }
  if (lf->kind == K_VAR && !lf->is_list) {
    pool_retire(r, lf, atomic_load(&r->pending) - r->capacity);
    int64_t start, n;
    st = pool_alloc(&lf->pool, lf->path, data, nbytes, &start, &n, report);
    if (st != REPORT_OK) return st;
    lf->starts[slot] = start;
    lf->lens[slot] = n;
    mark_valid(lf, slot);
    return REPORT_OK;
  }
  return err(report, REPORT_INVALID, "field '%s': not a bytes leaf", lf->path);
}

int ar_set_list(ArRing *r, int32_t leaf, const void *elems,
                     int64_t n_elems, Report *report) {
  BEGIN(report);
  Leaf *lf; int st = leaf_check(r, leaf, &lf, report);
  if (st != REPORT_OK) return st;
  int64_t slot = open_slot(r);
  if (lf->kind == K_FSL) {
    if (n_elems != lf->width)
      return err(report, REPORT_WIDTH, "field '%s': needs exactly %lld elements, "
                 "got %lld", lf->path, (long long)lf->width,
                 (long long)n_elems);
    memcpy(lf->data + slot * lf->width * lf->itemsize, elems,
           (size_t)(n_elems * lf->itemsize));
    mark_valid(lf, slot);
    return REPORT_OK;
  }
  if (lf->kind == K_VAR && lf->is_list) {
    pool_retire(r, lf, atomic_load(&r->pending) - r->capacity);
    int64_t start, n;
    st = pool_alloc(&lf->pool, lf->path, elems, n_elems * lf->itemsize,
                    &start, &n, report);
    if (st != REPORT_OK) return st;
    lf->starts[slot] = start;
    lf->lens[slot] = n;
    mark_valid(lf, slot);
    return REPORT_OK;
  }
  return err(report, REPORT_INVALID, "field '%s': not a list leaf", lf->path);
}

int ar_set_null(ArRing *r, int32_t leaf, Report *report) {
  BEGIN(report);
  Leaf *lf; int st = leaf_check(r, leaf, &lf, report);
  if (st != REPORT_OK) return st;
  if (!lf->nullable)
    return err(report, REPORT_NOT_NULLABLE, "field '%s' is not nullable", lf->path);
  int64_t slot = open_slot(r);
  bit_clear(lf->valid, slot);
  if (lf->kind == K_VAR) lf->lens[slot] = 0;
  return REPORT_OK;
}

int ar_commit(ArRing *r, int64_t *out_count, Report *report) {
  BEGIN(report);
  int64_t pending = atomic_load(&r->pending);
  int64_t committed = atomic_load(&r->committed);
  int64_t n = pending - committed;
  if (n > 0) atomic_store(&r->committed, pending);
  if (out_count) *out_count = n;
  return REPORT_OK;
}

/* ---- read side: single values --------------------------------------------------- */

int64_t ar_oldest_seq(const ArRing *r) {
  int64_t o = atomic_load(&((ArRing *)r)->pending) - r->capacity;
  int64_t f = atomic_load(&((ArRing *)r)->read_floor);
  if (o < f) o = f;
  return o > 0 ? o : 0;
}

int64_t ar_newest_seq(const ArRing *r) {
  return atomic_load(&((ArRing *)r)->committed) - 1;
}

static int read_check(const ArRing *r, int64_t seq, int32_t leaf,
                           Leaf **out, int64_t *slot, bool *is_null,
                           bool *null_out, Report *report) {
  int st = leaf_check(r, leaf, out, report);
  if (st != REPORT_OK) return st;
  int64_t committed = atomic_load(&((ArRing *)r)->committed);
  if (seq >= committed)
    return err(report, REPORT_STALE, "seq %lld not committed (newest is %lld)",
               (long long)seq, (long long)(committed - 1));
  int64_t oldest = ar_oldest_seq(r);
  if (seq < oldest)
    return err(report, REPORT_STALE, "seq %lld recycled (oldest readable is %lld)",
               (long long)seq, (long long)oldest);
  *slot = seq % r->capacity;
  bool null = (*out)->valid ? !bit_test((*out)->valid, *slot) : false;
  if (is_null) *is_null = null;
  *null_out = null;
  return REPORT_OK;
}

int ar_get_i64(const ArRing *r, int64_t seq, int32_t leaf, int64_t *out,
                    bool *is_null, Report *report) {
  BEGIN(report);
  Leaf *lf; int64_t slot; bool null;
  int st = read_check(r, seq, leaf, &lf, &slot, is_null, &null, report);
  if (st != REPORT_OK) return st;
  if (null) { *out = 0; return REPORT_OK; }
  if (lf->kind != K_PRIM || lf->cls == C_FLOAT)
    return err(report, REPORT_INVALID, "field '%s': not an integer leaf", lf->path);
  const uint8_t *p = lf->data + slot * lf->itemsize;
  int64_t v = 0;
  if (lf->cls == C_SIGNED) {
    switch (lf->itemsize) {
      case 1: v = *(const int8_t *)p; break;
      case 2: { int16_t x; memcpy(&x, p, 2); v = x; break; }
      case 4: { int32_t x; memcpy(&x, p, 4); v = x; break; }
      default: memcpy(&v, p, 8); break;
    }
  } else {
    uint64_t u = 0; memcpy(&u, p, (size_t)lf->itemsize);
    v = (int64_t)u;
  }
  *out = v;
  return REPORT_OK;
}

int ar_get_u64(const ArRing *r, int64_t seq, int32_t leaf, uint64_t *out,
                    bool *is_null, Report *report) {
  BEGIN(report);
  Leaf *lf; int64_t slot; bool null;
  int st = read_check(r, seq, leaf, &lf, &slot, is_null, &null, report);
  if (st != REPORT_OK) return st;
  if (null) { *out = 0; return REPORT_OK; }
  if (lf->kind != K_PRIM || lf->cls != C_UNSIGNED)
    return err(report, REPORT_INVALID, "field '%s': not an unsigned leaf", lf->path);
  uint64_t u = 0;
  memcpy(&u, lf->data + slot * lf->itemsize, (size_t)lf->itemsize);
  *out = u;
  return REPORT_OK;
}

int ar_get_f64(const ArRing *r, int64_t seq, int32_t leaf, double *out,
                    bool *is_null, Report *report) {
  BEGIN(report);
  Leaf *lf; int64_t slot; bool null;
  int st = read_check(r, seq, leaf, &lf, &slot, is_null, &null, report);
  if (st != REPORT_OK) return st;
  if (null) { *out = 0.0; return REPORT_OK; }
  if (lf->kind != K_PRIM || lf->cls != C_FLOAT)
    return err(report, REPORT_INVALID, "field '%s': not a float leaf", lf->path);
  const uint8_t *p = lf->data + slot * lf->itemsize;
  if (lf->itemsize == 8) memcpy(out, p, 8);
  else if (lf->itemsize == 4) { float f; memcpy(&f, p, 4); *out = f; }
  else { uint16_t h; memcpy(&h, p, 2); *out = f16_to_f32(h); }
  return REPORT_OK;
}

int ar_get_bool(const ArRing *r, int64_t seq, int32_t leaf, bool *out,
                     bool *is_null, Report *report) {
  BEGIN(report);
  Leaf *lf; int64_t slot; bool null;
  int st = read_check(r, seq, leaf, &lf, &slot, is_null, &null, report);
  if (st != REPORT_OK) return st;
  if (null) { *out = false; return REPORT_OK; }
  if (lf->kind != K_BOOL)
    return err(report, REPORT_INVALID, "field '%s': not a bool leaf", lf->path);
  *out = bit_test(lf->data, slot);
  return REPORT_OK;
}

int ar_get_var(const ArRing *r, int64_t seq, int32_t leaf,
                    const void **data, int64_t *n_elems, bool *is_null,
                    Report *report) {
  BEGIN(report);
  Leaf *lf; int64_t slot; bool null;
  int st = read_check(r, seq, leaf, &lf, &slot, is_null, &null, report);
  if (st != REPORT_OK) return st;
  if (null) { *data = NULL; *n_elems = 0; return REPORT_OK; }
  if (lf->kind == K_BYTES) {
    *data = lf->data + slot * lf->width;
    *n_elems = lf->width;
    return REPORT_OK;
  }
  if (lf->kind == K_FSL) {
    *data = lf->data + slot * lf->width * lf->itemsize;
    *n_elems = lf->width;
    return REPORT_OK;
  }
  if (lf->kind == K_VAR) {
    int64_t n = lf->lens[slot];
    if (n == 0) { *data = NULL; *n_elems = 0; return REPORT_OK; }
    Seg s;
    if (!pool_find(&lf->pool, lf->starts[slot], &s))
      return err(report, REPORT_STALE, "field '%s': value storage recycled", lf->path);
    *data = s.data + (lf->starts[slot] - s.start) * lf->itemsize;
    *n_elems = n;
    return REPORT_OK;
  }
  return err(report, REPORT_INVALID, "field '%s': no var view for this leaf", lf->path);
}

uint64_t ar_leaf_data_address(const ArRing *r, int32_t leaf) {
  if (leaf < 0 || leaf >= r->n_leaves) return 0;
  return (uint64_t)(uintptr_t)r->leaves[leaf].data;
}

uint64_t ar_leaf_valid_address(const ArRing *r, int32_t leaf) {
  if (leaf < 0 || leaf >= r->n_leaves) return 0;
  return (uint64_t)(uintptr_t)r->leaves[leaf].valid;
}

uint64_t ar_var_data_address(const ArRing *r, int32_t leaf,
                             int64_t elem_seq) {
  if (leaf < 0 || leaf >= r->n_leaves) return 0;
  Leaf *lf = &((ArRing *)r)->leaves[leaf];
  if (lf->kind != K_VAR) return 0;
  Seg s;
  if (!pool_find(&lf->pool, elem_seq, &s)) return 0;
  return (uint64_t)(uintptr_t)(s.data + (elem_seq - s.start) * lf->itemsize);
}

int32_t ar_pool_segment_count(const ArRing *r, int32_t leaf) {
  if (leaf < 0 || leaf >= r->n_leaves) return -1;
  Leaf *lf = &((ArRing *)r)->leaves[leaf];
  if (lf->kind != K_VAR) return -1;
  pthread_mutex_lock(&((ArRing *)r)->seg_mu);
  int32_t n = lf->pool.n_segs;
  pthread_mutex_unlock(&((ArRing *)r)->seg_mu);
  return n;
}

int64_t ar_pool_oversized_count(const ArRing *r, int32_t leaf) {
  if (leaf < 0 || leaf >= r->n_leaves) return -1;
  Leaf *lf = &((ArRing *)r)->leaves[leaf];
  return lf->kind == K_VAR ? lf->pool.oversized : -1;
}

/* ---- record sets ------------------------------------------------------------------ */

static void rs_ref(ArRecordSet *rs) { atomic_fetch_add(&rs->refs, 1); }

static void rs_drop_pin(ArRecordSet *rs) {
  if (rs->pin == NULL) return;
  ArRing *r = rs->ring;
  pthread_mutex_lock(&r->pin_mu);
  Pin **pp = &r->pins;
  while (*pp && *pp != rs->pin) pp = &(*pp)->next;
  if (*pp) *pp = rs->pin->next;
  pthread_mutex_unlock(&r->pin_mu);
  free(rs->pin->var_lo);
  free(rs->pin);
  rs->pin = NULL;
}

static void rs_unref(ArRecordSet *rs) {
  if (atomic_fetch_sub(&rs->refs, 1) == 1) {
    rs_drop_pin(rs);
    ring_unref(rs->ring);
    free(rs);
  }
}

void ar_recordset_release(ArRecordSet *rs) {
  if (rs == NULL || rs->released) return;
  rs->released = true;
  rs_drop_pin(rs);
  rs_unref(rs);
}

void ar_recordset_detach(ArRecordSet *rs) {
  if (rs == NULL || rs->released) return;
  rs->released = true;
  rs_unref(rs);   /* pin drops with the LAST reference (stream/batches) */
}

int64_t ar_recordset_lo(const ArRecordSet *rs) { return rs->lo; }
int64_t ar_recordset_hi(const ArRecordSet *rs) { return rs->hi; }

/* The record set over the rows of [lo, hi) that are readable now:
 * pinned when there is one. THE PIN RULE: the pin reads the readable
 * window, takes its rows from it and links itself in one hold of
 * pin_mu. Everything is allocated before, so the hold is short. */
static int pin_rows(ArRing *r, int64_t lo, int64_t hi, ArRecordSet **out,
                    Report *report) {
  *out = NULL;
  if (lo < 0 || hi < lo)
    return err(report, REPORT_INVALID, "ar_pin: bad range [%lld, %lld)",
               (long long)lo, (long long)hi);
  ArRecordSet *rs = calloc(1, sizeof(ArRecordSet));
  Pin *pin = calloc(1, sizeof(Pin));
  int64_t *var_lo = calloc((size_t)(r->n_var ? r->n_var : 1), sizeof(int64_t));
  if (!rs || !pin || !var_lo) {
    free(rs); free(pin); free(var_lo);
    return err(report, REPORT_NO_MEMORY, "record set");
  }
  pin->t0_mono = now_mono();
  pin->var_lo = var_lo;
  pthread_mutex_lock(&r->pin_mu);
  /* Clamp to the readable window: rows below the oldest are gone (the
   * caller sees rs->lo > lo), rows at or above committed do not exist
   * yet (rs->hi < hi). The pin holds exactly the rows asked for. */
  int64_t oldest = ar_oldest_seq(r);
  int64_t committed = atomic_load(&r->committed);
  if (lo < oldest) lo = oldest;
  if (hi > committed) hi = committed;
  if (lo < hi) {
    pin->lo = lo; pin->hi = hi;
    for (int32_t i = 0; i < r->n_var; i++) {
      Leaf *lf = &r->leaves[r->var_leaves[i]];
      var_lo[i] = lf->starts[lo % r->capacity];
    }
    pin->next = r->pins;
    r->pins = pin;
  }
  pthread_mutex_unlock(&r->pin_mu);
  atomic_init(&rs->refs, 1);
  rs->ring = r;
  ring_ref(r);
  if (lo < hi) {
    rs->lo = lo; rs->hi = hi;
    rs->pin = pin;
  } else {                       /* an empty set pins nothing */
    rs->lo = rs->hi = lo;
    free(var_lo);
    free(pin);
  }
  *out = rs;
  return REPORT_OK;
}

int ar_pin(ArRing *r, int64_t lo, int64_t hi, ArRecordSet **out,
           Report *report) {
  BEGIN(report);
  return pin_rows(r, lo, hi, out, report);
}

/* ---- export: chunk computation ------------------------------------------------- */

typedef struct Chunk { int64_t a, b; } Chunk;   /* physical slot span */

/* NULL when there is no memory for them. */
static Chunk *compute_chunks(ArRing *r, int64_t lo, int64_t hi,
                             int32_t *n_out) {
  int64_t p0 = lo % r->capacity, total = hi - lo;
  int64_t spans[2][2]; int n_spans;
  if (p0 + total <= r->capacity) {
    spans[0][0] = p0; spans[0][1] = p0 + total; n_spans = 1;
  } else {
    spans[0][0] = p0; spans[0][1] = r->capacity;
    spans[1][0] = 0; spans[1][1] = (p0 + total) % r->capacity;
    n_spans = 2;
  }
  int32_t cap = 8, n = 0;
  Chunk *chunks = malloc((size_t)cap * sizeof(Chunk));
  Seg *seen = calloc((size_t)(r->n_var ? r->n_var : 1), sizeof(Seg));
  if (!chunks || !seen) { free(chunks); free(seen); *n_out = -1; return NULL; }
  for (int s = 0; s < n_spans; s++) {
    int64_t a = spans[s][0], b = spans[s][1], start = a;
    for (int64_t i = a + 1; i < b; i++) {
      bool cut = false;
      for (int32_t vi = 0; vi < r->n_var && !cut; vi++) {
        Leaf *lf = &r->leaves[r->var_leaves[vi]];
        if (lf->starts[i] != lf->starts[i - 1] + lf->lens[i - 1]) cut = true;
        else if (lf->lens[i] && lf->lens[i - 1] &&
                 !pool_same_segment(&lf->pool, lf->starts[i - 1],
                                    lf->starts[i], &seen[vi])) cut = true;
      }
      if (cut) {
        if (n == cap) { cap *= 2; chunks = realloc(chunks, (size_t)cap * sizeof(Chunk)); }
        chunks[n].a = start; chunks[n].b = i; n++;
        start = i;
      }
    }
    if (b > start) {
      if (n == cap) { cap *= 2; chunks = realloc(chunks, (size_t)cap * sizeof(Chunk)); }
      chunks[n].a = start; chunks[n].b = b; n++;
    }
  }
  free(seen);
  *n_out = n;
  return chunks;
}

/* ---- export: batch building ------------------------------------------------------ */

typedef struct BatchPriv {
  ArRecordSet *rs;
  void **allocs; int32_t n_allocs, cap_allocs;
} BatchPriv;

static void *bp_alloc(BatchPriv *bp, size_t n) {
  void *p = calloc(1, n ? n : 1);
  if (bp->n_allocs == bp->cap_allocs) {
    bp->cap_allocs = bp->cap_allocs ? bp->cap_allocs * 2 : 16;
    bp->allocs = realloc(bp->allocs, (size_t)bp->cap_allocs * sizeof(void *));
  }
  bp->allocs[bp->n_allocs++] = p;
  return p;
}

static void child_release(struct ArrowArray *a) { a->release = NULL; }

static void batch_release(struct ArrowArray *a) {
  if (a->release == NULL) return;
  BatchPriv *bp = a->private_data;
  for (int32_t i = 0; i < bp->n_allocs; i++) free(bp->allocs[i]);
  free(bp->allocs);
  rs_unref(bp->rs);
  free(bp);
  a->release = NULL;
}

/* Build the ArrowArray node for one leaf over physical slots [a, a+n). */
static int leaf_array(ArRing *r, BatchPriv *bp, int32_t li,
                           int64_t a, int64_t n, struct ArrowArray *node,
                           Report *report) {
  Leaf *lf = &r->leaves[li];
  node->length = n;
  node->offset = 0;
  node->null_count = lf->valid ? -1 : 0;
  node->release = child_release;
  if (lf->kind == K_PRIM || lf->kind == K_BOOL || lf->kind == K_BYTES) {
    node->n_buffers = 2;
    node->buffers = bp_alloc(bp, 2 * sizeof(void *));
    node->buffers[0] = lf->valid;   /* bit offset via node->offset */
    node->buffers[1] = lf->data;
    node->offset = a;
    return REPORT_OK;
  }
  if (lf->kind == K_FSL) {
    node->n_buffers = 1;
    node->buffers = bp_alloc(bp, sizeof(void *));
    node->buffers[0] = lf->valid;
    node->offset = a;
    node->n_children = 1;
    node->children = bp_alloc(bp, sizeof(void *));
    struct ArrowArray *child = bp_alloc(bp, sizeof(struct ArrowArray));
    node->children[0] = child;
    child->length = (a + n) * lf->width;
    child->offset = 0;
    child->null_count = 0;
    child->n_buffers = 2;
    child->buffers = bp_alloc(bp, 2 * sizeof(void *));
    child->buffers[0] = NULL;
    child->buffers[1] = lf->data;
    child->release = child_release;
    return REPORT_OK;
  }
  /* K_VAR: fresh offsets (+ fresh validity), zero-copy data segment. */
  int64_t first_nz = -1;
  for (int64_t i = a; i < a + n; i++)
    if (lf->lens[i]) { first_nz = i; break; }
  uint8_t *seg_data = NULL;
  int64_t seg_elems = 0, base = 0;
  if (first_nz >= 0) {
    Seg s;
    if (!pool_find(&lf->pool, lf->starts[first_nz], &s))
      return err(report, REPORT_STALE, "field '%s': segment recycled under pin "
                 "(internal error)", lf->path);
    seg_data = s.data;
    seg_elems = s.n;
    base = lf->starts[first_nz] - s.start;
  }
  int64_t osz = lf->large_offsets ? 8 : 4;
  uint8_t *offs = bp_alloc(bp, (size_t)((n + 1) * osz));
  int64_t acc = base;
  for (int64_t i = 0; i <= n; i++) {
    if (!lf->large_offsets && acc > INT32_MAX)
      return err(report, REPORT_OVERFLOW,
                 "field '%s': chunk exceeds int32 offsets; declare the "
                 "field large_*", lf->path);
    if (lf->large_offsets) ((int64_t *)offs)[i] = acc;
    else ((int32_t *)offs)[i] = (int32_t)acc;
    if (i < n) acc += lf->lens[a + i];
  }
  uint8_t *vfresh = NULL;
  if (lf->valid) {
    vfresh = bp_alloc(bp, (size_t)((n + 7) / 8));
    for (int64_t i = 0; i < n; i++)
      if (bit_test(lf->valid, a + i)) vfresh[i >> 3] |= (uint8_t)(1u << (i & 7));
  }
  if (lf->is_list) {
    node->n_buffers = 2;
    node->buffers = bp_alloc(bp, 2 * sizeof(void *));
    node->buffers[0] = vfresh;
    node->buffers[1] = offs;
    node->n_children = 1;
    node->children = bp_alloc(bp, sizeof(void *));
    struct ArrowArray *child = bp_alloc(bp, sizeof(struct ArrowArray));
    node->children[0] = child;
    child->length = seg_elems;
    child->null_count = 0;
    child->n_buffers = 2;
    child->buffers = bp_alloc(bp, 2 * sizeof(void *));
    child->buffers[0] = NULL;
    child->buffers[1] = seg_data;
    child->release = child_release;
  } else {
    node->n_buffers = 3;
    node->buffers = bp_alloc(bp, 3 * sizeof(void *));
    node->buffers[0] = vfresh;
    node->buffers[1] = offs;
    node->buffers[2] = seg_data;
  }
  return REPORT_OK;
}

/* Recursively build nodes following the schema tree; `li` walks the
 * flattened leaves in the same depth-first order flatten(report) used. */
static int build_children(ArRing *r, BatchPriv *bp,
                               const struct ArrowSchema *s, int32_t *li,
                               int64_t a, int64_t n,
                               struct ArrowArray *parent,
                               Report *report) {
  parent->n_children = s->n_children;
  parent->children = bp_alloc(bp, (size_t)s->n_children * sizeof(void *));
  for (int64_t i = 0; i < s->n_children; i++) {
    struct ArrowArray *node = bp_alloc(bp, sizeof(struct ArrowArray));
    parent->children[i] = node;
    const struct ArrowSchema *cs = s->children[i];
    if (strcmp(cs->format, "+s") == 0) {
      node->length = n;
      node->offset = 0;
      node->null_count = 0;
      node->n_buffers = 1;
      node->buffers = bp_alloc(bp, sizeof(void *));
      node->buffers[0] = NULL;
      node->release = child_release;
      int st = build_children(r, bp, cs, li, a, n, node, report);
      if (st != REPORT_OK) return st;
    } else {
      int st = leaf_array(r, bp, (*li)++, a, n, node, report);
      if (st != REPORT_OK) return st;
    }
  }
  return REPORT_OK;
}

static int build_batch(ArRecordSet *rs, int64_t a, int64_t b,
                            struct ArrowArray *out, Report *report) {
  ArRing *r = rs->ring;
  memset(out, 0, sizeof(*out));
  BatchPriv *bp = calloc(1, sizeof(BatchPriv));
  bp->rs = rs;
  rs_ref(rs);
  out->private_data = bp;
  out->release = batch_release;
  out->length = b - a;
  out->null_count = 0;
  out->n_buffers = 1;
  out->buffers = bp_alloc(bp, sizeof(void *));
  out->buffers[0] = NULL;
  int32_t li = 0;
  int st = build_children(r, bp, &r->schema, &li, a, b - a, out, report);
  if (st != REPORT_OK) { batch_release(out); return st; }
  return REPORT_OK;
}

/* ---- export: ArrowArrayStream ------------------------------------------------------ */

typedef struct StreamPriv {
  ArRecordSet *rs;
  Chunk *chunks; int32_t n_chunks, idx;
  char errbuf[512];
} StreamPriv;

static int stream_get_schema(struct ArrowArrayStream *s,
                             struct ArrowSchema *out) {
  StreamPriv *sp = s->private_data;
  /* errno-style return codes, per the C Stream Interface contract */
  return schema_copy(&sp->rs->ring->schema, out, 0) == 0 ? 0 : 12 /* ENOMEM */;
}

static int stream_get_next(struct ArrowArrayStream *s,
                           struct ArrowArray *out) {
  StreamPriv *sp = s->private_data;
  if (sp->idx >= sp->n_chunks) {
    out->release = NULL;   /* end of stream */
    return 0;
  }
  Chunk c = sp->chunks[sp->idx++];
  Report why;                  /* this callback's own: the consumer
                                  reads the reason by get_last_error */
  report_begin(&why);
  int st = build_batch(sp->rs, c.a, c.b, out, &why);
  if (st != REPORT_OK) {
    snprintf(sp->errbuf, sizeof(sp->errbuf), "%s", why.error);
    return 5;   /* EIO-style */
  }
  return 0;
}

static const char *stream_get_last_error(struct ArrowArrayStream *s) {
  StreamPriv *sp = s->private_data;
  return sp->errbuf[0] ? sp->errbuf : NULL;
}

static void stream_release(struct ArrowArrayStream *s) {
  if (s->release == NULL) return;
  StreamPriv *sp = s->private_data;
  free(sp->chunks);
  rs_unref(sp->rs);
  free(sp);
  s->release = NULL;
}

/* ---- export: chunks (a pin per chunk, nothing between) ----------------------------- */

struct ArChunks {
  ArRing *r;
  int64_t hi;          /* as asked; lowered to committed at the first next */
  int64_t next;        /* the next row to hand out */
  int64_t chunk_rows;
  bool started;
};

int ar_chunks_open(ArRing *r, int64_t lo, int64_t hi, int64_t chunk_rows,
                        ArChunks **out, Report *report) {
  BEGIN(report);
  *out = NULL;
  if (lo < 0 || hi < lo || chunk_rows <= 0)
    return err(report, REPORT_INVALID, "ar_chunks_open: bad range [%lld, %lld) or "
               "chunk_rows %lld", (long long)lo, (long long)hi,
               (long long)chunk_rows);
  ArChunks *c = calloc(1, sizeof(*c));
  if (!c) return err(report, REPORT_NO_MEMORY, "chunks");
  c->r = r;
  ring_ref(r);
  c->hi = hi;
  c->next = lo;
  c->chunk_rows = chunk_rows;
  *out = c;
  return REPORT_OK;
}

int ar_chunks_next(ArChunks *c, struct ArrowArray *out,
                        int64_t *first_seq, Report *report) {
  BEGIN(report);
  ArRing *r = c->r;
  memset(out, 0, sizeof(*out));          /* release == NULL: the end */
  if (!c->started) {
    /* The range is fixed now, not at open: a consumer that reaches
     * memory late reads memory as it is then. Rows gone before the
     * read began were never part of it. */
    c->started = true;
    int64_t committed = atomic_load(&r->committed);
    if (c->hi > committed) c->hi = committed;
    int64_t oldest = ar_oldest_seq(r);
    if (c->next < oldest) c->next = oldest;
  }
  *first_seq = c->next;
  if (c->next >= c->hi) return REPORT_OK;
  int64_t oldest = ar_oldest_seq(r);
  if (c->next < oldest)
    return err(report, REPORT_STALE, "chunked read lapped by the writer: rows "
               "[%lld, %lld) recycled before the read reached them",
               (long long)c->next,
               (long long)(oldest < c->hi ? oldest : c->hi));
  int64_t end = c->next + c->chunk_rows;
  if (end > c->hi) end = c->hi;
  ArRecordSet *rs;
  int st = pin_rows(r, c->next, end, &rs, report);
  if (st != REPORT_OK) return st;
  if (rs->lo > c->next) {                /* recycled between the check and the pin */
    int64_t gone = rs->lo;
    ar_recordset_release(rs);
    return err(report, REPORT_STALE, "chunked read lapped by the writer: rows "
               "[%lld, %lld) recycled before the read reached them",
               (long long)c->next, (long long)gone);
  }
  int32_t n;
  Chunk *chunks = compute_chunks(r, rs->lo, rs->hi, &n);
  if (!chunks) {
    ar_recordset_release(rs);
    return err(report, REPORT_NO_MEMORY, "chunked read");
  }
  Chunk ch = chunks[0];                  /* the first physical run; the rest next time */
  free(chunks);
  st = build_batch(rs, ch.a, ch.b, out, report);
  if (st != REPORT_OK) { ar_recordset_release(rs); return st; }
  c->next += ch.b - ch.a;
  ar_recordset_detach(rs);               /* the pin rides this batch alone */
  return REPORT_OK;
}

void ar_chunks_free(ArChunks *c) {
  if (c == NULL) return;
  ring_unref(c->r);
  free(c);
}

int ar_recordset_stream(ArRecordSet *rs, struct ArrowArrayStream *out,
                             Report *report) {
  BEGIN(report);
  StreamPriv *sp = calloc(1, sizeof(StreamPriv));
  if (!sp) return err(report, REPORT_NO_MEMORY, "stream");
  sp->rs = rs;
  rs_ref(rs);
  if (rs->hi > rs->lo) {
    sp->chunks = compute_chunks(rs->ring, rs->lo, rs->hi, &sp->n_chunks);
    if (!sp->chunks) {
      rs_unref(rs);
      free(sp);
      return err(report, REPORT_NO_MEMORY, "stream");
    }
  }
  out->get_schema = stream_get_schema;
  out->get_next = stream_get_next;
  out->get_last_error = stream_get_last_error;
  out->release = stream_release;
  out->private_data = sp;
  return REPORT_OK;
}

/* ---- ingest: Arrow batches in (the memcpy path) --------------------------------- */

static void copy_bits(uint8_t *dst, int64_t di, const uint8_t *src,
                      int64_t si, int64_t n) {
  for (int64_t k = 0; k < n; k++) {
    if (src == NULL || bit_test(src, si + k)) bit_set(dst, di + k);
    else bit_clear(dst, di + k);
  }
}

static bool any_null_bits(const uint8_t *valid, int64_t off, int64_t n) {
  if (valid == NULL) return false;
  for (int64_t k = 0; k < n; k++)
    if (!bit_test(valid, off + k)) return true;
  return false;
}

/* Ingest rows [row0, row0+n) of leaf array `a` (whose logical element
 * offset, including all parent struct offsets, is `eo`) into ring slots
 * starting at dest_slot (span guaranteed unwrapped by the caller). */
static int ingest_leaf(ArRing *r, Leaf *lf, const struct ArrowArray *a,
                            int64_t eo, int64_t row0, int64_t n,
                            int64_t dest_slot, int64_t oldest,
                            Report *report) {
  const uint8_t *src_valid = a->n_buffers > 0 ? a->buffers[0] : NULL;
  int64_t so = eo + row0;
  if (lf->valid) {
    copy_bits(lf->valid, dest_slot, src_valid, so, n);
  } else if (src_valid && any_null_bits(src_valid, so, n)) {
    return err(report, REPORT_INVALID, "field '%s': null values into a "
               "non-nullable leaf", lf->path);
  }
  switch (lf->kind) {
    case K_PRIM:
      memcpy(lf->data + dest_slot * lf->itemsize,
             (const uint8_t *)a->buffers[1] + so * lf->itemsize,
             (size_t)(n * lf->itemsize));
      return REPORT_OK;
    case K_BYTES:
      memcpy(lf->data + dest_slot * lf->width,
             (const uint8_t *)a->buffers[1] + so * lf->width,
             (size_t)(n * lf->width));
      return REPORT_OK;
    case K_BOOL:
      copy_bits(lf->data, dest_slot, a->buffers[1], so, n);
      return REPORT_OK;
    case K_FSL: {
      const struct ArrowArray *c = a->children[0];
      memcpy(lf->data + dest_slot * lf->width * lf->itemsize,
             (const uint8_t *)c->buffers[1] +
                 (c->offset + so * lf->width) * lf->itemsize,
             (size_t)(n * lf->width * lf->itemsize));
      return REPORT_OK;
    }
    case K_VAR: {
      int64_t first, last1;   /* element range [first, last1) in values */
      const uint8_t *vals;
      if (lf->large_offsets) {
        const int64_t *off = a->buffers[1];
        first = off[so]; last1 = off[so + n];
      } else {
        const int32_t *off = a->buffers[1];
        first = off[so]; last1 = off[so + n];
      }
      /* a batch whose values are all empty may have no values buffer */
      if (lf->is_list) {
        const struct ArrowArray *c = a->children[0];
        const uint8_t *base = c->buffers[1];
        vals = base ? base + (c->offset + first) * lf->itemsize : NULL;
      } else {
        const uint8_t *base = a->buffers[2];
        vals = base ? base + first * lf->itemsize : NULL;
      }
      int64_t start, total;
      pool_retire(r, lf, oldest);
      int st = pool_alloc(&lf->pool, lf->path, vals,
                               (last1 - first) * lf->itemsize, &start, &total, report);
      if (st != REPORT_OK) return st;
      for (int64_t i = 0; i < n; i++) {
        int64_t o0, o1;
        if (lf->large_offsets) {
          const int64_t *off = a->buffers[1];
          o0 = off[so + i]; o1 = off[so + i + 1];
        } else {
          const int32_t *off = a->buffers[1];
          o0 = off[so + i]; o1 = off[so + i + 1];
        }
        lf->starts[dest_slot + i] = start + (o0 - first);
        lf->lens[dest_slot + i] = o1 - o0;
      }
      return REPORT_OK;
    }
  }
  return err(report, REPORT_INVALID, "field '%s': unknown kind", lf->path);
}

/* Walk schema/array trees in the flatten DFS order. */
static int ingest_children(ArRing *r, const struct ArrowSchema *s,
                                const struct ArrowArray *a, int64_t eo,
                                int32_t *li, int64_t row0, int64_t n,
                                int64_t dest_slot, int64_t oldest,
                                Report *report) {
  if (a->n_children != s->n_children)
    return err(report, REPORT_INVALID, "batch structure does not match ring schema "
               "(%lld children vs %lld)", (long long)a->n_children,
               (long long)s->n_children);
  for (int64_t i = 0; i < s->n_children; i++) {
    const struct ArrowSchema *cs = s->children[i];
    const struct ArrowArray *ca = a->children[i];
    int64_t ceo = eo + ca->offset;
    if (strcmp(cs->format, "+s") == 0) {
      int st = ingest_children(r, cs, ca, ceo, li, row0, n, dest_slot,
                                    oldest, report);
      if (st != REPORT_OK) return st;
    } else {
      int st = ingest_leaf(r, &r->leaves[(*li)++], ca, ceo, row0, n,
                                dest_slot, oldest, report);
      if (st != REPORT_OK) return st;
    }
  }
  return REPORT_OK;
}

/* The start of an append of n rows at first_seq (-1: at the ring's next
 * row): the checks, the jump in the row numbers, and THE PIN RULE's
 * step for the rows. *out_pending is the first row's number; the caller
 * copies the rows in and calls append_end. */
static int append_begin(ArRing *r, int64_t first_seq, int64_t n,
                        int64_t *out_pending, Report *report) {
  if (first_seq >= 0) {
    int64_t next = atomic_load(&r->pending);
    if (first_seq < next)
      return err(report, REPORT_INVALID, "append_at: seq %lld regresses (next "
                 "expected is %lld)", (long long)first_seq, (long long)next);
    if (first_seq > next) {
      if (atomic_load(&r->committed) != next)
        return err(report, REPORT_INVALID, "append_at: cannot gap-advance with "
                   "open (uncommitted) rows");
      if (next > 0) {          /* a real gap, not a fresh-ring start */
        report_line(report, &g_clock, REPORT_WARNING,
                    "[arrow_ring] GAP: jumped seq %lld -> %lld (%lld rows "
                    "never received)", (long long)next,
                    (long long)first_seq, (long long)(first_seq - next));
      }
      /* one hold of pin_mu: a pin sees the window before the jump or
       * after it, never a part of each */
      pthread_mutex_lock(&r->pin_mu);
      atomic_store(&r->pending, first_seq);
      atomic_store(&r->committed, first_seq);
      atomic_store(&r->read_floor, first_seq);
      pthread_mutex_unlock(&r->pin_mu);
    }
  }
  if (n > r->capacity)
    return err(report, REPORT_INVALID, "append: batch of %lld rows exceeds ring "
               "capacity %lld", (long long)n, (long long)r->capacity);
  int64_t pending = atomic_load(&r->pending), at = 0;
  *out_pending = pending;
  if (n <= 0) return REPORT_OK;
  /* THE PIN RULE, for the whole batch: the look for a pin on its
   * slots and the rise of the readable floor past the rows in those
   * slots are one hold of pin_mu. The floor rises BEFORE the copy: a
   * pin taken during the copy does not include a row the copy writes
   * over. When the copy fails, those rows stay unreadable (they are
   * partly written over) and no row of the batch is taken. */
  pthread_mutex_lock(&r->pin_mu);
  const Pin *pin = pin_on_slots(r, pending, n, &at);
  if (pin) {
    Pin copy = *pin;
    pthread_mutex_unlock(&r->pin_mu);
    return blocked(r, at, &copy, report);
  }
  if (pending + n - r->capacity > atomic_load(&r->read_floor))
    atomic_store(&r->read_floor, pending + n - r->capacity);
  pthread_mutex_unlock(&r->pin_mu);
  return REPORT_OK;
}

/* The end of an append: the n rows from `pending` are in the ring. */
static void append_end(ArRing *r, int64_t pending, int64_t n) {
  if (n <= 0) return;
  atomic_store(&r->pending, pending + n);
  atomic_store(&r->committed, pending + n);
}

static int append_at(ArRing *r, struct ArrowArray *batch,
                     int64_t first_seq, Report *report) {
  if (batch == NULL || batch->release == NULL)
    return err(report, REPORT_INVALID, "append: released/NULL batch");
  if (first_seq < -1)
    return err(report, REPORT_INVALID, "append_at: first_seq %lld is invalid "
               "(-1 = plain append, >= 0 = explicit axis)",
               (long long)first_seq);
  int64_t n = batch->length, pending = 0;
  int st = append_begin(r, first_seq, n, &pending, report);
  if (st != REPORT_OK) goto done;
  int64_t done_rows = 0;
  while (done_rows < n) {
    int64_t dest_slot = (pending + done_rows) % r->capacity;
    int64_t span = n - done_rows;
    if (dest_slot + span > r->capacity) span = r->capacity - dest_slot;
    int32_t li = 0;
    /* the oldest row live after this span: the first one past it,
     * whose slot this span does not touch */
    st = ingest_children(r, &r->schema, batch, batch->offset, &li,
                         done_rows, span, dest_slot,
                         pending + done_rows + span - r->capacity, report);
    if (st != REPORT_OK) goto done;
    done_rows += span;
  }
  append_end(r, pending, n);
done:
  batch->release(batch);   /* we consumed it (C-interface ownership) */
  return st;
}

int ar_append_batch_at(ArRing *r, struct ArrowArray *batch,
                       int64_t first_seq, Report *report) {
  BEGIN(report);
  return append_at(r, batch, first_seq, report);
}

int ar_append_batch(ArRing *r, struct ArrowArray *batch, Report *report) {
  BEGIN(report);
  return append_at(r, batch, -1, report);
}

int ar_append_stream(ArRing *r, struct ArrowArrayStream *stream,
                          Report *report) {
  BEGIN(report);
  if (stream == NULL || stream->release == NULL)
    return err(report, REPORT_INVALID, "append: released/NULL stream");
  int st = REPORT_OK;
  for (;;) {
    struct ArrowArray batch;
    if (stream->get_next(stream, &batch) != 0) {
      const char *msg = stream->get_last_error
          ? stream->get_last_error(stream) : NULL;
      st = err(report, REPORT_REFUSED, "append: stream error: %s", msg ? msg : "unknown");
      break;
    }
    if (batch.release == NULL) break;   /* end of stream */
    st = append_at(r, &batch, -1, report);
    if (st != REPORT_OK) break;
  }
  stream->release(stream);
  return st;
}

/* ---- wire maps: packed row-major frames <-> fixed-width leaves ------------------ */

struct ArWireMap {
  int32_t n;
  int32_t *leaves, *offsets, *sizes;
  int64_t min_frame;      /* largest offset+size: the frame length floor */
};

static int64_t leaf_row_bytes(const Leaf *lf) {
  switch (lf->kind) {
    case K_PRIM: return lf->itemsize;
    case K_BYTES: return lf->width;
    case K_FSL: return lf->width * lf->itemsize;
    default: return -1;   /* bool (bit-packed) and var are not wire-mappable */
  }
}

int ar_wiremap_new(const ArRing *r, const int32_t *leaves,
                        const int32_t *offsets, const int32_t *sizes,
                        int32_t n, ArWireMap **out, Report *report) {
  BEGIN(report);
  *out = NULL;
  if (n <= 0) return err(report, REPORT_INVALID, "wiremap: empty map");
  ArWireMap *m = calloc(1, sizeof(ArWireMap));
  m->n = n;
  m->leaves = malloc((size_t)n * 4);
  m->offsets = malloc((size_t)n * 4);
  m->sizes = malloc((size_t)n * 4);
  for (int32_t i = 0; i < n; i++) {
    if (leaves[i] < 0 || leaves[i] >= r->n_leaves) {
      ar_wiremap_free(m);
      return err(report, REPORT_INVALID, "wiremap: leaf index %d out of range",
                 leaves[i]);
    }
    const Leaf *lf = &r->leaves[leaves[i]];
    int64_t want = leaf_row_bytes(lf);
    if (want < 0) {
      ar_wiremap_free(m);
      return err(report, REPORT_UNSUPPORTED,
                 "wiremap: field '%s' is not wire-mappable (fixed-width "
                 "prim/decimal/fixed_size_binary/fixed_size_list only)",
                 lf->path);
    }
    if (sizes[i] != want) {
      ar_wiremap_free(m);
      return err(report, REPORT_WIDTH, "wiremap: field '%s' is %lld bytes, map "
                 "says %d", lf->path, (long long)want, sizes[i]);
    }
    if (offsets[i] < 0) {
      ar_wiremap_free(m);
      return err(report, REPORT_INVALID, "wiremap: negative offset");
    }
    m->leaves[i] = leaves[i];
    m->offsets[i] = offsets[i];
    m->sizes[i] = sizes[i];
    if (offsets[i] + sizes[i] > m->min_frame)
      m->min_frame = offsets[i] + sizes[i];
  }
  *out = m;
  return REPORT_OK;
}

void ar_wiremap_free(ArWireMap *m) {
  if (m == NULL) return;
  free(m->leaves);
  free(m->offsets);
  free(m->sizes);
  free(m);
}

int ar_from_wire(ArRing *r, const ArWireMap *m, const void *frame,
                      int64_t frame_len, Report *report) {
  BEGIN(report);
  if (frame_len < m->min_frame)
    return err(report, REPORT_WIDTH, "from_wire: frame %lld bytes, map needs %lld",
               (long long)frame_len, (long long)m->min_frame);
  int64_t slot = open_slot(r);
  const uint8_t *f = frame;
  for (int32_t i = 0; i < m->n; i++) {
    Leaf *lf = &r->leaves[m->leaves[i]];
    memcpy(lf->data + slot * m->sizes[i], f + m->offsets[i],
           (size_t)m->sizes[i]);
    if (lf->valid) bit_set(lf->valid, slot);
  }
  return REPORT_OK;
}

int ar_to_wire(const ArRing *r, const ArWireMap *m, int64_t seq,
                    void *frame, int64_t frame_len, Report *report) {
  BEGIN(report);
  if (frame_len < m->min_frame)
    return err(report, REPORT_WIDTH, "to_wire: frame %lld bytes, map needs %lld",
               (long long)frame_len, (long long)m->min_frame);
  int64_t committed = atomic_load(&((ArRing *)r)->committed);
  if (seq >= committed)
    return err(report, REPORT_STALE, "seq %lld not committed", (long long)seq);
  int64_t oldest = ar_oldest_seq(r);
  if (seq < oldest)
    return err(report, REPORT_STALE, "seq %lld recycled (oldest readable %lld)",
               (long long)seq, (long long)oldest);
  int64_t slot = seq % r->capacity;
  uint8_t *f = frame;
  for (int32_t i = 0; i < m->n; i++) {
    const Leaf *lf = &r->leaves[m->leaves[i]];
    memcpy(f + m->offsets[i], lf->data + slot * m->sizes[i],
           (size_t)m->sizes[i]);
  }
  return REPORT_OK;
}

/* ---- the live feed (arrow_ring.h: THE LIVE FEED) ---------------------------------- */

/* CRC-32, zlib's, eight bytes at a step. */
static uint32_t g_crc[8][256];
static pthread_once_t g_crc_once = PTHREAD_ONCE_INIT;

static void crc_init(void) {
  for (uint32_t i = 0; i < 256; i++) {
    uint32_t c = i;
    for (int k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
    g_crc[0][i] = c;
  }
  for (int t = 1; t < 8; t++)
    for (uint32_t i = 0; i < 256; i++)
      g_crc[t][i] = g_crc[0][g_crc[t - 1][i] & 0xFF] ^ (g_crc[t - 1][i] >> 8);
}

/* The CRC of more bytes: `crc` is the value so far, 0 to begin. */
static uint32_t crc32_more(uint32_t crc, const uint8_t *p, size_t n) {
  pthread_once(&g_crc_once, crc_init);
  uint32_t c = ~crc;
  while (n >= 8) {
    uint32_t a, b;                      /* little-endian hosts */
    memcpy(&a, p, 4);
    memcpy(&b, p + 4, 4);
    a ^= c;
    c = g_crc[7][a & 0xFF] ^ g_crc[6][(a >> 8) & 0xFF] ^
        g_crc[5][(a >> 16) & 0xFF] ^ g_crc[4][a >> 24] ^
        g_crc[3][b & 0xFF] ^ g_crc[2][(b >> 8) & 0xFF] ^
        g_crc[1][(b >> 16) & 0xFF] ^ g_crc[0][b >> 24];
    p += 8;
    n -= 8;
  }
  while (n--) c = g_crc[0][(c ^ *p++) & 0xFF] ^ (c >> 8);
  return ~c;
}

uint32_t ar_test_crc32(const void *data, int64_t n) {
  return crc32_more(0, data, (size_t)n);
}

static void put_u16(uint8_t *p, uint32_t v) { p[0] = (uint8_t)v; p[1] = (uint8_t)(v >> 8); }
static void put_u32(uint8_t *p, uint32_t v) { memcpy(p, &v, 4); }
static void put_i64(uint8_t *p, int64_t v) { memcpy(p, &v, 8); }
static uint32_t get_u16(const uint8_t *p) { return (uint32_t)p[0] | ((uint32_t)p[1] << 8); }
static uint32_t get_u32(const uint8_t *p) { uint32_t v; memcpy(&v, p, 4); return v; }
static int64_t get_i64(const uint8_t *p) { int64_t v; memcpy(&v, p, 8); return v; }

static const char *feed_kind_name(int kind) {
  switch (kind) {
    case AR_FEED_REQUEST: return "REQUEST";
    case AR_FEED_HELLO: return "HELLO";
    case AR_FEED_ROWS: return "ROWS";
    case AR_FEED_ERROR: return "ERROR";
  }
  return "?";
}

/* The header of the message at m, whose body of `body` bytes is in
 * place after it: the CRC is over both. */
#define FEED_HAS_LIVE_ROW 1   /* byte 6 of a HELLO: bytes 32..39 are its live row */

/* rows: the count of rows of a ROWS message; of a HELLO, its live row. */
static void header_put(uint8_t *m, int kind, int64_t body, int64_t row,
                       int64_t revision, int64_t rows) {
  memcpy(m, "SPLF", 4);
  m[4] = AR_FEED_VERSION;
  m[5] = (uint8_t)kind;
  m[6] = kind == AR_FEED_HELLO ? FEED_HAS_LIVE_ROW : 0;
  m[7] = 0;
  put_u32(m + 8, (uint32_t)body);
  put_u32(m + 12, 0);
  put_i64(m + 16, row);
  put_i64(m + 24, revision);
  if (kind == AR_FEED_HELLO) {
    put_i64(m + 32, rows);
  } else {
    put_u32(m + 32, (uint32_t)rows);
    put_u32(m + 36, 0);
  }
  put_u32(m + 12, crc32_more(0, m, (size_t)(AR_FEED_HEADER_BYTES + body)));
}

static int header_get(const uint8_t *m, ArFeedHeader *h, Report *report) {
  if (memcmp(m, "SPLF", 4) != 0)
    return err(report, REPORT_REFUSED, "live feed: these bytes are not a "
               "message of the live feed: they begin %02x %02x %02x %02x, and "
               "a message begins \"SPLF\"", m[0], m[1], m[2], m[3]);
  if (m[4] != AR_FEED_VERSION)
    return err(report, REPORT_UNSUPPORTED, "live feed: a message of version "
               "%d; this library reads version %d", m[4], AR_FEED_VERSION);
  if (m[5] < AR_FEED_REQUEST || m[5] > AR_FEED_ERROR)
    return err(report, REPORT_REFUSED, "live feed: a message of kind %d; the "
               "kinds are 1 to 4", m[5]);
  h->kind = m[5];
  h->body_bytes = get_u32(m + 8);
  h->row = get_i64(m + 16);
  h->revision = get_i64(m + 24);
  h->rows = get_u32(m + 32);
  h->live_row = -1;
  if (h->kind == AR_FEED_HELLO) {
    /* a writer from before the live row leaves these bytes 0 */
    h->rows = 0;
    if (m[6] & FEED_HAS_LIVE_ROW) h->live_row = get_i64(m + 32);
  }
  if (h->row < -1 || h->row > AR_FEED_MOST_ROW)
    return err(report, REPORT_REFUSED, "live feed: a %s message whose row "
               "number is %lld; a row number is -1 for none, or 0 to %lld",
               feed_kind_name(h->kind), (long long)h->row,
               (long long)AR_FEED_MOST_ROW);
  if (h->live_row < -1 || h->live_row > AR_FEED_MOST_ROW ||
      (h->live_row >= 0 && h->live_row < h->row))
    return err(report, REPORT_REFUSED, "live feed: a HELLO message whose "
               "live row is %lld and whose feed begins at row %lld; a live "
               "row is the feed's first row or a later one, up to %lld",
               (long long)h->live_row, (long long)h->row,
               (long long)AR_FEED_MOST_ROW);
  if (h->body_bytes > AR_FEED_MOST_BODY_BYTES)
    return err(report, REPORT_REFUSED, "live feed: a %s message with a body "
               "of %lld bytes; the most is %d", feed_kind_name(h->kind),
               (long long)h->body_bytes, AR_FEED_MOST_BODY_BYTES);
  return REPORT_OK;
}

void ar_feed_numbers(ArFeedNumbers *out) {
  out->header_bytes = AR_FEED_HEADER_BYTES;
  out->quiet_seconds = AR_FEED_QUIET_SECONDS;
  out->lost_seconds = AR_FEED_LOST_SECONDS;
  out->send_seconds = AR_FEED_SEND_SECONDS;
  out->pin_seconds = AR_FEED_PIN_SECONDS;
}

int ar_feed_header(const void *header, ArFeedHeader *out, Report *report) {
  BEGIN(report);
  if (header == NULL || out == NULL)
    return err(report, REPORT_INVALID, "ar_feed_header: a NULL argument");
  return header_get(header, out, report);
}

/* A whole message of the kind wanted: its header in *h, its length and
 * its CRC checked. */
static int message_get(const void *msg, int64_t len, int kind,
                       ArFeedHeader *h, Report *report) {
  if (msg == NULL || len < AR_FEED_HEADER_BYTES)
    return err(report, REPORT_REFUSED, "live feed: %lld bytes where a %s "
               "message belongs: a header alone is %d", (long long)len,
               feed_kind_name(kind), AR_FEED_HEADER_BYTES);
  const uint8_t *m = msg;
  int st = header_get(m, h, report);
  if (st != REPORT_OK) return st;
  if (len != AR_FEED_HEADER_BYTES + h->body_bytes)
    return err(report, REPORT_REFUSED, "live feed: a %s message of %lld "
               "bytes whose header says %lld", feed_kind_name(h->kind),
               (long long)len, (long long)(AR_FEED_HEADER_BYTES + h->body_bytes));
  static const uint8_t zero[4] = {0, 0, 0, 0};
  uint32_t crc = crc32_more(0, m, 12);
  crc = crc32_more(crc, zero, 4);
  crc = crc32_more(crc, m + 16, (size_t)(len - 16));
  if (crc != get_u32(m + 12))
    return err(report, REPORT_REFUSED, "live feed: a %s message of %lld "
               "bytes with a wrong CRC: the header says %08x and the bytes "
               "give %08x. Its bytes changed on the way.",
               feed_kind_name(h->kind), (long long)len, get_u32(m + 12), crc);
  if (h->kind != kind)
    return err(report, REPORT_REFUSED, "live feed: a %s message where a %s "
               "message belongs", feed_kind_name(h->kind), feed_kind_name(kind));
  return REPORT_OK;
}

void ar_feed_free(void *message) { free(message); }

/* -- REQUEST and ERROR: small messages, made once for each connection -- */

struct ArFeedRequest {
  char *name;
  int64_t first_row;
  int32_t n_columns;
  char **columns;
};

int64_t ar_feed_first_row(const ArRing *r, int backfill, int64_t needed_row) {
  if (r && atomic_load(&((ArRing *)r)->fed))
    return atomic_load(&((ArRing *)r)->pending);
  if (backfill) return 0;
  return needed_row >= 0 ? needed_row : -1;
}

int64_t ar_feed_live_row(const ArRing *r) {
  return r ? atomic_load(&((ArRing *)r)->live_row) : -1;
}

int ar_feed_caught_up(const ArRing *r) {
  if (r == NULL) return 0;
  int64_t live = atomic_load(&((ArRing *)r)->live_row);
  return live < 0 || ar_newest_seq(r) + 1 >= live;
}

int64_t ar_read_cursor_start(const ArRing *r, int from_oldest, int waited,
                             int64_t next_row) {
  if (r == NULL) return 0;
  if (from_oldest) return ar_oldest_seq(r);
  int64_t live = atomic_load(&((ArRing *)r)->live_row);
  if (waited) return live >= 0 ? live : next_row;
  return live > next_row ? live : next_row;
}

int ar_feed_request(const char *name, int64_t first_row,
                    const char *const *columns, int32_t n_columns,
                    void **out, int64_t *out_len, Report *report) {
  BEGIN(report);
  if (out == NULL || out_len == NULL)
    return err(report, REPORT_INVALID, "ar_feed_request: a NULL argument");
  *out = NULL;
  *out_len = 0;
  if (name == NULL || name[0] == 0 || strlen(name) > 0xFFFF)
    return err(report, REPORT_INVALID, "live feed: a request needs the "
               "stream's name, of 1 to 65535 bytes");
  if (first_row < -1 || first_row > AR_FEED_MOST_ROW)
    return err(report, REPORT_INVALID, "live feed: a request for row %lld; "
               "a row number is 0 to %lld, and -1 asks for the writer's next "
               "row", (long long)first_row, (long long)AR_FEED_MOST_ROW);
  if (n_columns < 0 || n_columns > 0xFFFF || (n_columns > 0 && columns == NULL))
    return err(report, REPORT_INVALID, "live feed: a request for %d columns",
               n_columns);
  int64_t body = 2 + (int64_t)strlen(name) + 2;
  for (int32_t i = 0; i < n_columns; i++) {
    if (columns[i] == NULL || strlen(columns[i]) > 0xFFFF)
      return err(report, REPORT_INVALID, "live feed: column %d of the "
                 "request has no name, or one over 65535 bytes", i);
    body += 2 + (int64_t)strlen(columns[i]);
  }
  uint8_t *m = malloc((size_t)(AR_FEED_HEADER_BYTES + body));
  if (!m) return err(report, REPORT_NO_MEMORY, "live feed: request");
  uint8_t *p = m + AR_FEED_HEADER_BYTES;
  size_t n = strlen(name);
  put_u16(p, (uint32_t)n); memcpy(p + 2, name, n); p += 2 + n;
  put_u16(p, (uint32_t)n_columns); p += 2;
  for (int32_t i = 0; i < n_columns; i++) {
    n = strlen(columns[i]);
    put_u16(p, (uint32_t)n); memcpy(p + 2, columns[i], n); p += 2 + n;
  }
  header_put(m, AR_FEED_REQUEST, body, first_row, 0, 0);
  *out = m;
  *out_len = AR_FEED_HEADER_BYTES + body;
  return REPORT_OK;
}

/* A text of the body at *p, as a new string in *out; 0 when the body
 * ends before the text does, or the text holds a 0 byte. */
static int text_get(const uint8_t **p, const uint8_t *end, char **out) {
  if (end - *p < 2) return 0;
  size_t n = get_u16(*p);
  if ((size_t)(end - *p - 2) < n || memchr(*p + 2, 0, n) != NULL) return 0;
  char *t = malloc(n + 1);
  if (!t) return -1;
  memcpy(t, *p + 2, n);
  t[n] = 0;
  *p += 2 + n;
  *out = t;
  return 1;
}

void ar_feed_request_free(ArFeedRequest *q) {
  if (q == NULL) return;
  for (int32_t i = 0; i < q->n_columns; i++) free(q->columns[i]);
  free(q->columns);
  free(q->name);
  free(q);
}

int ar_feed_request_read(const void *msg, int64_t len, ArFeedRequest **out,
                         Report *report) {
  BEGIN(report);
  if (out == NULL)
    return err(report, REPORT_INVALID, "ar_feed_request_read: a NULL argument");
  *out = NULL;
  ArFeedHeader h;
  int st = message_get(msg, len, AR_FEED_REQUEST, &h, report);
  if (st != REPORT_OK) return st;
  if (h.row < -1)
    return err(report, REPORT_REFUSED, "live feed: a request for row %lld",
               (long long)h.row);
  const uint8_t *p = (const uint8_t *)msg + AR_FEED_HEADER_BYTES;
  const uint8_t *end = p + h.body_bytes;
  ArFeedRequest *q = calloc(1, sizeof *q);
  if (!q) return err(report, REPORT_NO_MEMORY, "live feed: request");
  q->first_row = h.row;
  int got = text_get(&p, end, &q->name);
  int32_t n = 0;
  if (got == 1 && end - p >= 2) {
    n = (int32_t)get_u16(p);
    p += 2;
    q->columns = calloc((size_t)(n ? n : 1), sizeof(char *));
    if (!q->columns) got = -1;
    for (int32_t i = 0; got == 1 && i < n; i++) {
      got = text_get(&p, end, &q->columns[i]);
      if (got == 1) q->n_columns = i + 1;
    }
  } else if (got == 1) {
    got = 0;
  }
  if (got == 1 && (p != end || q->name[0] == 0)) got = 0;
  if (got != 1) {
    ar_feed_request_free(q);
    if (got < 0) return err(report, REPORT_NO_MEMORY, "live feed: request");
    return err(report, REPORT_REFUSED, "live feed: a REQUEST message whose "
               "body of %lld bytes is not a name and a list of columns",
               (long long)h.body_bytes);
  }
  *out = q;
  return REPORT_OK;
}

const char *ar_feed_request_name(const ArFeedRequest *q) { return q->name; }
int64_t ar_feed_request_first_row(const ArFeedRequest *q) { return q->first_row; }
int32_t ar_feed_request_column_count(const ArFeedRequest *q) { return q->n_columns; }
const char *ar_feed_request_column(const ArFeedRequest *q, int32_t i) {
  return (i >= 0 && i < q->n_columns) ? q->columns[i] : NULL;
}

int ar_feed_error(const char *text, void **out, int64_t *out_len,
                  Report *report) {
  BEGIN(report);
  if (text == NULL || out == NULL || out_len == NULL)
    return err(report, REPORT_INVALID, "ar_feed_error: a NULL argument");
  int64_t body = (int64_t)strlen(text);
  uint8_t *m = malloc((size_t)(AR_FEED_HEADER_BYTES + body));
  if (!m) return err(report, REPORT_NO_MEMORY, "live feed: error message");
  memcpy(m + AR_FEED_HEADER_BYTES, text, (size_t)body);
  header_put(m, AR_FEED_ERROR, body, -1, 0, 0);
  *out = m;
  *out_len = AR_FEED_HEADER_BYTES + body;
  return REPORT_OK;
}

int ar_feed_error_read(const void *msg, int64_t len, const char **text,
                       int64_t *text_len, Report *report) {
  BEGIN(report);
  if (text == NULL || text_len == NULL)
    return err(report, REPORT_INVALID, "ar_feed_error_read: a NULL argument");
  ArFeedHeader h;
  int st = message_get(msg, len, AR_FEED_ERROR, &h, report);
  if (st != REPORT_OK) return st;
  *text = (const char *)msg + AR_FEED_HEADER_BYTES;
  *text_len = h.body_bytes;
  return REPORT_OK;
}

/* -- the feed: the writer's side of one reader -- */

struct ArFeed {
  ArRing *ring;
  int32_t *leaves;       /* the ring's leaves the feed carries, in its order */
  int32_t n_leaves;
  int32_t *fields;       /* the ring's top-level fields it carries, in its order */
  int32_t n_fields;
  int all;               /* the request named no column: every field */
  int32_t n_bits;        /* its rows of bits: validity, and boolean values */
  int32_t n_var;         /* its variable-width leaves */
  int64_t row_bytes;     /* one row's bytes in the fixed-width leaves, and
                            its lengths in the variable-width ones */
  int64_t next;          /* the next row to send */
  int64_t live;          /* the ring's next row when the feed was opened */
  uint8_t *buf;
  int64_t cap;
  Pin pin;               /* the feed's own pin: linked for a copy alone */
};

#define LEAF_BYTES 12    /* a leaf in HELLO */

static void leaf_put(const Leaf *lf, uint8_t *p) {
  p[0] = (uint8_t)lf->kind;
  p[1] = (uint8_t)((lf->nullable ? 1 : 0) | (lf->large_offsets ? 2 : 0) |
                   (lf->is_list ? 4 : 0));
  p[2] = (uint8_t)lf->cls;
  p[3] = 0;
  put_u32(p + 4, (uint32_t)lf->itemsize);
  put_u32(p + 8, (uint32_t)lf->width);
}

/* The leaves under a field: a struct's are its children's, any other
 * field is one leaf (flatten). */
static int32_t field_leaves(const struct ArrowSchema *s) {
  if (strcmp(s->format, "+s") != 0) return 1;
  int32_t n = 0;
  for (int64_t i = 0; i < s->n_children; i++) n += field_leaves(s->children[i]);
  return n;
}

void ar_feed_close(ArFeed *f) {
  if (f == NULL) return;
  if (f->ring) ring_unref(f->ring);
  free(f->leaves);
  free(f->fields);
  free(f->pin.var_lo);
  free(f->buf);
  free(f);
}

int ar_feed_open(ArRing *r, const ArFeedRequest *q, int64_t buffer_bytes,
                 ArFeed **out, Report *report) {
  BEGIN(report);
  if (out == NULL)
    return err(report, REPORT_INVALID, "ar_feed_open: a NULL argument");
  *out = NULL;
  if (r == NULL || q == NULL || buffer_bytes < 0)
    return err(report, REPORT_INVALID, "ar_feed_open: no ring, no request, "
               "or a buffer under 0 bytes");
  ArFeed *f = calloc(1, sizeof *f);
  if (!f) return err(report, REPORT_NO_MEMORY, "live feed");
  f->cap = buffer_bytes ? buffer_bytes : AR_FEED_BUFFER_BYTES;
  if (f->cap < AR_FEED_HEADER_BYTES) f->cap = AR_FEED_HEADER_BYTES;
  f->leaves = calloc((size_t)(r->n_leaves ? r->n_leaves : 1), sizeof(int32_t));
  f->fields = calloc((size_t)(r->schema.n_children ? r->schema.n_children : 1),
                     sizeof(int32_t));
  f->pin.var_lo = calloc((size_t)(r->n_var ? r->n_var : 1), sizeof(int64_t));
  f->buf = malloc((size_t)f->cap);
  if (!f->leaves || !f->fields || !f->pin.var_lo || !f->buf) {
    ar_feed_close(f);
    return err(report, REPORT_NO_MEMORY, "live feed: a buffer of %lld bytes",
               (long long)(buffer_bytes ? buffer_bytes : AR_FEED_BUFFER_BYTES));
  }
  /* the columns' leaves: a top-level field's leaves follow each other */
  const struct ArrowSchema *s = &r->schema;
  if (q->n_columns == 0) {
    for (int32_t i = 0; i < r->n_leaves; i++) f->leaves[i] = i;
    f->n_leaves = r->n_leaves;
    for (int64_t i = 0; i < s->n_children; i++) f->fields[i] = (int32_t)i;
    f->n_fields = (int32_t)s->n_children;
    f->all = 1;
  }
  for (int32_t c = 0; c < q->n_columns; c++) {
    int32_t first = 0, count = 0, field = 0;
    for (int64_t i = 0; i < s->n_children; i++) {
      int32_t n = field_leaves(s->children[i]);
      if (s->children[i]->name && strcmp(s->children[i]->name, q->columns[c]) == 0) {
        count = n;
        field = (int32_t)i;
        break;
      }
      first += n;
    }
    int twice = 0;
    for (int32_t e = 0; e < c; e++)
      if (strcmp(q->columns[e], q->columns[c]) == 0) twice = 1;
    if (count == 0 || twice) {
      ar_feed_close(f);
      if (twice)
        return err(report, REPORT_REFUSED, "live feed: the request names the "
                   "column '%s' twice", q->columns[c]);
      return err(report, REPORT_REFUSED, "live feed: the stream has no column "
                 "'%s'", q->columns[c]);
    }
    for (int32_t k = 0; k < count; k++) f->leaves[f->n_leaves++] = first + k;
    f->fields[f->n_fields++] = field;
  }
  for (int32_t k = 0; k < f->n_leaves; k++) {
    const Leaf *lf = &r->leaves[f->leaves[k]];
    if (lf->nullable) f->n_bits++;
    switch (lf->kind) {
      case K_PRIM: f->row_bytes += lf->itemsize; break;
      case K_BYTES: f->row_bytes += lf->width; break;
      case K_FSL: f->row_bytes += lf->width * lf->itemsize; break;
      case K_BOOL: f->n_bits++; break;
      case K_VAR: f->row_bytes += 4; f->n_var++; break;
    }
  }
  int64_t committed = atomic_load(&r->committed);
  if (q->first_row > committed) {
    ar_feed_close(f);
    return err(report, REPORT_REFUSED, "live feed: the reader asks for row "
               "%lld, and the stream's next row is %lld. The writer started "
               "again and its row numbers began again: the reader's rows are "
               "an earlier run's", (long long)q->first_row,
               (long long)committed);
  }
  f->next = q->first_row >= 0 ? q->first_row : committed;
  f->live = committed;
  f->ring = r;
  ring_ref(r);
  *out = f;
  return REPORT_OK;
}

int64_t ar_feed_next_row(const ArFeed *f) { return f->next; }

/* Room for a message of `need` bytes in the feed's buffer. */
static int feed_room(ArFeed *f, int64_t need, Report *report) {
  if (need <= f->cap) return REPORT_OK;
  uint8_t *b = realloc(f->buf, (size_t)need);
  if (!b)
    return err(report, REPORT_NO_MEMORY, "live feed: a buffer of %lld bytes",
               (long long)need);
  f->buf = b;
  f->cap = need;
  return REPORT_OK;
}

/* -- the schema of a HELLO: an Arrow IPC schema message --
 *
 * The bytes are an encapsulated message of the Arrow IPC format: the
 * continuation mark (4 bytes of 0xFF), the length of the metadata (4
 * bytes), and the metadata: a flatbuffer of the table Message whose
 * header is a Schema (format/Message.fbs and format/Schema.fbs of
 * Apache Arrow). The Arrow libraries read them (pyarrow.ipc.read_schema,
 * arrow-go's ipc.NewReader), and so does a reader from before the core
 * wrote them, when each host wrote them with its Arrow library.
 *
 * The flatbuffer is written from its start to its end: a table, and
 * after it what the table refers to. A reference is 4 bytes: the
 * distance from itself forward to its target, filled in when the target
 * is written. A table begins with the distance back to its vtable. The
 * vtable gives the place in the table of each member, by the member's
 * number in the .fbs file. A value is aligned to its size, counted from
 * the flatbuffer's first byte. */
typedef struct { uint8_t *p; int64_t len, cap; int failed; } Fb;

static void fb_zeros(Fb *b, int64_t n) {
  if (b->failed) return;
  if (b->len + n > b->cap) {
    int64_t cap = b->cap ? b->cap : 1024;
    while (cap < b->len + n) cap *= 2;
    uint8_t *p = realloc(b->p, (size_t)cap);
    if (!p) { b->failed = 1; return; }
    b->p = p;
    b->cap = cap;
  }
  memset(b->p + b->len, 0, (size_t)n);
  b->len += n;
}

static void fb_align(Fb *b, int64_t to) {
  if (b->len % to) fb_zeros(b, to - b->len % to);
}

/* `size` bytes of v at `at`, the least byte first. */
static void fb_put(Fb *b, int64_t at, uint64_t v, int size) {
  if (b->failed) return;
  for (int k = 0; k < size; k++) b->p[at + k] = (uint8_t)(v >> (8 * k));
}

/* The reference at `at` gets its target. */
static void fb_ref(Fb *b, int64_t at, int64_t target) {
  fb_put(b, at, (uint64_t)(target - at), 4);
}

/* One member of a table: its number in the .fbs file, its size in
 * bytes (1, 2, 4 or 8) and its value. A reference has the size 4 and
 * the value 0. `at`: its place, which fb_table answers. */
typedef struct { int slot, size; uint64_t value; int64_t at; } FbMember;

/* A table whose .fbs has `slots` members, with the n members of m and
 * no other. Answers the table's place. */
static int64_t fb_table(Fb *b, int slots, FbMember *m, int n) {
  fb_align(b, 4);
  int64_t vtable = b->len, vtable_bytes = 4 + 2 * (int64_t)slots;
  int64_t table = vtable + vtable_bytes + (vtable_bytes % 4 ? 2 : 0);
  int64_t end = table + 4;
  for (int i = 0; i < n; i++) {
    end += (m[i].size - end % m[i].size) % m[i].size;
    m[i].at = end;
    end += m[i].size;
  }
  fb_zeros(b, end - vtable);
  fb_put(b, vtable, (uint64_t)vtable_bytes, 2);
  fb_put(b, vtable + 2, (uint64_t)(end - table), 2);
  for (int i = 0; i < n; i++) {
    fb_put(b, vtable + 4 + 2 * m[i].slot, (uint64_t)(m[i].at - table), 2);
    fb_put(b, m[i].at, m[i].value, m[i].size);
  }
  fb_put(b, table, (uint64_t)(table - vtable), 4);
  return table;
}

/* A text of n bytes; the reference at `ref` gets it. */
static void fb_text(Fb *b, int64_t ref, const char *text, int64_t n) {
  fb_align(b, 4);
  int64_t at = b->len;
  fb_ref(b, ref, at);
  fb_zeros(b, 4 + n + 1);           /* its length, its bytes, a 0 byte */
  fb_put(b, at, (uint64_t)n, 4);
  if (!b->failed && n) memcpy(b->p + at + 4, text, (size_t)n);
}

/* A vector of n references; the reference at `ref` gets it. Answers the
 * place of its first reference. */
static int64_t fb_vector(Fb *b, int64_t ref, int64_t n) {
  fb_align(b, 4);
  int64_t at = b->len;
  fb_ref(b, ref, at);
  fb_zeros(b, 4 + 4 * n);
  fb_put(b, at, (uint64_t)n, 4);
  return at + 4;
}

/* An ArrowSchema's metadata (metadata_bytes) as a vector of the table
 * KeyValue {key, value}. */
static void fb_metadata(Fb *b, int64_t ref, const char *md) {
  int32_t n, key_len, value_len;
  memcpy(&n, md, 4);
  md += 4;
  int64_t refs = fb_vector(b, ref, n);
  for (int32_t i = 0; i < n; i++) {
    memcpy(&key_len, md, 4);
    const char *key = md + 4;
    md += 4 + key_len;
    memcpy(&value_len, md, 4);
    const char *value = md + 4;
    md += 4 + value_len;
    FbMember m[2] = {{0, 4, 0, 0}, {1, 4, 0, 0}};
    fb_ref(b, refs + 4 * i, fb_table(b, 2, m, 2));
    fb_text(b, m[0].at, key, key_len);
    fb_text(b, m[1].at, value, value_len);
  }
}

/* The numbers of Schema.fbs: the union Type, and TimeUnit. */
enum { FB_INT = 2, FB_FLOATING_POINT = 3, FB_BINARY = 4, FB_UTF8 = 5,
       FB_BOOL = 6, FB_DECIMAL = 7, FB_DATE = 8, FB_TIME = 9,
       FB_TIMESTAMP = 10, FB_LIST = 12, FB_STRUCT = 13,
       FB_FIXED_SIZE_BINARY = 15, FB_FIXED_SIZE_LIST = 16, FB_DURATION = 18,
       FB_LARGE_BINARY = 19, FB_LARGE_UTF8 = 20, FB_LARGE_LIST = 21 };

static int fb_time_unit(char c) {
  return c == 's' ? 0 : c == 'm' ? 1 : c == 'u' ? 2 : 3;
}

/* The table Field of one field of a schema, and the fields in it; the
 * reference at `ref` gets it. Every format the ring takes (flatten) has
 * its type here. */
static int fb_field(Fb *b, const struct ArrowSchema *s, int64_t ref,
                    Report *report) {
  const char *f = s->format ? s->format : "";
  int type = 0, slots = 0, n = 0;
  FbMember t[3];
  const char *timezone = NULL;
  int cls;
  int64_t size;
  memset(t, 0, sizeof t);
#define MEMBER(number, bytes, v) \
  (t[n].slot = (number), t[n].size = (bytes), t[n].value = (uint64_t)(v), n++)
  if (strcmp(f, "b") == 0) type = FB_BOOL;
  else if (strcmp(f, "u") == 0) type = FB_UTF8;
  else if (strcmp(f, "U") == 0) type = FB_LARGE_UTF8;
  else if (strcmp(f, "z") == 0) type = FB_BINARY;
  else if (strcmp(f, "Z") == 0) type = FB_LARGE_BINARY;
  else if (strcmp(f, "+s") == 0) type = FB_STRUCT;
  else if (strcmp(f, "+l") == 0) type = FB_LIST;
  else if (strcmp(f, "+L") == 0) type = FB_LARGE_LIST;
  else if (strncmp(f, "+w:", 3) == 0) {
    type = FB_FIXED_SIZE_LIST; slots = 1;
    MEMBER(0, 4, (uint32_t)atoll(f + 3));               /* listSize */
  } else if (f[0] == 'w' && f[1] == ':') {
    type = FB_FIXED_SIZE_BINARY; slots = 1;
    MEMBER(0, 4, (uint32_t)atoll(f + 2));               /* byteWidth */
  } else if (f[0] == 'd' && f[1] == ':') {
    int precision = 0, scale = 0, bits = 128;
    sscanf(f + 2, "%d,%d,%d", &precision, &scale, &bits);
    type = FB_DECIMAL; slots = 3;
    MEMBER(0, 4, (uint32_t)precision);
    MEMBER(1, 4, (uint32_t)scale);
    MEMBER(2, 4, (uint32_t)bits);                       /* bitWidth */
  } else if (strcmp(f, "tdD") == 0 || strcmp(f, "tdm") == 0) {
    type = FB_DATE; slots = 1;
    MEMBER(0, 2, f[2] == 'D' ? 0 : 1);                  /* unit: day, millisecond */
  } else if (f[0] == 't' && f[1] == 't' && f[2] && f[3] == 0) {
    type = FB_TIME; slots = 2;
    MEMBER(0, 2, fb_time_unit(f[2]));
    MEMBER(1, 4, (f[2] == 's' || f[2] == 'm') ? 32 : 64);   /* bitWidth */
  } else if (f[0] == 't' && f[1] == 's' && f[2] && f[3] == ':') {
    type = FB_TIMESTAMP; slots = 2;
    MEMBER(0, 2, fb_time_unit(f[2]));
    if (f[4]) {
      timezone = f + 4;
      MEMBER(1, 4, 0);
    }
  } else if (f[0] == 't' && f[1] == 'D' && f[2] && f[3] == 0) {
    type = FB_DURATION; slots = 1;
    MEMBER(0, 2, fb_time_unit(f[2]));
  } else if (parse_prim(f, &cls, &size) == 0 && cls == C_FLOAT) {
    type = FB_FLOATING_POINT; slots = 1;
    MEMBER(0, 2, size == 2 ? 0 : size == 4 ? 1 : 2);    /* precision */
  } else if (parse_prim(f, &cls, &size) == 0) {
    type = FB_INT; slots = 2;
    MEMBER(0, 4, (uint32_t)(8 * size));                 /* bitWidth */
    MEMBER(1, 1, cls == C_SIGNED);                      /* is_signed */
  } else {
    return err(report, REPORT_UNSUPPORTED, "live feed: the schema of a "
               "HELLO: the field '%s' has the type '%s', which the ring "
               "does not take", s->name ? s->name : "", f);
  }
#undef MEMBER
  int has_metadata = metadata_bytes(s->metadata) > 0;
  FbMember m[6] = {
    {0, 4, 0, 0},                                       /* name */
    {1, 1, (s->flags & ARROW_FLAG_NULLABLE) != 0, 0},   /* nullable */
    {2, 1, (uint64_t)type, 0},                          /* type_type */
    {3, 4, 0, 0},                                       /* type */
    {5, 4, 0, 0},                                       /* children */
    {6, 4, 0, 0},                                       /* custom_metadata */
  };
  fb_ref(b, ref, fb_table(b, 7, m, has_metadata ? 6 : 5));
  const char *name = s->name ? s->name : "";
  fb_text(b, m[0].at, name, (int64_t)strlen(name));
  fb_ref(b, m[3].at, fb_table(b, slots, t, n));
  if (timezone) fb_text(b, t[1].at, timezone, (int64_t)strlen(timezone));
  int64_t refs = fb_vector(b, m[4].at, s->n_children);
  for (int64_t i = 0; i < s->n_children; i++) {
    int st = fb_field(b, s->children[i], refs + 4 * i, report);
    if (st != REPORT_OK) return st;
  }
  if (has_metadata) fb_metadata(b, m[5].at, s->metadata);
  return REPORT_OK;
}

/* The schema bytes of a feed's HELLO in *out (free it): the fields the
 * feed carries, each with its metadata, and the metadata of the schema
 * when the feed carries every field. */
static int feed_schema(const ArFeed *f, uint8_t **out, int64_t *out_len,
                       Report *report) {
  const struct ArrowSchema *s = &f->ring->schema;
  Fb b = {0};
  fb_zeros(&b, 4);                  /* the reference to the Message */
  FbMember message[4] = {
    {0, 2, 4, 0},                   /* version: V5 */
    {1, 1, 1, 0},                   /* header_type: Schema */
    {2, 4, 0, 0},                   /* header */
    {3, 8, 0, 0},                   /* bodyLength */
  };
  fb_ref(&b, 0, fb_table(&b, 5, message, 4));
  int has_metadata = f->all && metadata_bytes(s->metadata) > 0;
  FbMember schema[3] = {
    {0, 2, 0, 0},                   /* endianness: little */
    {1, 4, 0, 0},                   /* fields */
    {2, 4, 0, 0},                   /* custom_metadata */
  };
  fb_ref(&b, message[2].at, fb_table(&b, 4, schema, has_metadata ? 3 : 2));
  int64_t refs = fb_vector(&b, schema[1].at, f->n_fields);
  for (int32_t i = 0; i < f->n_fields; i++) {
    int st = fb_field(&b, s->children[f->fields[i]], refs + 4 * i, report);
    if (st != REPORT_OK) { free(b.p); return st; }
  }
  if (has_metadata) fb_metadata(&b, schema[2].at, s->metadata);
  fb_align(&b, 8);
  uint8_t *bytes = b.failed ? NULL : malloc((size_t)(8 + b.len));
  if (!bytes) {
    free(b.p);
    return err(report, REPORT_NO_MEMORY, "live feed: the schema of a HELLO");
  }
  memset(bytes, 0xFF, 4);
  for (int k = 0; k < 4; k++) bytes[4 + k] = (uint8_t)(b.len >> (8 * k));
  memcpy(bytes + 8, b.p, (size_t)b.len);
  free(b.p);
  *out = bytes;
  *out_len = 8 + b.len;
  return REPORT_OK;
}

int ar_feed_hello(ArFeed *f, int64_t revision, const void **msg, int64_t *len,
                  Report *report) {
  BEGIN(report);
  if (f == NULL || msg == NULL || len == NULL)
    return err(report, REPORT_INVALID, "ar_feed_hello: a NULL argument");
  uint8_t *schema = NULL;
  int64_t schema_len = 0;
  int st = feed_schema(f, &schema, &schema_len, report);
  if (st != REPORT_OK) return st;
  int64_t body = 4 + (int64_t)f->n_leaves * LEAF_BYTES + 4 + schema_len;
  if (body > AR_FEED_MOST_BODY_BYTES) {
    free(schema);
    return err(report, REPORT_OVERFLOW, "live feed: a schema of %lld bytes",
               (long long)schema_len);
  }
  st = feed_room(f, AR_FEED_HEADER_BYTES + body, report);
  if (st != REPORT_OK) { free(schema); return st; }
  uint8_t *p = f->buf + AR_FEED_HEADER_BYTES;
  put_u32(p, (uint32_t)f->n_leaves); p += 4;
  for (int32_t k = 0; k < f->n_leaves; k++, p += LEAF_BYTES)
    leaf_put(&f->ring->leaves[f->leaves[k]], p);
  put_u32(p, (uint32_t)schema_len); p += 4;
  memcpy(p, schema, (size_t)schema_len);
  free(schema);
  header_put(f->buf, AR_FEED_HELLO, body, f->next, revision, f->live);
  *msg = f->buf;
  *len = AR_FEED_HEADER_BYTES + body;
  return REPORT_OK;
}

/* The leaves of a HELLO body: *leaves and their count; the schema after
 * them. */
static int hello_get(const void *msg, int64_t len, const uint8_t **leaves,
                     int64_t *n_leaves, const uint8_t **schema,
                     int64_t *schema_len, Report *report) {
  ArFeedHeader h;
  int st = message_get(msg, len, AR_FEED_HELLO, &h, report);
  if (st != REPORT_OK) return st;
  const uint8_t *p = (const uint8_t *)msg + AR_FEED_HEADER_BYTES;
  const uint8_t *end = p + h.body_bytes;
  int64_t n = end - p >= 4 ? get_u32(p) : -1;
  if (n < 0 || (end - p - 4) / LEAF_BYTES < n ||
      end - p - 4 - n * LEAF_BYTES < 4 ||
      get_u32(p + 4 + n * LEAF_BYTES) != end - p - 8 - n * LEAF_BYTES)
    return err(report, REPORT_REFUSED, "live feed: a HELLO message whose "
               "body of %lld bytes is not a list of leaves and a schema",
               (long long)h.body_bytes);
  *leaves = p + 4;
  *n_leaves = n;
  *schema = p + 4 + n * LEAF_BYTES + 4;
  *schema_len = end - *schema;
  return REPORT_OK;
}

int ar_feed_hello_read(const void *msg, int64_t len, const void **schema,
                       int64_t *schema_len, Report *report) {
  BEGIN(report);
  if (schema == NULL || schema_len == NULL)
    return err(report, REPORT_INVALID, "ar_feed_hello_read: a NULL argument");
  const uint8_t *leaves, *sch;
  int64_t n;
  int st = hello_get(msg, len, &leaves, &n, &sch, schema_len, report);
  if (st != REPORT_OK) return st;
  *schema = sch;
  return REPORT_OK;
}

int ar_feed_check(const ArRing *r, const void *hello, int64_t len,
                  Report *report) {
  BEGIN(report);
  if (r == NULL) return err(report, REPORT_INVALID, "ar_feed_check: no ring");
  const uint8_t *leaves, *sch;
  int64_t n, sch_len;
  int st = hello_get(hello, len, &leaves, &n, &sch, &sch_len, report);
  if (st != REPORT_OK) return st;
  if (n != r->n_leaves)
    return err(report, REPORT_REFUSED, "live feed: the feed has %lld leaves "
               "and the reader's ring has %d: the ring was not made from the "
               "feed's schema", (long long)n, r->n_leaves);
  for (int32_t i = 0; i < r->n_leaves; i++) {
    uint8_t mine[LEAF_BYTES];
    leaf_put(&r->leaves[i], mine);
    const uint8_t *theirs = leaves + (int64_t)i * LEAF_BYTES;
    if (memcmp(mine, theirs, LEAF_BYTES) != 0)
      return err(report, REPORT_REFUSED, "live feed: leaf %d ('%s') of the "
                 "reader's ring is not the feed's leaf %d: kind %d and %d, "
                 "flags %d and %d, item size %u and %u, width %u and %u. The "
                 "ring was not made from the feed's schema.", i,
                 r->leaves[i].path, i, mine[0], theirs[0], mine[1], theirs[1],
                 get_u32(mine + 4), get_u32(theirs + 4), get_u32(mine + 8),
                 get_u32(theirs + 8));
  }
  return REPORT_OK;
}

int ar_feed_begin(ArRing *r, const void *hello, int64_t len, int backfill,
                  Report *report) {
  int st = ar_feed_check(r, hello, len, report);
  if (st != REPORT_OK) return st;
  ArFeedHeader h;
  st = ar_feed_header(hello, &h, report);
  if (st != REPORT_OK) return st;
  if (backfill && h.live_row < 0)
    return err(report, REPORT_UNSUPPORTED, "live feed: this reader asks for "
               "a backfill, and the writer's HELLO does not say its live "
               "row: the writer's library is from before the backfill. "
               "Connect without the backfill, or run the writer with this "
               "version of the library or a later one");
  atomic_store(&r->live_row, h.live_row);
  atomic_store(&r->fed, 1);
  if (h.row <= atomic_load(&r->pending)) return REPORT_OK;
  int64_t pending = 0;
  return append_begin(r, h.row, 0, &pending, report);   /* the jump alone */
}

/* The bytes of n rows in a ROWS body, without the elements of the
 * variable-width leaves. */
static int64_t feed_fixed_bytes(const ArFeed *f, int64_t n) {
  return n * f->row_bytes + (int64_t)f->n_bits * ((n + 7) / 8);
}

/* n bits of the ring's bitmap `src`, from the slot of row lo on and
 * around the ring's end, to dst from its bit 0. Returns the byte after
 * them. */
static uint8_t *feed_put_bits(uint8_t *dst, const uint8_t *src,
                              int64_t capacity, int64_t lo, int64_t n) {
  int64_t bytes = (n + 7) / 8, slot = lo % capacity;
  if ((slot & 7) == 0 && slot + n <= capacity) {
    memcpy(dst, src + (slot >> 3), (size_t)bytes);
    if (n & 7) dst[bytes - 1] &= (uint8_t)((1u << (n & 7)) - 1);
    return dst + bytes;
  }
  memset(dst, 0, (size_t)bytes);
  for (int64_t i = 0; i < n; i++) {
    if (bit_test(src, slot)) bit_set(dst, i);
    if (++slot == capacity) slot = 0;
  }
  return dst + bytes;
}

/* n rows of `width` bytes each of the ring's storage `src`, from the
 * slot of row lo on and around the ring's end. Returns the byte after
 * them. */
static uint8_t *feed_put_rows(uint8_t *dst, const uint8_t *src, int64_t width,
                              int64_t capacity, int64_t lo, int64_t n) {
  int64_t slot = lo % capacity;
  int64_t first = n < capacity - slot ? n : capacity - slot;
  memcpy(dst, src + slot * width, (size_t)(first * width));
  if (n > first) memcpy(dst + first * width, src, (size_t)((n - first) * width));
  return dst + n * width;
}

static void feed_unpin(ArFeed *f) {
  ArRing *r = f->ring;
  pthread_mutex_lock(&r->pin_mu);
  Pin **pp = &r->pins;
  while (*pp && *pp != &f->pin) pp = &(*pp)->next;
  if (*pp) *pp = f->pin.next;
  pthread_mutex_unlock(&r->pin_mu);
}

int ar_feed_next(ArFeed *f, int64_t revision, const void **msg, int64_t *len,
                 int64_t *rows, Report *report) {
  BEGIN(report);
  if (f == NULL || msg == NULL || len == NULL || rows == NULL)
    return err(report, REPORT_INVALID, "ar_feed_next: a NULL argument");
  ArRing *r = f->ring;
  *rows = 0;
  /* the most rows whose fixed part the buffer holds; one row always
   * goes, and the buffer grows for it */
  int64_t room = f->cap - AR_FEED_HEADER_BYTES, most = r->capacity;
  if (feed_fixed_bytes(f, most) > room) {
    most = room * 8 / (8 * f->row_bytes + f->n_bits);
    while (most > 1 && feed_fixed_bytes(f, most) > room) most--;
    if (most < 1) most = 1;
  }
  double t0 = now_mono();
  /* THE PIN RULE: the rows come from the readable window and the pin is
   * linked in one hold of pin_mu. THE MARGIN (arrow_ring.h): they begin
   * above the oldest quarter of a full ring. */
  pthread_mutex_lock(&r->pin_mu);
  int64_t lo = ar_oldest_seq(r);
  int64_t above = atomic_load(&r->pending) - r->capacity
                  + (int64_t)((double)r->capacity * AR_RING_MARGIN_SHARE);
  if (lo < above) lo = above;
  if (lo < f->next) lo = f->next;
  int64_t hi = atomic_load(&r->committed);
  if (hi - lo > most) hi = lo + most;
  if (lo < hi) {
    f->pin.lo = lo;
    f->pin.hi = hi;
    f->pin.t0_mono = t0;
    for (int32_t i = 0; i < r->n_var; i++)
      f->pin.var_lo[i] = r->leaves[r->var_leaves[i]].starts[lo % r->capacity];
    f->pin.next = r->pins;
    r->pins = &f->pin;
  }
  pthread_mutex_unlock(&r->pin_mu);
  if (lo >= hi) {                       /* no row: the revision alone */
    header_put(f->buf, AR_FEED_ROWS, 0, -1, revision, 0);
    *msg = f->buf;
    *len = AR_FEED_HEADER_BYTES;
    return REPORT_OK;
  }
  /* how many of the rows fit, with their elements */
  int64_t n = hi - lo, elem_bytes = 0;
  if (f->n_var) {
    int64_t i = 0;
    for (; i < n; i++) {
      int64_t slot = (lo + i) % r->capacity, row = 0;
      for (int32_t k = 0; k < f->n_leaves; k++) {
        const Leaf *lf = &r->leaves[f->leaves[k]];
        if (lf->kind == K_VAR) row += lf->lens[slot] * lf->itemsize;
      }
      if (i > 0 && feed_fixed_bytes(f, i + 1) + elem_bytes + row > room) break;
      elem_bytes += row;
    }
    n = i;
  }
  int64_t body = feed_fixed_bytes(f, n) + elem_bytes;
  int st = REPORT_OK;
  if (body > AR_FEED_MOST_BODY_BYTES)
    st = err(report, REPORT_OVERFLOW, "live feed: row %lld is %lld bytes, and "
             "a message holds %d", (long long)lo, (long long)body,
             AR_FEED_MOST_BODY_BYTES);
  if (st == REPORT_OK)
    st = feed_room(f, AR_FEED_HEADER_BYTES + body, report);
  if (st != REPORT_OK) { feed_unpin(f); return st; }

  uint8_t *p = f->buf + AR_FEED_HEADER_BYTES;
  for (int32_t k = 0; k < f->n_leaves && st == REPORT_OK; k++) {
    const Leaf *lf = &r->leaves[f->leaves[k]];
    if (lf->valid) p = feed_put_bits(p, lf->valid, r->capacity, lo, n);
    switch (lf->kind) {
      case K_PRIM:
        p = feed_put_rows(p, lf->data, lf->itemsize, r->capacity, lo, n);
        break;
      case K_BYTES:
        p = feed_put_rows(p, lf->data, lf->width, r->capacity, lo, n);
        break;
      case K_FSL:
        p = feed_put_rows(p, lf->data, lf->width * lf->itemsize, r->capacity,
                          lo, n);
        break;
      case K_BOOL:
        p = feed_put_bits(p, lf->data, r->capacity, lo, n);
        break;
      case K_VAR: {
        uint8_t *lens = p;
        p += n * 4;
        Seg seg = {0, 0, NULL, 0};
        for (int64_t i = 0; i < n; i++) {
          int64_t slot = (lo + i) % r->capacity, count = lf->lens[slot];
          put_u32(lens + i * 4, (uint32_t)count);
          if (count == 0) continue;
          int64_t start = lf->starts[slot];
          if ((start < seg.start || start >= seg.start + seg.n) &&
              !pool_find(&lf->pool, start, &seg)) {
            st = err(report, REPORT_STALE, "field '%s': segment recycled "
                     "under pin (internal error)", lf->path);
            break;
          }
          memcpy(p, seg.data + (start - seg.start) * lf->itemsize,
                 (size_t)(count * lf->itemsize));
          p += count * lf->itemsize;
        }
        break;
      }
    }
  }
  feed_unpin(f);
  if (st != REPORT_OK) return st;
  header_put(f->buf, AR_FEED_ROWS, body, lo, revision, n);
  f->next = lo + n;
  *msg = f->buf;
  *len = AR_FEED_HEADER_BYTES + body;
  *rows = n;
  return REPORT_OK;
}

/* -- the reader's side: a ROWS message into its ring -- */

/* Where one leaf's part of a ROWS body is. */
typedef struct FeedLeaf {
  const uint8_t *valid;    /* its validity bits, NULL for a leaf with none */
  const uint8_t *data;     /* its rows; a variable-width leaf: its lengths */
  const uint8_t *elems;    /* a variable-width leaf: its elements */
} FeedLeaf;

/* The part of the body at *p that is leaf `lf` for n rows; *p moves past
 * it. 0 when the body ends before the leaf does. */
static int feed_leaf_get(const Leaf *lf, int64_t n, const uint8_t **p,
                         const uint8_t *end, FeedLeaf *out) {
  int64_t bits = (n + 7) / 8, width = 0;
  out->valid = out->elems = NULL;
  if (lf->nullable) {
    if (end - *p < bits) return 0;
    out->valid = *p;
    *p += bits;
  }
  switch (lf->kind) {
    case K_PRIM: width = lf->itemsize; break;
    case K_BYTES: width = lf->width; break;
    case K_FSL: width = lf->width * lf->itemsize; break;
    case K_VAR: width = 4; break;
    case K_BOOL: break;
  }
  int64_t need = bits;                           /* K_BOOL */
  if (lf->kind != K_BOOL) {
    if (width > 0 && n > (end - *p) / width) return 0;
    need = n * width;
  }
  if (end - *p < need) return 0;
  out->data = *p;
  *p += need;
  if (lf->kind == K_VAR) {
    int64_t total = 0;
    for (int64_t i = 0; i < n; i++) total += get_u32(out->data + i * 4);
    if (total > (end - *p) / lf->itemsize) return 0;
    out->elems = *p;
    *p += total * lf->itemsize;
  }
  return 1;
}

/* Rows [skip, skip + n) of a leaf's part of a body into the ring's
 * slots from row `pending` on. */
static int feed_leaf_take(ArRing *r, Leaf *lf, const FeedLeaf *fl,
                          int64_t skip, int64_t n, int64_t pending,
                          Report *report) {
  const uint8_t *elems = fl->elems;
  if (lf->kind == K_VAR)
    for (int64_t i = 0; i < skip; i++)
      elems += (int64_t)get_u32(fl->data + i * 4) * lf->itemsize;
  int64_t done = 0;
  while (done < n) {
    int64_t slot = (pending + done) % r->capacity, span = n - done;
    if (slot + span > r->capacity) span = r->capacity - slot;
    int64_t row = skip + done;
    if (lf->valid) copy_bits(lf->valid, slot, fl->valid, row, span);
    switch (lf->kind) {
      case K_PRIM:
        memcpy(lf->data + slot * lf->itemsize, fl->data + row * lf->itemsize,
               (size_t)(span * lf->itemsize));
        break;
      case K_BYTES:
        memcpy(lf->data + slot * lf->width, fl->data + row * lf->width,
               (size_t)(span * lf->width));
        break;
      case K_FSL:
        memcpy(lf->data + slot * lf->width * lf->itemsize,
               fl->data + row * lf->width * lf->itemsize,
               (size_t)(span * lf->width * lf->itemsize));
        break;
      case K_BOOL:
        copy_bits(lf->data, slot, fl->data, row, span);
        break;
      case K_VAR:
        /* the oldest row live after this span: the first one past it,
         * whose slot this span does not touch (pool_retire) */
        pool_retire(r, lf, pending + done + span - r->capacity);
        for (int64_t i = 0; i < span; i++) {
          int64_t bytes = (int64_t)get_u32(fl->data + (row + i) * 4) * lf->itemsize;
          int64_t start, count;
          int st = pool_alloc(&lf->pool, lf->path, elems, bytes, &start,
                              &count, report);
          if (st != REPORT_OK) return st;
          lf->starts[slot + i] = start;
          lf->lens[slot + i] = count;
          elems += bytes;
        }
        break;
    }
    done += span;
  }
  return REPORT_OK;
}

int ar_feed_apply(ArRing *r, const void *msg, int64_t len, Report *report) {
  BEGIN(report);
  if (r == NULL) return err(report, REPORT_INVALID, "ar_feed_apply: no ring");
  ArFeedHeader h;
  int st = message_get(msg, len, AR_FEED_ROWS, &h, report);
  if (st != REPORT_OK) return st;
  const uint8_t *body = (const uint8_t *)msg + AR_FEED_HEADER_BYTES;
  const uint8_t *end = body + h.body_bytes;
  if (h.rows == 0) {
    if (h.body_bytes != 0)
      return err(report, REPORT_REFUSED, "live feed: a ROWS message with no "
                 "rows and a body of %lld bytes", (long long)h.body_bytes);
    return REPORT_OK;
  }
  if (h.row < 0)
    return err(report, REPORT_REFUSED, "live feed: a ROWS message of %lld "
               "rows at row %lld", (long long)h.rows, (long long)h.row);
  /* the body is these leaves' rows, to the byte, before a row is taken */
  const uint8_t *p = body;
  FeedLeaf fl;
  int whole = 1;
  for (int32_t i = 0; whole && i < r->n_leaves; i++)
    whole = feed_leaf_get(&r->leaves[i], h.rows, &p, end, &fl);
  if (!whole || p != end)
    return err(report, REPORT_REFUSED, "live feed: a ROWS message whose body "
               "of %lld bytes is not %lld rows of this ring's %d leaves",
               (long long)h.body_bytes, (long long)h.rows, r->n_leaves);
  /* more rows than the ring holds: its newest rows */
  int64_t n = h.rows, skip = 0, pending = 0;
  if (n > r->capacity) {
    skip = n - r->capacity;
    n = r->capacity;
  }
  st = append_begin(r, h.row + skip, n, &pending, report);
  if (st != REPORT_OK) return st;
  p = body;
  for (int32_t i = 0; i < r->n_leaves; i++) {
    feed_leaf_get(&r->leaves[i], h.rows, &p, end, &fl);
    st = feed_leaf_take(r, &r->leaves[i], &fl, skip, n, pending, report);
    if (st != REPORT_OK) return st;
  }
  append_end(r, pending, n);
  atomic_store(&r->fed, 1);
  return REPORT_OK;
}
