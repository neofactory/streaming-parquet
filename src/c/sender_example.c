/* A C program that writes a stream and sends its rows: the whole use of
 * sp_sender.h. The tests run it (tests/c_sender/run_tests.py).
 *
 *   sender_example_bin ARCHIVE NAME ROWS HOLD_SECONDS [READERS]
 *
 * It makes the stream NAME with the columns n (int64), x (float64) and
 * s (text), with its ticket in the directory ARCHIVE. It says
 * "READY run <run> feed port <port>", waits until READERS readers are
 * connected (when given), writes ROWS rows (row i: n = i, x = i / 2,
 * s = "row-<i>"), 100 in a commit and 5,000 a second, says
 * "WROTE <last n>", holds HOLD_SECONDS and closes the stream.
 */
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "sp_sender.h"

static void pause_seconds(double seconds) {
  struct timespec t = {(time_t)seconds, (long)((seconds - (time_t)seconds) * 1e9)};
  nanosleep(&t, NULL);
}

static void release(struct ArrowSchema *s) { s->release = NULL; }

static struct ArrowSchema field(const char *format, const char *name,
                                int64_t n_children, struct ArrowSchema **children) {
  struct ArrowSchema s;
  memset(&s, 0, sizeof s);
  s.format = format;
  s.name = name;
  s.n_children = n_children;
  s.children = children;
  s.release = release;
  return s;
}

#define OK(call) do { \
    if ((call) != REPORT_OK) { \
      fprintf(stderr, "%s: %s\n", #call, report.error); \
      return 1; \
    } \
  } while (0)

int main(int argc, char **argv) {
  if (argc < 5) {
    fprintf(stderr, "usage: %s ARCHIVE NAME ROWS HOLD_SECONDS [READERS]\n", argv[0]);
    return 2;
  }
  const char *archive = argv[1], *name = argv[2];
  long long rows = atoll(argv[3]);
  double hold = atof(argv[4]);
  int readers = argc > 5 ? atoi(argv[5]) : 0;
  Report report;

  /* the schema: a struct whose children are the columns */
  struct ArrowSchema n = field("l", "n", 0, NULL);
  struct ArrowSchema x = field("g", "x", 0, NULL);
  struct ArrowSchema s = field("u", "s", 0, NULL);
  struct ArrowSchema *columns[] = {&n, &x, &s};
  struct ArrowSchema schema = field("+s", "", 3, columns);

  SpSender *sender = NULL;
  OK(sp_sender_open(name, &schema, 2 * rows > 1000 ? 2 * rows : 1000, NULL,
                    archive, &sender, &report));
  ArRing *ring = sp_sender_ring(sender);
  int32_t n_leaf = ar_leaf_index(ring, "n"), x_leaf = ar_leaf_index(ring, "x"),
          s_leaf = ar_leaf_index(ring, "s");
  printf("READY run %s feed port %d\n", sp_sender_run(sender), sp_sender_port(sender));
  fflush(stdout);

  for (int waited = 0; sp_sender_readers(sender) < readers && waited < 3000; waited++)
    pause_seconds(0.01);
  if (readers > 0) pause_seconds(0.3);     /* each reader's feed is open */

  for (long long i = 0; i < rows;) {
    for (int k = 0; k < 100 && i < rows; k++, i++) {
      char text[32];
      int len = snprintf(text, sizeof text, "row-%lld", i);
      OK(ar_row_begin(ring, NULL, &report));
      OK(ar_set_i64(ring, n_leaf, i, &report));
      OK(ar_set_f64(ring, x_leaf, (double)i * 0.5, &report));
      OK(ar_set_bytes(ring, s_leaf, text, len, &report));
    }
    OK(sp_sender_commit(sender, NULL, &report));
    pause_seconds(0.02);
  }
  printf("WROTE %lld\n", rows - 1);
  fflush(stdout);
  pause_seconds(hold);
  sp_sender_close(sender);
  return 0;
}
