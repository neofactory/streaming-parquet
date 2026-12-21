/* sp_sender: a C program writes a stream and sends its rows (sp_sender.h).
 *
 * The messages of the live feed, the ticket's text, the lock record and
 * the ownership decision are the cores' (src/core). This file does the
 * I/O: the sockets, the threads, the lock file and the ticket file.
 * The Go package does the same work in streaming/feedserver.go,
 * owner.go and tickets.go, and the Python package in _feed_server.py,
 * _owner.py and _tickets.py.
 */
#if defined(__linux__)
#define _GNU_SOURCE
#elif defined(__APPLE__)
#define _DARWIN_C_SOURCE
#endif

#include "sp_sender.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "pqc.h"
#include "sp.h"

/* the most bytes of a REQUEST's body: a name and column names */
#define REQUEST_MOST (1 << 20)

enum { CONN_FREE = 0, CONN_RUNNING = 1, CONN_DONE = 2 };

/* One reader's connection and its thread. A Conn is made when the
 * sender has no free one, and stays until the sender closes: the
 * program's thread walks the list in a commit with no lock. */
typedef struct Conn {
  _Atomic(struct Conn *) next;
  struct SpSender *sender;
  pthread_t thread;
  atomic_int state;      /* CONN_ */
  atomic_int waiting;    /* 1: its thread sleeps, and a commit wakes it */
  int wake[2];           /* a pipe: a byte in it ends the thread's sleep */
  int fd;                /* its socket; closed by the thread that joins */
  char peer[64];         /* the reader's address, for the log */
} Conn;

struct SpSender {
  char *name, *archive, *ticket_path;
  char host[64], run[32];
  ArRing *ring;
  int listen_fd, port, lock_fd;
  atomic_llong revision;       /* of the ticket: the readers are told */
  atomic_int stopping;         /* the server's thread ends */
  atomic_int closing;          /* each reader's thread sends what is committed, and ends */
  _Atomic(Conn *) conns;
  pthread_t server;            /* takes connections; writes the ticket each beat */
  int server_wake[2];
  int server_started;
};

static const ReportClock SYSTEM_CLOCK = {0, 0, 0};
static double mono(void) { return report_mono(&SYSTEM_CLOCK); }
static double wall(void) { return report_wall(&SYSTEM_CLOCK); }

/* A line of the library's threads, on stderr. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((format(printf, 2, 3)))
#endif
static void say(const SpSender *s, const char *fmt, ...) {
  char text[1200];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(text, sizeof text, fmt, ap);
  va_end(ap);
  fprintf(stderr, "sp_sender [%s] %s\n", s->name, text);
}

/* The lines a core put in a report, on stderr. */
static void say_lines(const SpSender *s, const Report *r) {
  for (int32_t i = 0; i < r->lines; i++) say(s, "%s", r->line[i].text);
}

static void nonblocking(int fd) {
  fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
}

static void wake(int fd) {
  char one = 1;
  ssize_t n = write(fd, &one, 1);    /* a full pipe has a byte in it already */
  (void)n;
}

static void drain(int fd) {
  char bytes[64];
  while (read(fd, bytes, sizeof bytes) > 0) {}
}

/* Wake each reader's thread that sleeps. The program's thread calls
 * this in a commit: atomic reads, and a write for a thread that sleeps. */
static void wake_readers(SpSender *s) {
  for (Conn *c = atomic_load(&s->conns); c; c = atomic_load(&c->next))
    if (atomic_exchange(&c->waiting, 0)) wake(c->wake[1]);
}

/* ---- the directory archive: paths, the ticket file ---------------------- */

/* mkdir -p of the directory a file is in. 0, or -1 with errno. */
static int make_parents(const char *path) {
  char *p = strdup(path);
  if (!p) { errno = ENOMEM; return -1; }
  for (char *at = p + 1; *at; at++) {
    if (*at != '/') continue;
    *at = 0;
    if (mkdir(p, 0755) != 0 && errno != EEXIST) { free(p); return -1; }
    *at = '/';
  }
  free(p);
  return 0;
}

static char *join3(const char *a, const char *b, const char *c) {
  size_t n = strlen(a) + strlen(b) + strlen(c) + 1;
  char *out = malloc(n);
  if (out) snprintf(out, n, "%s%s%s", a, b, c);
  return out;
}

/* The whole of a small file in *out (free it); 0, 1 for no such file,
 * -1 with errno. */
static int read_file(const char *path, char **out, size_t *len) {
  FILE *f = fopen(path, "rb");
  if (!f) return errno == ENOENT ? 1 : -1;
  size_t cap = 4096, n = 0, got;
  char *b = malloc(cap);
  while (b && (got = fread(b + n, 1, cap - n, f)) > 0) {
    n += got;
    if (n == cap) {
      char *grown = realloc(b, cap *= 2);
      if (!grown) { free(b); b = NULL; }
      else b = grown;
    }
  }
  int failed = !b || ferror(f);
  fclose(f);
  if (failed) { free(b); errno = b ? EIO : ENOMEM; return -1; }
  *out = b;
  *len = n;
  return 0;
}

/* The ticket, written to a file beside it and renamed over it: a reader
 * finds the old one or the new one, whole. */
static int write_ticket(SpSender *s) {
  Report rep;
  SpTicket *t = NULL;
  char *text = NULL;
  size_t len = 0;
  long long revision = atomic_load(&s->revision) + 1;
  int st = sp_ticket_new(&t, &rep);
  if (st == REPORT_OK) st = sp_ticket_set_text(t, SP_T_NAME, s->name, &rep);
  if (st == REPORT_OK) st = sp_ticket_set_text(t, SP_T_HOST, s->host, &rep);
  if (st == REPORT_OK) st = sp_ticket_set_integer(t, SP_T_FEED_PORT, s->port, &rep);
  if (st == REPORT_OK) st = sp_ticket_set_text(t, SP_T_RUN, s->run, &rep);
  if (st == REPORT_OK)
    st = sp_ticket_set_number(t, SP_T_BEAT_SECONDS, SP_SENDER_BEAT_SECONDS, &rep);
  if (st == REPORT_OK)
    st = sp_ticket_set_number(t, SP_T_STALE_AFTER,
                              pqc_dead_after(SP_SENDER_BEAT_SECONDS), &rep);
  if (st == REPORT_OK) st = sp_ticket_set_integer(t, SP_T_REVISION, revision, &rep);
  if (st == REPORT_OK) st = sp_ticket_set_number(t, SP_T_TS, wall(), &rep);
  if (st == REPORT_OK) st = sp_ticket_write(t, &text, &len, &rep);
  sp_ticket_free(t);
  if (st != REPORT_OK) {
    say(s, "ticket: %s", rep.error);
    return -1;
  }
  char *tmp = join3(s->ticket_path, ".tmp", "");
  int ok = 0;
  if (tmp && make_parents(s->ticket_path) == 0) {
    FILE *f = fopen(tmp, "wb");
    if (f) {
      ok = fwrite(text, 1, len, f) == len;
      ok = (fclose(f) == 0) && ok;
      ok = ok && rename(tmp, s->ticket_path) == 0;
    }
  }
  if (!ok)
    say(s, "the ticket %s was not written: %s", s->ticket_path, strerror(errno));
  free(tmp);
  sp_free(text);
  /* after the write: a reader told of a revision finds it in the archive */
  atomic_store(&s->revision, revision);
  wake_readers(s);
  return ok ? 0 : -1;
}

/* ---- sockets -------------------------------------------------------------- */

/* The address other machines reach this one at: the source address of
 * a route to the internet, as the other hosts find it; the loopback
 * address when there is none. */
static void local_address(char *out, size_t n) {
  snprintf(out, n, "127.0.0.1");
  int fd = socket(AF_INET, SOCK_DGRAM, 0);
  if (fd < 0) return;
  struct sockaddr_in to, own;
  memset(&to, 0, sizeof to);
  to.sin_family = AF_INET;
  to.sin_port = htons(80);
  inet_pton(AF_INET, "8.8.8.8", &to.sin_addr);
  socklen_t len = sizeof own;
  if (connect(fd, (struct sockaddr *)&to, sizeof to) == 0 &&
      getsockname(fd, (struct sockaddr *)&own, &len) == 0)
    inet_ntop(AF_INET, &own.sin_addr, out, (socklen_t)n);
  close(fd);
}

/* Wait until the socket is ready (POLLIN or POLLOUT) or `deadline`
 * (monotonic) and, with until_close, until the stream closes. 1 ready,
 * 0 late (errno ETIMEDOUT) or closed (errno 0), -1 a fault. */
static int ready(Conn *c, short what, double deadline, int until_close) {
  for (;;) {
    double left = deadline - mono();
    if (left <= 0) { errno = ETIMEDOUT; return 0; }
    struct pollfd p[2] = {{c->fd, what, 0}, {c->wake[0], POLLIN, 0}};
    int n = poll(p, 2, (int)(left * 1000) + 1);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) return -1;
    if (p[1].revents) drain(c->wake[0]);
    if (p[0].revents) return 1;
    if (until_close && atomic_load(&c->sender->closing)) { errno = 0; return 0; }
  }
}

/* Read n bytes; a connection that gives no byte for AR_FEED_LOST_SECONDS
 * is a fault. 0, or -1 with *why. */
static int take(Conn *c, void *out, int64_t n, const char **why) {
  uint8_t *p = out;
  while (n > 0) {
    ssize_t got = recv(c->fd, p, (size_t)n, 0);
    if (got > 0) { p += got; n -= got; continue; }
    if (got == 0) { *why = "the reader closed the connection"; return -1; }
    if (errno == EINTR) continue;
    if (errno != EAGAIN && errno != EWOULDBLOCK) { *why = strerror(errno); return -1; }
    int r = ready(c, POLLIN, mono() + AR_FEED_LOST_SECONDS, 1);
    if (r == 1) continue;
    *why = r < 0 ? strerror(errno) : errno == ETIMEDOUT
        ? "no byte from the reader in time" : "the stream closes";
    return -1;
  }
  return 0;
}

/* Write a message; a reader that does not take it in AR_FEED_SEND_SECONDS
 * is a fault. The close of the stream does not end the write: a reader
 * gets the rows committed before the close. 0, or -1 with *why. */
static int give(Conn *c, const void *msg, int64_t n, const char **why) {
  const uint8_t *p = msg;
  double deadline = mono() + AR_FEED_SEND_SECONDS;
#ifdef MSG_NOSIGNAL
  int flags = MSG_NOSIGNAL;
#else
  int flags = 0;                       /* SO_NOSIGPIPE is set on the socket */
#endif
  while (n > 0) {
    ssize_t put = send(c->fd, p, (size_t)n, flags);
    if (put > 0) { p += put; n -= put; continue; }
    if (put < 0 && errno == EINTR) continue;
    if (put < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
      *why = strerror(errno);
      return -1;
    }
    int r = ready(c, POLLOUT, deadline, 0);
    if (r == 1) continue;
    *why = r < 0 ? strerror(errno) : "the reader did not take a message in time";
    return -1;
  }
  return 0;
}

/* The reader is refused: an ERROR message with the reason, and a line. */
static void refuse(Conn *c, const char *text) {
  Report rep;
  void *msg = NULL;
  int64_t len = 0;
  const char *why = NULL;
  say(c->sender, "live feed: the reader at %s is refused: %s", c->peer, text);
  if (ar_feed_error(text, &msg, &len, &rep) == REPORT_OK) {
    give(c, msg, len, &why);
    ar_feed_free(msg);
  }
}

/* ---- one reader's thread ---------------------------------------------- */

/* The rows, until the connection fails or the stream closes. told: the
 * ticket revision the reader has. In the loop: no lock of this file, no
 * allocation. */
static void send_rows(Conn *c, ArFeed *feed, int64_t told, const char **why) {
  SpSender *s = c->sender;
  Report rep;
  double sent = mono();
  for (;;) {
    int64_t revision = atomic_load(&s->revision);
    const void *msg = NULL;
    int64_t len = 0, rows = 0;
    if (ar_feed_next(feed, revision, &msg, &len, &rows, &rep) != REPORT_OK) {
      say(s, "live feed: the reader at %s: %s", c->peer, rep.error);
      return;
    }
    double now = mono();
    if (rows > 0 || revision != told || now - sent >= AR_FEED_QUIET_SECONDS) {
      /* With no row the message has the revision alone: the ticket
       * changed, or nothing was sent for the quiet time and the reader
       * is told that the writer is there. */
      if (give(c, msg, len, why) != 0) return;
      sent = now;
      told = revision;
      if (rows > 0) continue;          /* rows committed during the write go now */
    }
    if (atomic_load(&s->closing)) return;   /* every committed row is sent */
    /* Sleep until a commit, the quiet time, or the close. A commit
     * between the look above and the mark below wakes nobody, so the
     * rows are looked for again after the mark. */
    atomic_store(&c->waiting, 1);
    if (ar_newest_seq(s->ring) >= ar_feed_next_row(feed) ||
        atomic_load(&s->revision) != told || atomic_load(&s->closing)) {
      atomic_store(&c->waiting, 0);
      continue;
    }
    double left = AR_FEED_QUIET_SECONDS - (mono() - sent);
    struct pollfd p = {c->wake[0], POLLIN, 0};
    if (left > 0) poll(&p, 1, (int)(left * 1000) + 1);
    atomic_store(&c->waiting, 0);
    drain(c->wake[0]);
  }
}

static void *reader_thread(void *arg) {
  Conn *c = arg;
  SpSender *s = c->sender;
  Report rep;
  const char *why = NULL;
  uint8_t head[AR_FEED_HEADER_BYTES];
  uint8_t *msg = NULL;
  ArFeedRequest *q = NULL;
  ArFeed *feed = NULL;
  ArFeedHeader h;
  char text[REPORT_ERROR_TEXT + 256];

  if (take(c, head, sizeof head, &why) != 0) {
    /* not a reader of the live feed, or one that went at once */
    if (!atomic_load(&s->closing))
      say(s, "live feed: no request from %s: %s", c->peer, why);
    goto done;
  }
  if (ar_feed_header(head, &h, &rep) != REPORT_OK) {
    refuse(c, rep.error);
    goto done;
  }
  if (h.body_bytes < 0 || h.body_bytes > REQUEST_MOST) {
    snprintf(text, sizeof text, "live feed: a request with a body of %lld bytes "
             "where at most %d belong", (long long)h.body_bytes, REQUEST_MOST);
    refuse(c, text);
    goto done;
  }
  msg = malloc((size_t)(sizeof head + h.body_bytes));
  if (!msg) { refuse(c, "live feed: no memory for the request"); goto done; }
  memcpy(msg, head, sizeof head);
  if (take(c, msg + sizeof head, h.body_bytes, &why) != 0) {
    if (!atomic_load(&s->closing))
      say(s, "live feed: no request from %s: %s", c->peer, why);
    goto done;
  }
  why = NULL;
  if (ar_feed_request_read(msg, (int64_t)sizeof head + h.body_bytes, &q, &rep)
      != REPORT_OK) {
    refuse(c, rep.error);
    goto done;
  }
  if (strcmp(ar_feed_request_name(q), s->name) != 0) {
    snprintf(text, sizeof text, "the process at port %d writes no published "
             "stream named %s", s->port, ar_feed_request_name(q));
    refuse(c, text);
    goto done;
  }
  if (ar_feed_open(s->ring, q, 0, &feed, &rep) != REPORT_OK) {
    snprintf(text, sizeof text, "stream %s: %s", s->name, rep.error);
    refuse(c, text);
    goto done;
  }
  int64_t revision = atomic_load(&s->revision);
  const void *hello = NULL;
  int64_t hello_len = 0;
  if (ar_feed_hello(feed, revision, &hello, &hello_len, &rep) != REPORT_OK) {
    snprintf(text, sizeof text, "stream %s: %s", s->name, rep.error);
    refuse(c, text);
    goto done;
  }
  if (give(c, hello, hello_len, &why) == 0) send_rows(c, feed, revision, &why);
  if (why && !atomic_load(&s->closing))
    say(s, "live feed: the reader at %s is gone: %s", c->peer, why);

done:
  ar_feed_close(feed);
  ar_feed_request_free(q);
  free(msg);
  shutdown(c->fd, SHUT_RDWR);          /* the thread that joins closes it */
  atomic_store(&c->state, CONN_DONE);
  wake(s->server_wake[1]);             /* the server's thread joins this one */
  return NULL;
}

/* ---- the server's thread: connections, and the ticket each beat --------- */

/* Join the threads that ended; their Conns are free again. */
static void join_done(SpSender *s) {
  for (Conn *c = atomic_load(&s->conns); c; c = atomic_load(&c->next)) {
    if (atomic_load(&c->state) != CONN_DONE) continue;
    pthread_join(c->thread, NULL);
    close(c->fd);
    c->fd = -1;
    atomic_store(&c->state, CONN_FREE);
  }
}

static void take_connection(SpSender *s) {
  struct sockaddr_in from;
  socklen_t len = sizeof from;
  int fd = accept(s->listen_fd, (struct sockaddr *)&from, &len);
  if (fd < 0) return;
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
  nonblocking(fd);
  Conn *c = atomic_load(&s->conns);
  while (c && atomic_load(&c->state) != CONN_FREE) c = atomic_load(&c->next);
  if (!c) {
    c = calloc(1, sizeof *c);
    if (!c || pipe(c->wake) != 0) {
      say(s, "live feed: a connection is not taken: %s", strerror(errno));
      free(c);
      close(fd);
      return;
    }
    nonblocking(c->wake[0]);
    nonblocking(c->wake[1]);
    c->sender = s;
    c->fd = -1;
    atomic_store(&c->next, atomic_load(&s->conns));
    atomic_store(&s->conns, c);        /* a commit finds it from here on */
  }
  char address[INET_ADDRSTRLEN] = "?";
  inet_ntop(AF_INET, &from.sin_addr, address, sizeof address);
  snprintf(c->peer, sizeof c->peer, "%s:%d", address, ntohs(from.sin_port));
  c->fd = fd;
  drain(c->wake[0]);
  atomic_store(&c->waiting, 0);
  atomic_store(&c->state, CONN_RUNNING);
  if (pthread_create(&c->thread, NULL, reader_thread, c) != 0) {
    say(s, "live feed: no thread for the reader at %s: %s", c->peer, strerror(errno));
    close(fd);
    c->fd = -1;
    atomic_store(&c->state, CONN_FREE);
  }
}

static void *server_thread(void *arg) {
  SpSender *s = arg;
  double beat = mono() + SP_SENDER_BEAT_SECONDS;
  while (!atomic_load(&s->stopping)) {
    double left = beat - mono();
    struct pollfd p[2] = {{s->listen_fd, POLLIN, 0}, {s->server_wake[0], POLLIN, 0}};
    int n = poll(p, 2, left > 0 ? (int)(left * 1000) + 1 : 0);
    if (n < 0 && errno != EINTR) {
      say(s, "live feed: the wait for a connection failed: %s", strerror(errno));
      break;
    }
    if (n > 0 && p[1].revents) drain(s->server_wake[0]);
    join_done(s);
    if (atomic_load(&s->stopping)) break;
    if (n > 0 && p[0].revents) take_connection(s);
    if (mono() >= beat) {
      write_ticket(s);
      beat += SP_SENDER_BEAT_SECONDS;
    }
  }
  return NULL;
}

/* ---- the calls ------------------------------------------------------------ */

static void sender_free(SpSender *s) {
  if (!s) return;
  for (Conn *c = atomic_load(&s->conns); c;) {
    Conn *next = atomic_load(&c->next);
    close(c->wake[0]);
    close(c->wake[1]);
    free(c);
    c = next;
  }
  if (s->listen_fd >= 0) close(s->listen_fd);
  if (s->lock_fd >= 0) close(s->lock_fd);     /* closing it drops the lock */
  if (s->server_wake[0] >= 0) close(s->server_wake[0]);
  if (s->server_wake[1] >= 0) close(s->server_wake[1]);
  ar_ring_free(s->ring);
  free(s->name);
  free(s->archive);
  free(s->ticket_path);
  free(s);
}

/* One writer per stream (sp.h, THE OWNERSHIP DECISION): the lock file,
 * and then the ticket that the archive has. */
static int claim(SpSender *s, const char *who, Report *report) {
  Report rep;
  char *lock_path = join3(s->archive, "/streams/", s->name);
  char *path = lock_path ? join3(lock_path, "/writer.lock", "") : NULL;
  free(lock_path);
  if (!path) return report_fail(report, REPORT_NO_MEMORY, "%s: the lock file's path", who);
  int st = REPORT_OK;
  if (make_parents(path) != 0) {
    st = report_fail(report, REPORT_REFUSED, "%s: the lock file's directory: %s",
                     who, strerror(errno));
  } else if ((s->lock_fd = open(path, O_RDWR | O_CREAT, 0644)) < 0) {
    st = report_fail(report, REPORT_REFUSED, "%s: the lock file %s: %s", who,
                     path, strerror(errno));
  } else if (flock(s->lock_fd, LOCK_EX | LOCK_NB) != 0) {
    if (errno == EWOULDBLOCK) {
      char holder[4096];
      ssize_t n = pread(s->lock_fd, holder, sizeof holder, 0);
      st = sp_lock_refusal(who, path, holder, n > 0 ? (size_t)n : 0, report);
    } else {
      st = report_fail(report, REPORT_REFUSED, "%s: the lock on %s: %s", who,
                       path, strerror(errno));
    }
    close(s->lock_fd);
    s->lock_fd = -1;
  }
  free(path);
  if (st != REPORT_OK) return st;

  char *record = NULL;
  size_t len = 0;
  st = sp_lock_record((int64_t)getpid(), s->host, s->port, s->run, &record,
                      &len, report);
  if (st != REPORT_OK) return st;
  if (ftruncate(s->lock_fd, 0) != 0 ||
      pwrite(s->lock_fd, record, len, 0) != (ssize_t)len)
    say(s, "the lock record was not written: %s", strerror(errno));
  sp_free(record);

  /* another server: the ticket that the archive has */
  char *text = NULL;
  size_t text_len = 0;
  SpTicket *ticket = NULL;
  int found = read_file(s->ticket_path, &text, &text_len);
  if (found == 0 && sp_ticket_read(text, text_len, &ticket, &rep) != REPORT_OK)
    found = -2;
  if (found < 0) {
    /* a ticket that cannot be read never delays the stream: this
     * server's lock still holds */
    Report line;
    report_begin(&line);
    sp_ownership_unread(s->name, s->archive,
                        found == -2 ? rep.error : strerror(errno), &line);
    say_lines(s, &line);
  } else {
    int decision = SP_OWN;
    st = sp_ownership(who, s->name, s->archive, ticket, s->host,
                      pqc_dead_after(0), &decision, &rep);
    if (st != REPORT_OK) report_fail(report, st, "%s", rep.error);
    else if (decision == SP_TAKE_OVER) say_lines(s, &rep);   /* from a writer that died */
  }
  sp_ticket_free(ticket);
  free(text);
  return st;
}

int sp_sender_open(const char *name, const struct ArrowSchema *schema,
                   int64_t rows, const ArRingOptions *ring,
                   const char *archive, SpSender **out, Report *report) {
  report_begin(report);
  if (out == NULL)
    return report_fail(report, REPORT_INVALID, "sp_sender_open: a NULL argument");
  *out = NULL;
  if (name == NULL || name[0] == 0 || schema == NULL || archive == NULL)
    return report_fail(report, REPORT_INVALID, "sp_sender_open: no name, no "
                       "schema or no archive");
  char who[300];
  snprintf(who, sizeof who, "sp_sender_open(\"%s\")", name);
  if (strncmp(archive, "file://", 7) == 0) archive += 7;
  if (strstr(archive, "://") != NULL || archive[0] == 0)
    return report_fail(report, REPORT_INVALID, "%s: the archive %s is not a "
                       "directory. A sender writes its ticket in a directory; "
                       "a process that connects to the stream with an output "
                       "archive publishes it in a bucket", who, archive);
  SpSender *s = calloc(1, sizeof *s);
  if (!s) return report_fail(report, REPORT_NO_MEMORY, "%s", who);
  s->listen_fd = s->lock_fd = s->server_wake[0] = s->server_wake[1] = -1;
  s->name = strdup(name);
  s->archive = strdup(archive);
  size_t end = s->archive ? strlen(s->archive) : 0;
  while (end > 1 && s->archive[end - 1] == '/') s->archive[--end] = 0;
  char *tickets = s->archive ? join3(s->archive, "/tickets/", name) : NULL;
  s->ticket_path = tickets ? join3(tickets, ".json", "") : NULL;
  free(tickets);
  if (!s->name || !s->archive || !s->ticket_path) {
    sender_free(s);
    return report_fail(report, REPORT_NO_MEMORY, "%s", who);
  }

  /* the run: the start time, UTC, to the microsecond */
  struct timespec now;
  clock_gettime(CLOCK_REALTIME, &now);
  struct tm utc;
  gmtime_r(&now.tv_sec, &utc);
  char second[24];
  strftime(second, sizeof second, "%Y-%m-%dT%H:%M:%S", &utc);
  snprintf(s->run, sizeof s->run, "%s.%06ldZ", second, (long)(now.tv_nsec / 1000));
  local_address(s->host, sizeof s->host);

  int st = ar_ring_new(schema, rows, ring, &s->ring, report);
  if (st != REPORT_OK) { sender_free(s); return st; }

  /* the live feed's socket: a free port of every interface */
  struct sockaddr_in at;
  socklen_t len = sizeof at;
  memset(&at, 0, sizeof at);
  at.sin_family = AF_INET;
  at.sin_addr.s_addr = htonl(INADDR_ANY);
  s->listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (s->listen_fd < 0 ||
      bind(s->listen_fd, (struct sockaddr *)&at, sizeof at) != 0 ||
      listen(s->listen_fd, 64) != 0 ||
      getsockname(s->listen_fd, (struct sockaddr *)&at, &len) != 0 ||
      pipe(s->server_wake) != 0) {
    st = report_fail(report, REPORT_REFUSED, "%s: the live feed's socket: %s",
                     who, strerror(errno));
    sender_free(s);
    return st;
  }
  s->port = ntohs(at.sin_port);
  nonblocking(s->listen_fd);
  nonblocking(s->server_wake[0]);
  nonblocking(s->server_wake[1]);

  st = claim(s, who, report);
  if (st != REPORT_OK) { sender_free(s); return st; }
  if (write_ticket(s) != 0) {
    st = report_fail(report, REPORT_REFUSED, "%s: the ticket %s was not "
                     "written: %s", who, s->ticket_path, strerror(errno));
    sender_free(s);
    return st;
  }
  if (pthread_create(&s->server, NULL, server_thread, s) != 0) {
    st = report_fail(report, REPORT_REFUSED, "%s: the live feed's thread: %s",
                     who, strerror(errno));
    remove(s->ticket_path);
    sender_free(s);
    return st;
  }
  s->server_started = 1;
  *out = s;
  return REPORT_OK;
}

ArRing *sp_sender_ring(SpSender *s) { return s ? s->ring : NULL; }

int sp_sender_commit(SpSender *s, int64_t *rows, Report *report) {
  if (s == NULL) {
    report_begin(report);
    return report_fail(report, REPORT_INVALID, "sp_sender_commit: no sender");
  }
  int st = ar_commit(s->ring, rows, report);
  if (st == REPORT_OK) wake_readers(s);
  return st;
}

int sp_sender_port(const SpSender *s) { return s ? s->port : 0; }
const char *sp_sender_run(const SpSender *s) { return s ? s->run : ""; }

int sp_sender_readers(const SpSender *s) {
  int n = 0;
  if (s == NULL) return 0;
  for (Conn *c = atomic_load(&s->conns); c; c = atomic_load(&c->next))
    if (atomic_load(&c->state) == CONN_RUNNING) n++;
  return n;
}

void sp_sender_close(SpSender *s) {
  if (s == NULL) return;
  /* the server's thread first: from here on no connection is taken and
   * no ticket is written */
  atomic_store(&s->stopping, 1);
  if (s->server_started) {
    wake(s->server_wake[1]);
    pthread_join(s->server, NULL);
  }
  /* then no ticket: a reader whose connection ends finds no writer */
  if (remove(s->ticket_path) != 0 && errno != ENOENT)
    say(s, "the ticket %s was not deleted: %s", s->ticket_path, strerror(errno));
  /* each reader's thread sends the rows committed up to now, and ends */
  atomic_store(&s->closing, 1);
  for (Conn *c = atomic_load(&s->conns); c; c = atomic_load(&c->next)) {
    if (atomic_load(&c->state) == CONN_FREE) continue;
    wake(c->wake[1]);
    pthread_join(c->thread, NULL);
    close(c->fd);
    atomic_store(&c->state, CONN_FREE);
  }
  sender_free(s);
}
