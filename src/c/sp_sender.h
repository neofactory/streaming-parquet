/* sp_sender: a C program writes a stream and sends its rows.
 *
 * This is a host, as the Go package and the Python package are: it does
 * the I/O that the cores (src/core) do not do. It is the smallest one.
 * A sender
 *
 *   - has the stream's ring (arrow_ring.h): the program writes rows
 *     with ar_row_begin and the ar_set_ calls, and commits them with
 *     sp_sender_commit;
 *   - serves the stream's live feed (arrow_ring.h, THE LIVE FEED) on a
 *     TCP port: a thread for each reader that is connected;
 *   - holds the stream's writer lock and writes the stream's ticket
 *     (sp.h, THE TICKET and THE OWNERSHIP DECISION) in an archive that
 *     is a directory, once a beat.
 *
 * A sender writes no Parquet file, has no catalog, no views, and reads
 * no stream. A second process does that work: it connects to the
 * stream with an output archive (Go: ConnectOptions.OutputArchive,
 * Python: connect(output_archive=)), and is the stream's writer there,
 * with the files, the catalog and a live feed of its own. That archive
 * can be a bucket.
 *
 * The program's thread, in a row and its commit, makes no system call
 * while no reader's thread sleeps, takes no lock of this library, and
 * allocates nothing. ar_row_begin takes the ring's pin lock for a
 * moment (arrow_ring.h). A commit that finds a reader's thread asleep
 * writes one byte to a pipe to wake it.
 *
 * Threads: one thread writes the ring (ar_row_begin to
 * sp_sender_commit). sp_sender_close is called when that thread has
 * stopped. The library's own threads write its log lines to stderr.
 *
 * Build: sp_sender.c with src/core/arrow_ring.c, sp.c and pqc.c, and
 * the pthread and math libraries (the Makefile here).
 */
#ifndef SP_SENDER_H
#define SP_SENDER_H

#include <stdint.h>

#include "arrow_ring.h"
#include "report.h"

#ifdef __cplusplus
extern "C" {
#endif

/* The longest gap between two writes of the ticket, as in the other
 * hosts. */
#define SP_SENDER_BEAT_SECONDS 60.0

typedef struct SpSender SpSender;

/* Make a stream that this process writes and sends.
 *
 *   name     the stream's name, "plant/line-1/press"
 *   schema   its columns, as ar_ring_new takes them; it is released
 *   rows     the rows the ring holds
 *   ring     the ring's options, NULL for the defaults
 *   archive  a directory. The ticket is <archive>/tickets/<name>.json,
 *            and the writer lock is under <archive>/streams/<name>/.
 *            A reader on another machine finds the stream when it can
 *            read that directory, or by a direct ticket (the address
 *            and sp_sender_port).
 *
 * REPORT_REFUSED when another process writes the stream: the report's
 * error names it. The live feed listens on a free port of every
 * interface, and the ticket names this machine's address. When the
 * call returns, the ticket is written. */
int sp_sender_open(const char *name, const struct ArrowSchema *schema,
                   int64_t rows, const ArRingOptions *ring,
                   const char *archive, SpSender **out, Report *report);

/* The stream's ring: for ar_row_begin, the ar_set_ calls and
 * ar_leaf_index. Do not call ar_commit or ar_ring_free on it. */
ArRing *sp_sender_ring(SpSender *sender);

/* Commit the rows begun since the last commit (ar_commit), and wake the
 * threads of the readers. *rows, when not NULL: the count of rows
 * committed. */
int sp_sender_commit(SpSender *sender, int64_t *rows, Report *report);

/* The port of the live feed, and the run: the stream's start time, as
 * the ticket has them. */
int sp_sender_port(const SpSender *sender);
const char *sp_sender_run(const SpSender *sender);

/* The count of readers connected now. */
int sp_sender_readers(const SpSender *sender);

/* End the stream: the ticket is deleted, each reader is sent the rows
 * committed up to now (a reader that does not take a message in
 * AR_FEED_SEND_SECONDS is left), the lock is released, the ring is
 * freed. */
void sp_sender_close(SpSender *sender);

#ifdef __cplusplus
}
#endif
#endif
