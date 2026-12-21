/* arrow_ring.h — the arrow-ring C core. This header IS the spec.
 *
 * A recycling builder over column-major ring storage. Writers fill
 * mutable slots; commit freezes them; frozen regions are honest
 * zero-copy Arrow data, because pins prevent the writer from
 * recycling a region while anyone holds it.
 *
 * Boundary language: the Arrow C Data Interface. Schemas come in as
 * ArrowSchema; batches come in as ArrowArray; record sets go out as
 * ArrowArrayStream. No types are invented at this boundary, which is
 * what lets Python/Go/Rust/C++ bindings stay thin and lets DuckDB,
 * IPC and parquet writers consume the ring directly.
 *
 * Threading contract: ONE writer thread per ring (ar_row_*, ar_set_*,
 * ar_commit, ar_append_*). Any number of reader threads (ar_get_*,
 * ar_pin, record sets). Pins are internally synchronized.
 *
 * How a function reports is in report.h, the same for the three cores:
 * a function that can fail, or that can have a line for the host's
 * log, returns a status (a ReportStatus) and takes a Report as its last
 * parameter. A status that is not REPORT_OK leaves a detailed, loud
 * reason in the report's error. There are no silent fallbacks anywhere
 * in the core. The core writes nowhere, calls no function of the host,
 * and never waits: where the writer must wait (a pin holds the row it
 * needs) the call answers REPORT_BLOCKED and the host waits. It reads
 * the monotonic clock itself (a pin's age); ar_test_set_clock, at the
 * end of this file, is for tests.
 *
 * The statuses the ring gives:
 *   REPORT_INVALID       bad argument / misuse
 *   REPORT_UNSUPPORTED   schema field outside the type surface
 *   REPORT_STALE         seq recycled or not yet committed
 *   REPORT_BLOCKED       writer reached a pinned region (see ar_row_begin)
 *   REPORT_NOT_NULLABLE  null write to a non-nullable leaf
 *   REPORT_WIDTH         wrong byte/element count for fixed-width
 *   REPORT_OVERFLOW      chunk exceeds int32 offsets (use large_*)
 *   REPORT_REFUSED       a stream given to ar_append_stream failed
 *   REPORT_NO_MEMORY
 *
 * The lines the ring makes (warnings): an oversized value, and a jump
 * in the row numbers at ar_append_batch_at. Both are made on the
 * writer's thread: the host hands them to a thread that may do output.
 *
 * Ownership: the core allocates all storage itself (64-byte aligned).
 * ArrowSchema/ArrowArray/ArrowArrayStream ownership follows the Arrow C
 * Data Interface rules (release callbacks) exactly. An exported
 * ArrowArrayStream reports by that interface (get_last_error), not by a
 * Report: its consumer is an Arrow library.
 */

#ifndef ARROW_RING_H
#define ARROW_RING_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "report.h"

#ifdef __cplusplus
extern "C" {
#endif

#define AR_ABI_VERSION 1

/* Arrow C Data Interface structs (canonical definitions verbatim from
 * https://arrow.apache.org/docs/format/CDataInterface.html; the guards
 * let this header coexist with arrow/abi.h or nanoarrow.h). */
#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema {
  const char *format;
  const char *name;
  const char *metadata;
  int64_t flags;
  int64_t n_children;
  struct ArrowSchema **children;
  struct ArrowSchema *dictionary;
  void (*release)(struct ArrowSchema *);
  void *private_data;
};

struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void **buffers;
  struct ArrowArray **children;
  struct ArrowArray *dictionary;
  void (*release)(struct ArrowArray *);
  void *private_data;
};

#endif /* ARROW_C_DATA_INTERFACE */

#ifndef ARROW_C_STREAM_INTERFACE
#define ARROW_C_STREAM_INTERFACE

struct ArrowArrayStream {
  int (*get_schema)(struct ArrowArrayStream *, struct ArrowSchema *out);
  int (*get_next)(struct ArrowArrayStream *, struct ArrowArray *out);
  const char *(*get_last_error)(struct ArrowArrayStream *);
  void (*release)(struct ArrowArrayStream *);
  void *private_data;
};

#endif /* ARROW_C_STREAM_INTERFACE */

/* ---- handles ---------------------------------------------------------- */

typedef struct ArRing ArRing;           /* opaque */
typedef struct ArRecordSet ArRecordSet; /* opaque */

typedef struct ArRingOptions {
  int64_t segment_bytes;    /* var-width pool segment size; default 1<<20 */
} ArRingOptions;

/* ---- lifecycle -------------------------------------------------------- */

/* Create a ring for `schema` (a struct-typed ArrowSchema whose children
 * are the columns). capacity = rows; it is the total loss-free budget
 * for every consumer — size it 2x the working need. The schema is
 * deep-copied, with its metadata and each field's (the schema of a
 * live feed's HELLO has them; the schema of the rows a consumer gets
 * has none); the caller's ArrowSchema is released per C-interface
 * rules. opts may be NULL for defaults.
 *
 * Type surface (REPORT_UNSUPPORTED otherwise, naming the field):
 *   fixed-width  int8..64, uint8..64, float16/32/64, bool, timestamp,
 *                date32/64, time32/64, duration, decimal128/256,
 *                fixed_size_binary, fixed_size_list<fixed primitive>
 *   nested       struct (flattened to leaves; structs non-nullable,
 *                leaves may be nullable)
 *   var-width    utf8/large_utf8, binary/large_binary,
 *                list/large_list<fixed primitive>
 * Rejected: map, union, dictionary, run-end, interval, nested lists. */
int ar_ring_new(const struct ArrowSchema *schema, int64_t capacity,
                const ArRingOptions *opts, ArRing **out, Report *report);

void ar_ring_free(ArRing *ring);   /* outstanding record sets keep their
                                      buffers alive via refcount        */

/* ---- leaves ------------------------------------------------------------ */

/* Columns are addressed by leaf index, resolved once at startup from the
 * flattened dotted path ("tv", "servo.pos"). Bindings build their row
 * ergonomics (MutableRow / ReadRow descriptors) on top of these. */
int32_t ar_leaf_index(const ArRing *ring, const char *path); /* -1 = none */
int32_t ar_leaf_count(const ArRing *ring);
const char *ar_leaf_path(const ArRing *ring, int32_t leaf);

/* ---- write side (single writer thread) --------------------------------- */

/* Allocate the next slot ("the open row"). Allocating seq S uses the
 * slot of an older row again (seq S - capacity when the row numbers
 * have no jump): if a pin holds that row, the call answers
 * REPORT_BLOCKED, with the pin and its age named in the report's
 * error, and nothing has changed: the host waits and calls again (the
 * core does not wait). The look for a pin and the step that takes the
 * older row out of the readable window are one step for a pin in
 * another thread (ar_pin). Nullable leaves reset to null; var-width
 * leaves reset to empty. out_seq may be NULL. */
int ar_row_begin(ArRing *ring, int64_t *out_seq, Report *report);

/* Setters write the open row. Integer setters range-check against the
 * leaf's storage width (REPORT_WIDTH on overflow). Temporal leaves take
 * raw ticks via ar_set_i64. decimal128/256 and fixed_size_binary take
 * raw little-endian bytes of exactly the leaf width. fixed_size_list
 * takes one row of raw elements; list takes n_elems raw elements;
 * utf8/binary take bytes. ar_set_null is REPORT_NOT_NULLABLE on
 * non-nullable leaves. A var-width value larger than a pool segment is
 * taken, and the report has a warning line that says so. */
int ar_set_i64  (ArRing *ring, int32_t leaf, int64_t v, Report *report);
int ar_set_u64  (ArRing *ring, int32_t leaf, uint64_t v, Report *report);
int ar_set_f64  (ArRing *ring, int32_t leaf, double v, Report *report);
int ar_set_bool (ArRing *ring, int32_t leaf, bool v, Report *report);
int ar_set_bytes(ArRing *ring, int32_t leaf,
                 const void *data, int64_t nbytes, Report *report);
int ar_set_list (ArRing *ring, int32_t leaf,
                 const void *elems, int64_t n_elems, Report *report);
int ar_set_null (ArRing *ring, int32_t leaf, Report *report);

/* Freeze every allocated row (there may be several open via repeated
 * ar_row_begin). Cheap: a pointer advance plus the rate observation.
 * Frozen rows must never be written again. */
int ar_commit(ArRing *ring, int64_t *out_committed_count, Report *report);

/* ---- bulk ingest: Arrow streams in ------------------------------------- */

/* Append a whole batch (schema must match the ring's; REPORT_INVALID
 * otherwise). This is the memcpy path: per fixed-width leaf one or two
 * memcpys (ring wrap), per var-width leaf one data memcpy plus an O(n)
 * offset rebase, bitmaps memcpy when the landing slot is 8-aligned and
 * shift-copied when not. Auto-commits. THIS is how a received IPC
 * stream enters the ring. A row whose slot a pin holds: REPORT_BLOCKED,
 * and no row of the batch is taken. The rows whose slots the batch
 * uses leave the readable window (ar_oldest_seq) before the copy
 * begins, in one step with the look for a pin; the new rows are
 * readable when the copy is complete. */
int ar_append_batch(ArRing *ring, struct ArrowArray *batch, Report *report);

/* Append a batch AT an absolute sequence number -- the reader's
 * seq-alignment primitive. Each wire batch carries the origin seq of
 * its first row; appending at that seq keeps the subscriber ring on
 * the PUBLISHER's seq axis, so Parquet files (which record their
 * base seq) and the hot ring share one seam.
 *   first_seq == next expected  normal append
 *   first_seq  > next expected  a GAP (reconnect / upstream drop):
 *       jump forward loudly (a warning line in the report) -- counters
 *       advance, the readable floor rises to first_seq, pre-gap rows
 *       become REPORT_STALE. A pin taken before the jump still holds
 *       the slots of its rows: a batch that needs one of them is
 *       REPORT_BLOCKED until the pin is dropped.
 *       Requires no open (uncommitted) rows.
 *   first_seq  < next expected  REPORT_INVALID (seq regression)
 * first_seq == -1 means "next expected" (identical to
 * ar_append_batch). An empty fresh ring jump-starts at any seq. */
int ar_append_batch_at(ArRing *ring, struct ArrowArray *batch,
                       int64_t first_seq, Report *report);

/* Drain an ArrowArrayStream to exhaustion, batch by batch as
 * ar_append_batch. REPORT_REFUSED when the stream itself fails. */
int ar_append_stream(ArRing *ring, struct ArrowArrayStream *stream,
                     Report *report);

/* ---- wire frames: packed row-major packets in --------------------------- */

/* Precompiled scatter map from a packed wire frame (what PLCs/probes
 * send) to fixed-width leaves: leaf[i] takes size[i] bytes at byte
 * offset[i] of the frame. Built once at startup, applied per packet
 * with no per-field dispatch. */
typedef struct ArWireMap ArWireMap;
int  ar_wiremap_new(const ArRing *ring, const int32_t *leaves,
                    const int32_t *offsets, const int32_t *sizes,
                    int32_t n, ArWireMap **out, Report *report);
void ar_wiremap_free(ArWireMap *map);
/* Scatter one frame into the open row (ar_row_begin first). */
int ar_from_wire(ArRing *ring, const ArWireMap *map,
                 const void *frame, int64_t frame_len, Report *report);
/* Gather leaves of a committed row back into a frame (TX path). */
int ar_to_wire(const ArRing *ring, const ArWireMap *map, int64_t seq,
               void *frame, int64_t frame_len, Report *report);

/* ---- read side: single rows (hot path, no pin) -------------------------- */

/* Read one value of a committed row. REPORT_STALE outside the readable
 * window [ar_oldest_seq, ar_newest_seq]. is_null distinguishes null
 * from a real value on nullable leaves (may be NULL for non-nullable).
 * Getters mirror the setters: temporal = raw ticks, decimal/fsb = raw
 * bytes. ar_get_var returns a BORROWED pointer into ring/pool storage
 * (var-width leaves AND fixed_size_list / decimal / fixed_size_binary,
 * where n_elems = the leaf width): valid only until the slot can be
 * recycled — consume immediately (this is the ~100ns peek; take a
 * record set for anything held). */
int ar_get_i64 (const ArRing *ring, int64_t seq, int32_t leaf,
                int64_t *out, bool *is_null, Report *report);
int ar_get_u64 (const ArRing *ring, int64_t seq, int32_t leaf,
                uint64_t *out, bool *is_null, Report *report);
int ar_get_f64 (const ArRing *ring, int64_t seq, int32_t leaf,
                double *out, bool *is_null, Report *report);
int ar_get_bool(const ArRing *ring, int64_t seq, int32_t leaf,
                bool *out, bool *is_null, Report *report);
int ar_get_var (const ArRing *ring, int64_t seq, int32_t leaf,
                const void **data, int64_t *n_elems, bool *is_null,
                Report *report);

int64_t ar_oldest_seq(const ArRing *ring);
int64_t ar_newest_seq(const ArRing *ring);   /* -1 when empty */

/* Diagnostics (tests, debuggers, watchdogs — not for data access). */
uint64_t ar_leaf_data_address(const ArRing *ring, int32_t leaf);
                              /* base address of the leaf's ring buffer:
                                 a host may write fixed-width values
                                 into the open row's slot directly,
                                 with no call per field (the slot is
                                 seq % capacity; set the validity bit
                                 for a nullable leaf)                   */
uint64_t ar_leaf_valid_address(const ArRing *ring, int32_t leaf);
                              /* the validity bitmap (Arrow LSB order),
                                 0 for a non-nullable leaf             */
uint64_t ar_var_data_address(const ArRing *ring, int32_t leaf,
                             int64_t elem_seq);   /* address of a pool
                                 element, 0 if not live               */
int32_t  ar_pool_segment_count(const ArRing *ring, int32_t leaf);
int64_t  ar_pool_oversized_count(const ArRing *ring, int32_t leaf);

/* ---- read side: record sets (pinned, immutable, zero-copy) -------------- */

/* Pin a record set over the rows the caller names, [lo, hi), and no
 * others. The pin is the guarantee: a set that is held never becomes
 * invalid, and the var-width segments it references are held too. The
 * pin takes its rows from the readable window and is in force in one
 * step for the writer's thread: the writer either finds the pin or has
 * already taken the rows it writes over out of the window, and then
 * the pin does not include them. The
 * writer meets this pin only when it is a whole ring past the pin's
 * first row (REPORT_BLOCKED names the range): a pin on the oldest
 * row of a full ring makes the writer wait at once. lo below the
 * oldest readable row is raised to it (the set's lo says so: rows
 * recycled); hi above committed is lowered to it; an empty range
 * yields an empty set that pins nothing. The publish and Parquet
 * paths pin the rows they send or write, usually a few.
 * REPORT_INVALID when hi < lo. */
int ar_pin(ArRing *ring, int64_t lo, int64_t hi, ArRecordSet **out,
           Report *report);

int64_t ar_recordset_lo (const ArRecordSet *rs);  /* first seq          */
int64_t ar_recordset_hi (const ArRecordSet *rs);  /* one past the last  */

/* Export the set as an ArrowArrayStream of zero-copy record batches.
 * Chunk boundaries: the physical ring wrap plus var-width segment
 * boundaries / rewrite discontinuities. THIS is the universal egress:
 * hand the stream to DuckDB's C API, an IPC
 * file writer, a parquet writer, or import it into pyarrow/arrow-go/
 * arrow-rs. The stream (and each batch it yields) holds the pin's
 * references; releasing the stream after the record set is safe.
 * Bindings that want "iterate rows of a record set with a read-only
 * row handle" build that on these batches — row iteration is sugar,
 * not core. */
int ar_recordset_stream(ArRecordSet *rs, struct ArrowArrayStream *out,
                        Report *report);

/* Drop the pin. Idempotent. Exported streams/batches stay memory-safe
 * afterwards (refcounts), but the REGION may be recycled: do not treat
 * post-release reads as current data. Release means done. */
void ar_recordset_release(ArRecordSet *rs);

/* Hand off: drop the CALLER's reference without dropping the pin. The
 * pin then lives exactly as long as the exported stream/batches do and
 * releases itself when the last consumer releases (e.g. when a
 * parquet write task finishes with the batch). For fire-and-
 * forget publish paths. Call exactly one of release/detach. */
void ar_recordset_detach(ArRecordSet *rs);

/* ---- read side: chunks (a pin per chunk, nothing between) --------------- */

/* A chunkwise read of [lo, hi), for a consumer that pulls batches one at
 * a time (a DuckDB scan). Nothing is pinned at open. The range is fixed
 * at the FIRST next, not at open: hi is lowered to the committed row
 * then, lo raised to the oldest row then, so a consumer that reaches
 * memory late reads memory as it is then. Each next pins up to
 * chunk_rows rows, builds one zero-copy batch (the first physical run
 * in that span: the ring wrap and var-width segment boundaries cut as
 * ar_recordset_stream cuts), and hands the pin to the batch: the pin
 * drops when the consumer releases the batch. So a scan holds only the
 * chunk in hand, however long the query around it runs. A row the
 * writer recycled before the read reached it ends the read with
 * REPORT_STALE naming the rows: the read was lapped. At the end `out`
 * has release == NULL. *first_seq is the batch's first row. */
typedef struct ArChunks ArChunks;
int  ar_chunks_open(ArRing *ring, int64_t lo, int64_t hi,
                    int64_t chunk_rows, ArChunks **out, Report *report);
int  ar_chunks_next(ArChunks *chunks, struct ArrowArray *out,
                    int64_t *first_seq, Report *report);
void ar_chunks_free(ArChunks *chunks);

/* ---- the live feed: a ring's rows as messages for a reader's ring -------
 *
 * THE LIVE FEED
 *
 * A reader in another process keeps a ring with the writer's newest
 * rows. The writer's process makes messages from its ring, the reader's
 * process puts them into its ring, and the two hosts move the bytes
 * between them on a connection they own (a TCP socket). The core makes
 * and reads every message. A host reads no byte of one: it asks
 * ar_feed_header how long the message is, and moves it.
 *
 * A message is a header of AR_FEED_HEADER_BYTES and a body. Every
 * number is little-endian.
 *
 *   bytes  0..3   "SPLF"
 *          4      the version, AR_FEED_VERSION
 *          5      the kind (ArFeedKind)
 *          6      flags, by kind (HELLO, below); 0 in the other kinds
 *          7      0
 *          8..11  the length of the body in bytes
 *          12..15 the CRC-32 (zlib's) of the header with these four
 *                 bytes 0, and the body
 *          16..23 a row number (below, by kind); -1 for none
 *          24..31 the writer's ticket revision
 *          32..35 the count of rows (ROWS)
 *          36..39 0
 *          32..39 in a HELLO whose flags have bit 0: its live row
 *
 * The kinds, in the order of a connection:
 *
 *   REQUEST  reader to writer, once. The header's row: the first row
 *            the reader wants; -1 for "begin at the writer's next row".
 *            A reader asks for the earliest row it needs
 *            (ar_feed_first_row): the row after the rows it has, so a
 *            reader that connects again gets the rows it missed; with
 *            no row yet, row 0 for a backfill (every row the writer
 *            still holds), or the row its files go on from. The writer
 *            sends from that row, or from the oldest row a feed sends
 *            (THE MARGIN) when that is later. A row above the writer's
 *            next row is refused: no writer takes a row back, so this
 *            writer started again and the reader's rows are an earlier
 *            run's.
 *            Body: the stream's name, the count of columns wanted
 *            (2 bytes; 0 for all), and each column's name. A text is a
 *            2-byte length and its bytes.
 *   HELLO    writer to reader, once. The header's row: the row the feed
 *            begins at; a reader's new ring begins there too
 *            (ar_feed_begin). Its live row (flags bit 0, bytes 32..39):
 *            the writer's next row when it opened the feed. The rows
 *            before it were committed before this connection; a new
 *            read cursor of the reader begins at it. A writer from
 *            before the live row sends flags 0 and these bytes 0; its
 *            reader does not know the live row, and a backfill from it
 *            is refused (ar_feed_begin). A reader from before the live
 *            row does not read these bytes. Body: the count of the feed's leaves (4 bytes);
 *            for each leaf 12 bytes (kind, flags, class, 0, the item
 *            size and the width as 4 bytes each); the length of the
 *            schema (4 bytes) and the schema: an Arrow IPC schema
 *            message, which the core writes (ar_feed_hello) and the
 *            reader's host reads with its Arrow library. It has the
 *            fields of the feed with the metadata of each, and the
 *            metadata of the schema when the feed has every field.
 *   ROWS     writer to reader, as rows are committed. The header's row
 *            and count: the rows [row, row + count). With count 0 the
 *            message carries the revision alone, and its row is -1: a
 *            host sends it when a second passed with no row, so the
 *            reader knows the writer is there.
 *   ERROR    writer to reader, in place of HELLO, and then the writer
 *            closes: why it refused the request, as text.
 *
 * The body of ROWS has, for each leaf of the feed in order:
 *
 *   a nullable leaf   first its validity bits, one for each row, bit 0
 *                     of the first byte for the first row
 *   then by its kind
 *     fixed width     count * width bytes
 *     boolean         one bit for each row, as the validity bits
 *     variable width  count lengths of 4 bytes, in elements, and then
 *                     the elements of every row
 *
 * There is no padding. A message is at most AR_FEED_MOST_BODY_BYTES of
 * body. A header's row number is -1 or 0 to AR_FEED_MOST_ROW: a header
 * with another is refused, so the sum of a row number and a count of
 * rows is always a number an int64 holds.
 *
 * A row number that is above the reader's next row is a gap: the reader
 * was too far behind, and the writer did not send it the rows between
 * (THE MARGIN). The reader's ring jumps, as ar_append_batch_at does.
 *
 * THE MARGIN
 *
 * The writer reuses the slot of row r when it begins row r + capacity,
 * and a pin on that slot makes its ar_row_begin answer REPORT_BLOCKED
 * (THE PIN RULE, arrow_ring.c). A feed pins the rows of a message while
 * it copies them into its buffer. A feed that began a message at the
 * ring's oldest row would pin the slot the writer needs next, and a
 * reader a whole ring behind would stop its writer.
 *
 * So a feed begins no message in the oldest quarter of a full ring
 * (AR_RING_MARGIN_SHARE): the writer must begin a quarter of the ring's
 * rows during one copy to reach the feed's pin. A reader that is more
 * than three quarters of the ring behind is sent the rows from there
 * on; the rows before are a gap in its row numbers.
 *
 * What the margin does not cover: a batch of more than a quarter of the
 * ring's rows (ar_append_batch) begins that many rows in one call. The
 * feed of a reader three quarters of the ring behind can refuse such a
 * batch (REPORT_BLOCKED), as a view's scan can. The stream core's
 * views begin no scan in the same quarter, for the same reason (sp.h:
 * SP_VIEW_RING_MARGIN_SHARE; a test of the stream package holds the
 * two rows equal).
 */
#define AR_RING_MARGIN_SHARE 0.25

typedef enum {
  AR_FEED_REQUEST = 1,
  AR_FEED_HELLO = 2,
  AR_FEED_ROWS = 3,
  AR_FEED_ERROR = 4
} ArFeedKind;

#define AR_FEED_VERSION 1
#define AR_FEED_HEADER_BYTES 40
#define AR_FEED_BUFFER_BYTES (1 << 20)     /* a feed's buffer, to begin */
#define AR_FEED_MOST_BODY_BYTES (1 << 30)
#define AR_FEED_MOST_ROW ((int64_t)1 << 62)

/* The times of the two hosts, in seconds: the core does not wait
 * (report.h), and the hosts wait the same.
 *
 *   QUIET   a writer that sent a reader nothing for this long sends it
 *           a ROWS message with no rows
 *   LOST    a reader that got no byte for this long calls the writer
 *           lost: it closes the connection and looks for the writer
 *           again. The time is from byte to byte, not for a message: a
 *           large message on a slow path is not a lost writer.
 *   SEND    a writer whose reader did not take a whole message in this
 *           long closes that reader's connection
 *   PIN     a reader whose rows a pin on its own ring refuses
 *           (REPORT_BLOCKED from ar_feed_apply) calls again each
 *           millisecond; after this long it says so in its log and
 *           calls the connection lost
 */
#define AR_FEED_QUIET_SECONDS 1.0
#define AR_FEED_LOST_SECONDS 10.0
#define AR_FEED_SEND_SECONDS 30.0
#define AR_FEED_PIN_SECONDS 30.0

/* The numbers above, for a host that does not compile this header (the
 * Python package). */
typedef struct {
  int32_t header_bytes;
  double quiet_seconds, lost_seconds, send_seconds, pin_seconds;
} ArFeedNumbers;
void ar_feed_numbers(ArFeedNumbers *out);

/* What a header says. */
typedef struct {
  int32_t kind;             /* ArFeedKind */
  int64_t body_bytes;       /* the bytes that follow the header */
  int64_t row;
  int64_t revision;
  int64_t rows;
  int64_t live_row;         /* a HELLO's; -1 when its writer does not say */
} ArFeedHeader;

/* Read a header: AR_FEED_HEADER_BYTES at `header`. REPORT_REFUSED when
 * the bytes are not a header of the live feed, REPORT_UNSUPPORTED for a
 * version this library does not read. The CRC is checked by the
 * function that reads the whole message. */
int ar_feed_header(const void *header, ArFeedHeader *out, Report *report);

/* Free a message one of the functions below made in *out. */
void ar_feed_free(void *message);

/* -- the reader's side -- */

/* The row a reader asks for in its REQUEST: the earliest row that
 * anything in its process needs from the writer.
 *
 * With a ring that took a feed of this run of the writer
 * (ar_feed_begin): that ring's next row. The rows before it are in the
 * ring.
 * With no ring yet (NULL), or a ring that took no feed yet:
 *   backfill              row 0: every row the writer still holds
 *   else needed_row >= 0  that row: the row the reader's files go on
 *                         from (a reader with an output archive)
 *   else                  -1: the writer's next row. */
int64_t ar_feed_first_row(const ArRing *ring, int backfill,
                          int64_t needed_row);

/* The live row of the feed the ring took last (HELLO, above); -1 when
 * its writer did not say, and for a ring that took no feed. */
int64_t ar_feed_live_row(const ArRing *ring);

/* 1 when the ring has every row up to the live row of the feed it took
 * last: the rows its writer had committed when the connection was made
 * have arrived (a backfill; after a lost connection, the rows of the
 * outage). From then a host says that its reader is streaming, and
 * shows the ring to the program. 1 also when the writer did not say its
 * live row, and for a ring that took no feed: nothing is waited for.
 * A NULL ring: 0. */
int ar_feed_caught_up(const ArRing *ring);

/* The row a read cursor of `ring` begins at. A host evaluates it once,
 * when the stream is streaming (ar_feed_caught_up): at once for a
 * cursor made while it is, else at the moment it next is.
 *   from_oldest   the oldest row the ring holds
 *   waited        the cursor was made while the stream was not
 *                 streaming: the live row, the writer's next row when
 *                 the connection was made. The cursor gives every row
 *                 committed from the connection on, and not the rows
 *                 from before it. next_row when the writer did not say
 *                 its live row, and for a ring that took no feed (a
 *                 reader in the writer's own process).
 *   else          next_row (the row after the newest row the host
 *                 shows), or the live row when that is later.
 * A NULL ring: 0. */
int64_t ar_read_cursor_start(const ArRing *ring, int from_oldest,
                             int waited, int64_t next_row);

/* The REQUEST message in *out (ar_feed_free it). columns: the top-level
 * columns wanted, in the order wanted; n_columns 0 for all of them. */
int ar_feed_request(const char *name, int64_t first_row,
                    const char *const *columns, int32_t n_columns,
                    void **out, int64_t *out_len, Report *report);

/* The schema bytes of a HELLO message: *schema points into the message.
 * The header (ar_feed_header) has the row the feed begins at. */
int ar_feed_hello_read(const void *message, int64_t len,
                       const void **schema, int64_t *schema_len,
                       Report *report);

/* REPORT_OK when `ring`, which the reader made from the HELLO's schema,
 * has the leaves the HELLO lists. REPORT_REFUSED names the first leaf
 * that differs: such a ring cannot take the feed's rows. */
int ar_feed_check(const ArRing *ring, const void *hello, int64_t len,
                  Report *report);

/* The reader's ring takes the feed of a HELLO: ar_feed_check, and then
 * the ring's next row is the row the feed begins at, when that is above
 * it. So a new ring begins where its feed does, before the first row
 * arrives: ar_feed_first_row and a feed that another process opens on
 * this ring (a reader with an output archive serves one) see the row
 * numbers that the rows will have. The ring keeps the HELLO's live row
 * (ar_feed_live_row). backfill: the reader asked for one;
 * REPORT_UNSUPPORTED when the HELLO does not say its live row (a writer
 * from before it). The writer's thread of the reader's ring calls
 * this: one thread. */
int ar_feed_begin(ArRing *ring, const void *hello, int64_t len,
                  int backfill, Report *report);

/* Put the rows of a ROWS message into the reader's ring, at the row
 * numbers the message gives, and commit them. A message with no rows
 * changes nothing. A message with more rows than the ring holds leaves
 * its newest rows in the ring. REPORT_BLOCKED when a pin holds a slot
 * the rows need: the ring is as it was, apart from a jump the message's
 * row number made; the host waits and calls again with the same
 * message. REPORT_REFUSED for bytes that are not a whole ROWS message
 * of this ring's leaves (the CRC, the lengths). The writer's thread of
 * the reader's ring calls this: one thread. */
int ar_feed_apply(ArRing *ring, const void *message, int64_t len,
                  Report *report);

/* The text of an ERROR message: *text points into the message, and has
 * no final 0. */
int ar_feed_error_read(const void *message, int64_t len, const char **text,
                       int64_t *text_len, Report *report);

/* -- the writer's side -- */

/* A REQUEST message, read. */
typedef struct ArFeedRequest ArFeedRequest;
int ar_feed_request_read(const void *message, int64_t len,
                         ArFeedRequest **out, Report *report);
void ar_feed_request_free(ArFeedRequest *request);
const char *ar_feed_request_name(const ArFeedRequest *request);
int64_t ar_feed_request_first_row(const ArFeedRequest *request);
int32_t ar_feed_request_column_count(const ArFeedRequest *request);
const char *ar_feed_request_column(const ArFeedRequest *request, int32_t i);

/* The ERROR message in *out (ar_feed_free it): the host sends it and
 * closes the connection. */
int ar_feed_error(const char *text, void **out, int64_t *out_len,
                  Report *report);

/* What one reader is sent: the leaves of the columns it asked for, the
 * next row to send, and the buffer its messages are made in. One for
 * each connection, used by that connection's thread alone; any number
 * of feeds read one ring. buffer_bytes: the buffer's size, 0 for
 * AR_FEED_BUFFER_BYTES; it grows when one row is larger. REPORT_REFUSED
 * for a column the ring does not have, or one named twice, and for a
 * first row above the ring's next row (REQUEST, above). The feed keeps
 * the ring alive until ar_feed_close. */
typedef struct ArFeed ArFeed;
int ar_feed_open(ArRing *ring, const ArFeedRequest *request,
                 int64_t buffer_bytes, ArFeed **out, Report *report);
void ar_feed_close(ArFeed *feed);

/* The row of the feed's next message. */
int64_t ar_feed_next_row(const ArFeed *feed);

/* The HELLO message, made in the feed's buffer: *message is valid until
 * the feed's next call. The core writes the schema of the feed's
 * columns in it, from the schema the ring was made with. */
int ar_feed_hello(ArFeed *feed, int64_t revision, const void **message,
                  int64_t *len, Report *report);

/* The next ROWS message, made in the feed's buffer: the rows from the
 * feed's next row to the newest committed row, or as many of them as
 * the buffer holds; *rows is their count. *message is valid until the
 * feed's next call. With no row to send, the message has no rows and
 * carries the revision: the host sends it when a second passed with no
 * row, and not otherwise. Rows the ring recycled before the feed
 * reached them are not sent: the message's row number is above the one
 * before, and the reader sees the gap. The feed pins its rows for the
 * copy alone, and makes no allocation unless one row is larger than
 * the buffer. */
int ar_feed_next(ArFeed *feed, int64_t revision, const void **message,
                 int64_t *len, int64_t *rows, Report *report);

/* ---- for tests only (report.h: TIME) ------------------------------------ */

/* fixed 1: from now on the core's wall clock is `wall` and its
 * monotonic clock `mono`, until the next call. fixed 0: the system's
 * clocks again. It changes the time for every thread of the process;
 * library code does not call it. */
void ar_test_set_clock(int fixed, double wall, double mono);

/* The next `allow` allocations of ring storage work and the ones after
 * them fail (REPORT_NO_MEMORY); under 0: all work again. For the test
 * that every such failure is loud and leaks nothing. */
void ar_test_set_alloc_budget(int64_t allow);

/* The CRC-32 the live feed's messages carry, of n bytes. */
uint32_t ar_test_crc32(const void *data, int64_t n);

#ifdef __cplusplus
}  /* extern "C" */
#endif

#endif /* ARROW_RING_H */
