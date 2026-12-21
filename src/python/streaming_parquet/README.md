# streaming-parquet

Live telemetry streaming and an archive of parquet files in one system. Every
committed row is queryable from the moment it is written until the end
of the archive, through one SQL view.

This package composes the other two packages of the trio:
`arrow_ring` holds the hot data in memory; `parquet_checkpoint`
defines the on-disk and S3 file format. The import name is
`streaming_parquet`. The standalone repo will be named
`streaming-parquet`. The code was reworked from telemetry v1 under the
working name telemetry_v2 and renamed on 2026-08-22.

## The model: objects and checkpoint versions, in two places

Data lives in two kinds of artifact, in one format, wherever they are
archived:

- **Objects**: immutable pieces of the parquet file, whole row groups,
  each written once and never changed. A file while it is written is a
  list of them in file order: chunks (>= 5 MB of final row groups: the
  S3 multipart part minimum; the packaging size, never a durability
  boundary), then the final row groups that do not yet fill a chunk,
  one object each, then the rows of the row group still being filled,
  one object for each checkpoint's new rows, merged in steps. An object
  is a local file and/or an S3 object with the same name and bytes.
- **Checkpoint versions**: `<file>.parquet.<version>.ckpt`, each one
  object written once and never changed: the list of the file's objects
  and its footer. Each checkpoint is a new version.

A checkpoint costs what its new rows cost, not what the file holds: it
archives one object with those rows and the checkpoint version.

```
  checkpoint version layout
  +----------------------------------------------------------+
  | header:  magic PQC2, version, CRC-32 of everything after |
  |          the CRC field, final file name, watermark (rows |
  |          covered), data offset                           |
  | manifest: the list of objects -- relative name, byte     |
  |          length, CRC-32 for each                         |
  | data:    the footer covering every object                |
  +----------------------------------------------------------+
```

The manifest defines a virtual file: object i covers logical bytes
[start_i, start_i + len_i), the data region follows, the footer
describes the whole. It is ordinary parquet: objects + data region,
concatenated, is the file. Relative names make the set relocatable.

**Two places, one format.** A stream with a local dir writes the same
bytes to it (local disk: fsync, the checkpoint interval, never waits on
the network) and to the archive (copied at `archive_seconds`, or as the
link allows). The local dir holds the rows through an outage of the
archive; it is not a separate tier or mode. A stream with no local dir
writes straight to the archive.

```
                          writers (daemons)
                                 |
                                 v
  HOT     +=====================================================+
  memory  |  arrow_ring: mutable -> frozen -> recycled          |
          |  rows, cursors, tables, DuckDB views                 |
          +=====================================================+
             |  frozen spans -> objects + checkpoint versions
             v
  FILES   +======================+    +==========================+
          | local dir (local disk)|   | the archive (S3, a volume)|
          | object files         |    | objects                  |
          | checkpoint versions  |    | checkpoint versions      |
          +======================+    | ticket, catalog          |
                                      +==========================+
                                          |  assembly (once, anyone,
                                          v  anywhere, no deadline)
                                      run.parquet -- ordinary file
```

## The rules that keep rows safe

- A PUT is atomic: a crash in the middle of one leaves no object. S3 objects are
  immutable -- no append, no truncate -- so no ragged states exist on
  S3 and no truncation machinery is needed anywhere.
- Ordering, every layer: the data first, the claim second. An object
  is written before any checkpoint version that names it; a version is
  written whole before the ticket names it.
- A checkpoint version never changes once written: a reader that opened
  one reads one consistent file. A version superseded for 10 minutes
  (by the next version, or by the ticket dropping a finished file) is
  deleted in the step that writes a later one, and an object with the
  last kept version that names it; nothing runs on a timer.
- Crash loss: zero committed rows past the last checkpoint. The
  checkpoint interval is the loss window -- seconds -- independent of
  row-group and chunk sizes.
- A view changes from the archive to memory at a row the archive has and
  the ring still holds (see "The views"). Three quarters of the ring
  must hold the unfinished row group and the rows written during the
  archive's lag. The default ring, two row groups, does that below about
  3,000 rows per second; a view whose ring is too short says so
  (`ring_note`) and names the `MemoryOptions(rows=...)` to set.

## The margins

One margin for each hazard:

| What it guards | Margin | Where |
|---|---|---|
| A reader and the ring | A quarter of the ring | `SP_VIEW_RING_MARGIN_SHARE` (src/core/sp.h) |
| A reader and the archive | 10 minutes: the archive keeps an object that long after the list stops naming it, and a view looks again every 5 | `parquet_checkpoint.SUPERSEDED_KEEP_S`, `SP_VIEW_REPOINT_SHARE` (src/core/sp.h) |
| A dead writer | Three beats, at least 30 seconds | `pqc_dead_after` in the C core (`parquet_checkpoint.dead_after`, Go `pqc.DeadAfter`) |

A beat is the longest time between two writes of the writer's ticket
(`beat_seconds`; 60 seconds for the Go host). The writer puts the
result in its ticket as `stale_after`. A reader of the ticket, a writer
that takes the stream over and the recovery at a start all use that one
rule. The recovery by hand (`python3 -m parquet_checkpoint mend`) does
not know a beat, so it waits the 30 seconds.

The ring has no margin of its own. A pin holds exactly its rows, and
the writer waits only for a pin on the row it must reuse.

## Assembly (= repair; one mechanism)

- `CreateMultipartUpload` on the final key
- `UploadPartCopy` each object of at least 5 MB, in manifest order
  (the chunks: server-side, each byte copied once, no bytes travel)
- final part: the smaller objects after the last chunk and the newest
  checkpoint version's data region (the footer), fetched and sent as
  one `UploadPart`. S3 cannot join small objects, and refuses a part
  under 5 MB unless it is the last; these are under 5 MB together, or
  a chunk would hold them.
- `CompleteMultipartUpload`. The objects and checkpoint versions stay
  while the ticket still lists the file and 10 minutes after it drops it
  (readers were told of them); then they are deleted.

Anyone with bucket credentials can run assembly, from any machine, at
any time; it holds no session state. Repair is the same: it assembles
from the newest version whose CRC holds. Do not grow the final object
incrementally (append-per-chunk re-copies the whole object server-side
each time: O(n^2)); assemble once.

## Checksums (three layers)

- Parquet data pages: CRC-32 per page, on by default
  (`write_page_checksum`), computed at write time, verified on any
  read that asks. `verify()` reads every page.
- Checkpoint versions: header CRC-32 over everything after the header.
  A corrupted version refuses loudly; repair uses the newest one whose
  CRC holds.
- Chunks: CRC-32 per chunk in the manifest, checked at read and at
  assembly.

## Lake placement (DuckLake, Iceberg, Delta)

- `.parquet` is a commitment: only finished files carry the suffix,
  and they appear atomically. Working artifacts (chunks, checkpoints)
  never match a `*.parquet` glob.
- Catalog lakes add files by commit, not discovery. Their cleanup
  (VACUUM, orphan-file removal) DELETES unregistered files inside
  table locations. Stage chunks and checkpoints OUTSIDE table roots;
  register only assembled files.
- If colocation is forced, use the `_`-prefix convention scanners
  ignore.

## Sequence identity

- Each ring keeps a monotonic seq per row. It never wraps; the ring's
  rows only set how far back is readable. Rings of different sizes share
  the same seq axis.
- The live feed. A writer's process listens on one TCP port, which
  the ticket names (`feed_port`). A reader connects and sends a REQUEST
  message: the stream's name, the first row it wants and, if it wants a
  subset, the columns. The first row is the earliest row that anything
  in the reader's process needs: for a new reader the writer's next
  row; with `backfill=True` row 0, which is every row the writer still
  holds; for a connected stream whose files go on from an earlier
  process's, the row after the rows its output archive holds; for a
  reader that connects again, the row after the rows it has. The writer
  answers with a HELLO message (the schema, the row the feed begins at,
  and its live row: its next row when the connection was made, where a
  new read cursor of the reader begins) and then sends a ROWS message
  for each commit. While a message is
  being written to a slow reader, later commits collect and go in the
  next message. After a second with no row the writer sends a ROWS
  message with no rows; a reader that gets no message for ten seconds
  calls the writer lost and connects again. The ring's C core makes and
  reads every message (`src/core/arrow_ring.h`: THE LIVE FEED says the
  bytes); the hosts move them. Each reader has one buffer at the writer
  and no queue. A pin is held for the copy into that buffer alone, never
  during a write to the socket, and a message begins above the oldest
  quarter of a full ring, as a view's scan does: the writer reuses those
  rows next. So a reader does not hold the writer. A reader more than
  three quarters of the ring behind is sent the rows from there on, and
  the rows before are a gap in its row numbers (`_feed_server.py`). Until 2026-12 the rows went by Arrow Flight; a
  reader now waits, and says so, when a ticket has no `feed_port`.
- Each message's header carries the row number of its first row and
  the ticket revision. A message carries the revision current when it
  was made, and a new revision is sent at once, with no rows if there
  are none, so a live reader knows at once to re-read the ticket.
  connect()
  starts the subscriber's ring at that number and stays on the
  PUBLISHER's seq axis. On reconnect or drop, a batch number past the
  local head is a gap: jump forward, loudly (the ring's readable
  floor rises; pre-gap reads are stale). BUILT, both languages.
- The checkpoint header carries one number: the highest seq it covers
  (the watermark W).
- Parquet archives no seq column. Each file records sp_base_seq (the
  stream seq of its first row) in its KV metadata; a row's seq =
  base + file_row_number, virtualized. BUILT, both languages.
- Each file also records sp_run, the run (the writer's start time,
  UTC to the microsecond) that wrote it; row numbers restart each run.
- The seam in duckdb_all is a row boundary the archive has, above the
  ring's oldest quarter: the start of an unfinished file, the end of
  its finished row groups, or the ticket's archived_row. Files up to it,
  memory after it, the same run only.
- write_table implies a checkpoint (the cheapest moment). A timed
  checkpoint(tail) covers the rows between writes. checkpoint_seconds
  sets crash loss; row_group_seconds sets file quality.
- Every decision of the writer is taken by time or by bytes, whichever
  comes first. The host ends a file by time or by event (`cut()`); the
  writer also ends it when its row groups reach 256 MB
  (`FILE_CUT_BYTES`), and the next row group begins a new file with
  the same label. The reason is the footer: it has an entry for each
  row group and each column and is written at every checkpoint, so a
  fast stream left to grow for hours would write megabytes of footer
  every time. A slow stream never reaches the size.

## The views (connect -> SQL over everything)

    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    a = streaming_parquet.connect("probe/voltages", input_archive=ARCHIVE)
    view = a.duckdb_all(con)                 # register once
    con.sql(f"SELECT ... FROM {view.name}")  # every query sees one state

`duckdb_all(con)` is one DuckDB view over three pieces: the finished
files of the catalog version the ticket names (downloaded with boto3 at
exactly that ETag and attached from a local copy; DuckDB reads the
files' byte ranges from the archive), the unfinished files the ticket
lists, each up to the seam (read through the parquet_checkpoint
extension, so the connection is opened with
`allow_unsigned_extensions`), and memory: the ring's rows after the
seam, same run only. `duckdb_archive(con)` is the files alone;
`duckdb_live(con)` is memory alone. It shows at most the newest three
quarters of the ring's capacity (see "The scan of the ring" below).

**Row ids.** `row_ids=True` on any of the three calls adds two
columns that together name a row of the stream for good:

| Column | Type | What it is |
|---|---|---|
| `sp_run_start_time` | `TIMESTAMPTZ` | when the writer that wrote the row started (the ticket's `run`) |
| `sp_run_row_number` | `BIGINT` | the row's number in that run, from 0 |

    view = a.duckdb_all(con, row_ids=True)
    con.sql(f"select * from {view.name} "
            f"where sp_run_start_time = ? and sp_run_row_number = ?", params=[t, n])

Row numbers start again at 0 with each run, so one number alone does
not name a row. A finished file's rows get the two values from the
catalog (its table `sp_file`: each file's run and first row), an
unfinished file's rows from the file itself, memory's rows from the
ring. Rows of a file that does not record its run (written by a library
from before files did) read as null in both. The default is off, and a
view without row ids has the stream's columns alone. A filter on
`sp_run_row_number` opens every finished file; a filter on a column of
the stream opens only the files that can hold it, as without row ids.

**How long a view lives.** Until `view.close()`, or the end of the
process. Closing the stream it was made from does not
close it: the view goes on answering from what is there (the archive's
files; for `duckdb_live`, the rows the ring held), and with no live
writer it looks at the archive every 15 seconds. The rules of the view
(the seam, the versions its text names, the text, when it looks again)
are in the stream core (`src/core/sp.h`, THE VIEW).

**The seam.** To the extent that rows are in the ring, the view uses
them. The seam is the oldest row boundary the archive has that is above
the ring's oldest quarter; the boundaries are the start of each
unfinished file, the end of its finished row groups, and the ticket's
`archived_row`. A view uses the newest three quarters of the ring. The
oldest quarter is the time a running query has: a query keeps the seam
it began with, and the row after that seam must still be in the ring
when the query's scan gets there. A query that arrives too late fails
and says so; it never answers with rows missing. With the default ring
of two row groups the ring always holds the unfinished row group, so
the view reads finished row groups from the archive, each once, and never
the rows a checkpoint adds. This is the same for a remote reader, whose
ring is fed by the writer's live feed, and for the process that writes the stream.

**The scan of the ring.** A query reads the ring a chunk at a time and
holds the rows of the chunk it reads. The writer cannot reuse a row that
is held, so a scan at the oldest row of a full ring stops the writer at
its next row. For that reason a scan does not begin at the ring's oldest
rows. In `duckdb_all` it begins at the row after the seam. In
`duckdb_live` it begins above the oldest quarter of a full ring, so a
full ring of 40 seconds shows the newest 30; a ring that holds less than
three quarters of its capacity shows every row. To see a given time in
`duckdb_live`, connect with `MemoryOptions(rows=...)` a third larger.
A `duckdb_all` query that began before the seam moved and scans the
ring after it fails and says to run it again.

**When the view changes.** The view's text names the catalog copy, the
checkpoint versions and the seam, so a query never mixes two states.
One background thread per view replaces the text when it must change:
the seam moved (about once for each row group), the catalog changed, or
a checkpoint version it names has been replaced for half the time the
archive keeps one. A view with no ring follows every ticket. The thread
learns of a ticket at once on a live reader, which sees the revision on
its connection, and on the ticket's own schedule (its write time plus
its beat) on a reader without one. A catalog version the archive no
longer holds means a newer ticket: the view reads it again. Every
checkpoint version, a live file's and a finished file's, stays 10
minutes after it is superseded (by the next version, or by the ticket
dropping the file; the ticket's `keep_seconds`); the step that writes
a later one deletes it, nothing on a timer. So a view never names a
deleted one. Memory is read a chunk at a time, zero copy, pinning only
the chunk in hand, so a query holds nothing of the ring between chunks
however long it runs, and the writer never waits. Without a live writer
(no ticket, or a stale one) the views read the archive's current catalog.

The archive is `<archive>/streams/<name>` under the archive the stream
is in; a stream connected by a ticket given directly passes `archive=`.
The views are calls of the one class, `Stream`, so a stream this program
writes has them too, following its ticket in memory.

## Layout (the archive)

An archive is a whole bucket or a whole directory, and everything in it is
one of two kinds, each under its own top-level directory, with the
stream's name as the path inside:

```
<archive>/
  tickets/<name>.json                 the stream's ticket, while it is published
  streams/<name>/<stamp>[-<label>].parquet          finished files
  streams/<name>/<stamp>[-<label>].parquet.<v>.ckpt checkpoint versions (each kept 10 minutes once superseded)
  streams/<name>/<stamp>[-<label>].parquet.chunks/  chunks while open
  streams/<name>/catalog.sqlite                     the catalog of finished files
  streams/<name>/catalog.<YYYYMMDD-HHMMSS>.sqlite   dated copies
```

A name may carry a hierarchy (`plant/line-1/probe/voltages`),
so a site's streams group under one prefix and access rules fall on
whole subtrees: tickets readable by every reader, streams by site.
The same shape holds under a bucket and under a directory, so the
local dir holds the same names as the bucket and a reader derives every
location from the archive it connected through. A prefix inside a
bucket is refused: one shape per deployment. A stream URI is its
archive directory, `<archive>/streams/<name>`, and `connect()` accepts
it in place of a name.

## Discovery (the archive)

A stream's ticket is one JSON object at `<archive>/tickets/<name>.json`:
who writes the stream (`name`, `host`, `port`, `run`), how often the
archive's data changes (`checkpoint_seconds`, `archive_seconds`,
`beat_seconds`) and when to call the writer dead (`stale_after`: three
beats, and never under 30 seconds), what
the archive holds of this run (`archived_row`, `archived_at`), the files still
unfinished (`unfinished`: each the real path of its newest checkpoint
version; `files`: the same with each file's `first_row` on the stream's
row numbers, the rows of its finished row groups `final_rows`, and its
`rows`, so a view can place its seam with no download), how long the
archive keeps a checkpoint version after a newer one (`keep_seconds`),
the published catalog's `catalog_etag`, a `revision` counting this
run's ticket writes, and the write time `ts`. The Go host's ticket
says who writes the stream, when it was written and its `stale_after`,
and none of the archive's facts.

The writer writes it right after each archive pass and each write of the
catalog,
and at least once a beat; it deletes it on clean close. When a file
finishes, it stays in `unfinished` until a published catalog lists it;
the next ticket drops it and names that catalog, and only then are its
checkpoint versions and chunks deleted. So the ticket, the catalog it
names and the checkpoint versions it names are one consistent picture.
A live reader learns of each ticket write from the revision on its
connection; a reader without one reads the ticket on the schedule its
`ts` and `beat_seconds` give. Missing ticket = no publisher; `ts` older
than `stale_after` = dead publisher, and `reason` says which it was.
There is no broker: discovery is the same kind of thing as the archive,
objects at a location.

The archive is named on every call (`archive=`), or by the
`STREAMING_PARQUET_ARCHIVE` environment variable; reads with neither fall
back to the public demo bucket (`s3://streaming-parquet`). Writers
never fall back to the public bucket: `create_stream` with no archive
disables the ticket, loudly, and the stream is local + direct-ticket
only. Credentials are not the archive's business: the standard AWS
chain applies; the public bucket needs none.

## Who reads what

| reader | needs | sees |
|---|---|---|
| `connect()` + `duckdb_all` on the publisher's network | the archive + the live feed | the catalog, the unfinished files, memory: every row, the live edge in its own ring |
| `connect()` + `duckdb_archive` anywhere | the archive, read-only credentials | every row the archive holds, current within a beat |
| plain DuckDB | the archive | finished files, through `ATTACH 'ducklake:sqlite:<archive>/streams/<name>/catalog.sqlite'` |
| `live_table()` on the writer's machine | local disk | everything up to the local checkpoint |
| any parquet tool | the archive | finished files |

The views read only what the ticket names: a catalog version, a
checkpoint version, and a seam at a row number the ticket gives. No
reader lists the archive.

## The catalog

One DuckLake 1.0 catalog per stream, `streams/<name>/catalog.sqlite`, a
SQLite database with one table, `data`, listing the stream's finished
files by full path with each file's row count and each column's minimum
and maximum, so DuckDB reads only the files a query needs. The C core
writes it: the writer needs no DuckDB. A pass (on a thread of the
stream's own, never the worker pool; streams' passes run at the same
time) reads the footer of each finished file the catalog lacks and
writes the whole catalog conditioned on the ETag it last saw. Every
pass reconciles against the files in the archive, so a crash, a leftover
or files from before the catalog all come out the same way. A long pass
reports its progress; a stream's close stops it between two files.
Dated copies, `catalog.<YYYYMMDD-HHMMSS>.sqlite`, are made at
`ParquetOptions(catalog_copy_seconds)` (a day) only when the catalog
changed. A view's DuckDB reads the files with boto3's credentials (an
assumed role included): the library gives DuckDB boto3's keys as a
temporary secret for the archive's bucket, and gives them again when
boto3 has renewed them, so a view that stays open for days goes on
reading. It does not leave the credentials to DuckDB's own `aws`
extension, which does not find every kind boto3 finds (an assume-role
profile, for one; `_views.py`, `_give_duckdb_s3`, has what was
measured). To choose the credentials, choose them for boto3, the
standard way (`AWS_PROFILE`, the environment, `~/.aws`). The files are the source of truth; the catalog
can be rebuilt from their footers. A catalog of the earlier kind
(`catalog.ducklake`, a DuckDB file) is not read and not changed.

The Go writer keeps the same catalog in the same way (`go/streaming/catalog.go`):
a Python view reads a Go writer's finished files through it, and a
writer in either language adds to a catalog the other started. SQLite's
source is compiled inside the stream core: neither uses the system's.
A Go reader that writes files (`Connect` with parquet options) keeps no
catalog.

## Parquet encodings

The writer's defaults, the same in Python and Go, chosen for sensor
streams (counters, positions, voltages):

| Columns | Default |
|---|---|
| every column | zstd, level 9 |
| integers (struct leaves and list elements included) | DELTA_BINARY_PACKED |
| float32, float64 | BYTE_STREAM_SPLIT |
| dictionary | off, except the columns a stream names |

Measured on a June 2026 CNC fieldbus recording: 12.8 bytes per row against
28.9 with pyarrow's own defaults (snappy, dictionary on every column).
Everything here is in the parquet spec; any reader of these files must
read BYTE_STREAM_SPLIT, which DuckDB has since 2023 and pyarrow since
2.0. zstd 9 costs more CPU per written byte than snappy.

`ParquetOptions(compression={...})` lays a stream's options over the defaults,
Python: `use_dictionary` (the columns to dictionary-encode, which then
drop their default encoding), `column_encoding` ({column path:
encoding}), `compression`, `compression_level` (9 applies to zstd only).
Go: `ParquetOptions.Dictionary`, `Compression`.

## Ownership

One writer per stream. `create_stream` takes an exclusive lock on
`<local dir or directory>/streams/<name>/writer.lock` (a second process on
the same machine is refused, naming the holder) and checks the ticket's
host (a fresh ticket from another machine is refused; a stale one is
taken over). The owner finishes every leftover checkpoint at start,
whatever its age.

## Storage: the archive and the local dir (Python)

A stream is created with an archive: a whole bucket (`s3://name`, no
prefix) or a whole directory, whose contents are the layout. With
`local_dir=`, a directory on the writer's own disk, the files are
written there first and copied to the archive; with no `local_dir`,
every checkpoint goes straight to the archive. The rule is the same for
a bucket and for a directory. The Go host has the same local dir and
the same archive passes: the rules of the copy are the C core's
(`src/core/pqc.h`, THE UPLOAD), and each host does what the core asks.

Each place has its state, a named object, `None` when the stream has no
such place:

- `local_dir_state()`: `failing`, the last `error`, the `location`. A
  failing local dir means rows are nowhere but the ring.
- `archive_state()`: `failing`, the last `error`, the `location`,
  `not_archived` (the files finished in the local dir that the archive
  does not have whole yet) and `catalog_error`. With a local dir a
  failing archive loses nothing: the rows wait in the local dir. With
  no local dir it is the writes themselves that fail.
- `memory_state()`: the rows in memory, `rows_only_in_memory`, the
  capacity, and `lost_rows`: rows that left memory before they were
  written to a file.

A daemon reads them each loop and decides what to call them; the
library logs each transition once, a failing write at ERROR, a failing
archive pass at WARNING.

With a local dir the writer never waits for the network: chunks and the
checkpoint land in the local dir at the stream's own interval, and an
Uploader per file copies them to the archive in an archive pass on the
worker pool: one pass every `archive_seconds`, submitted by `commit()`'s
publish step while the archive lacks any file and by the stream's
heartbeat thread when nothing is being committed, and one pass at once
when a file is ended (a cut, a stop, the size limit), so a cut does not
wait for the interval.

A file finishes in one order: its final checkpoint in the local dir,
that checkpoint copied to the archive, assembly in the local dir,
assembly in the archive (server-side on S3, no bytes travel). While the
archive is unreachable a finished file stays in its checkpoint form in
the local dir, readable and safe through a crash; the writer opens the
next file as usual and every later pass tries again. A clean stop makes
one closing pass and waits 3 s for it; a file not yet archived after
that is found by the next start's recovery, whose half in the archive
runs on the first archive pass, so an unreachable archive at start
delays the archiving and never the stream. `S3Sink` fails fast (5 s
connect, 15 s read, 2 attempts).

## Failure table

| failure | loss | recovery |
|---|---|---|
| process crash | 0 rows past the last checkpoint | assembly from the chunks + checkpoint, where the writer writes |
| loss of the machine's disk | rows since the last checkpoint in the archive | assembly in the archive, from any machine |
| the archive cannot be reached, with a local dir | none (the local dir goes on; the archive catches up) | the archive passes copy the backlog |
| crash during assembly | none; objects and checkpoint are written | re-run; a lifecycle rule deletes the dead multipart upload |
| corrupted checkpoint version | none | header CRC refuses it; repair uses the newest version that holds |
| corrupted chunk | detected | manifest CRC refuses it at read/assembly |
| data page corruption | detected | page CRCs on by default; `verify()` reads every page |

## API

One class, `Stream`. A program writes a stream (`create_stream`) or
reads it (`connect`), and both calls return a `Stream` with the same
read calls. A stream gets its rows from one source: this program's
writes, or its writer. The write calls are an error on a connected
stream. In the program that writes a stream, `connect` shares the
writer's ring: no copy, and closing the connected stream does not close
the writer's.

The writer is only for very fast, low-latency operations. It fills rows
with `get_mutable_row`, `from_wire` or `append`. `commit` triggers worker
threads inside the library to forward the data, write the files, and do
everything slow; `cut` triggers them too. A reader, in any thread, calls
one of the read calls, and it all just works.

```
log_to_file(path)              # the library's log lines to a file as well
$STREAMING_PARQUET_DIAG_LOG    # the same, at import, with the path it names
ARCHIVE = "s3://my-bucket"    # a whole bucket, or a whole directory; no prefix
create_stream(name, schema, archive=ARCHIVE, local_dir=None, memory=MemoryOptions(...), parquet=ParquetOptions(...), publish=True)
    # name: the stream's whole path under the archive (files at streams/<name>/,
    #       ticket at tickets/<name>.json)
    # local_dir: a directory on this machine's disk: the files are written
    #        there first and copied to the archive every archive_seconds;
    #        not given = every checkpoint goes straight to the archive
    # MemoryOptions(rows, segment_bytes): the rows kept in memory
    # ParquetOptions(checkpoint_seconds, row_group_rows, row_group_seconds, archive_seconds,
    #         catalog_copy_seconds, compression): tuning; None = no files
    #         until a start_parquet
    # publish: False = an internal stream: no ticket, not served to other
    #         processes; this process reads it with connect(name)
create_playback_stream(name, parquet_path, timestamp_column, latency_s, memory)
connect(name | ticket, input_archive=ARCHIVE, memory=MemoryOptions(...), columns,
        output_archive=..., parquet=ParquetOptions(...), backfill=False)
    # returns a Stream, as create_stream does: the same read calls; its
    #         write calls are an error
    # input_archive: the archive the stream is in; the reader finds the
    #         stream's writer by the ticket there
    # a reader that connects again asks for the row after the rows it
    #         has: no gap, when the writer still holds those rows
    # backfill: True = ask the writer for the rows it still holds in
    #         memory from before the connection. They are in this
    #         reader's memory (arrow_table, the views); a read cursor
    #         still begins at the current row. The writer's library
    #         must send its live row: an earlier one is refused, in
    #         connection_state().reason
    # output_archive: a second archive, where this program is the stream's
    #         writer. From the first connection the stream is published
    #         there as a written stream is: a ticket that names this
    #         process, this process's live feed, the files at
    #         <output_archive>/streams/<name>/ and their catalog, with the
    #         first writer's run and row numbers. No local dir. One writer
    #         for a stream in each archive: not the input archive. A
    #         process serves one stream of a name: a stream of this
    #         process is connected with an output archive from another one.
    #         With parquet=, a reader that starts again while its writer
    #         runs on goes on from its archive cursor: it asks the writer
    #         for the row after the rows of the run that the output
    #         archive holds, and its files continue there. No row twice;
    #         rows the writer no longer gives are a hole, counted in
    #         memory_state().lost_rows and said in the log.
    # parquet: files from the first row received; None = none until
    #         s.start_parquet(label, options)
    # start_parquet, stop_parquet, cut, publish and unpublish then work
    #         on the stream in the output archive, and archive_state and
    #         get_archive_row_number report it; with no output_archive
    #         the calls are an error
list_streams(archive=ARCHIVE)
cut(label) / start_parquet(label, options) / stop_parquet()   # the local streams
streams ; close()

Stream, writing (an error on a connected stream):
                  get_mutable_row(block_s) commit()
                  append(batch | table | dict)
                  wire_map(entries) from_wire(wmap, frame)
                  publish() unpublish()

Stream, the files and the places (None or -1 for a place the stream
does not have):
                  cut(label) start_parquet(label, options) stop_parquet()
                  parquet_options  published
                  local_dir_state() archive_state() memory_state()
                  get_newest_row_number() get_local_dir_row_number()
                  get_archive_row_number() get_in_progress_parquet_file()
                  archive_location
                  connection_state() -> ConnectionState | None
                      the link to the writer; None on a stream this
                      program writes
                  close()

Stream, reading (every stream):
                  newest_row() -> Row | None
                  read_cursor(since=None, columns=None, from_oldest=False) -> ReadCursor
                      for row in c ; c.arrow_table() ; c.lost
                      begins at the current row; from_oldest=True: at the
                      oldest row in memory
                  arrow_table(columns=None, rows=None, since=None) -> pyarrow.Table
                  duckdb_live(con) duckdb_archive(con, archive=) duckdb_all(con, archive=) -> View
                  (each takes row_ids=True: sp_run_start_time, sp_run_row_number)
                      the archive views follow the ticket; con opened with
                      allow_unsigned_extensions (the parquet_checkpoint extension)
                  memory_state() -> MemoryState
                  .name .schema

results: LocalDirState(failing, error, location)
         ArchiveState(failing, error, location, not_archived, catalog_error)
         MemoryState(rows, rows_only_in_memory, capacity, lost_rows)
         ConnectionState(state, reason)
         View(name, close())
errors:  StaleReadError, PinStalledError
```

Not public: sequence numbers, the ring, record batches. Those are how
it works, not what it offers.

## The API (detail)

```python
import pyarrow as pa
import streaming_parquet as sp

s = sp.create_stream(name, pa.schema([...]), archive="s3://my-bucket",
                     memory=sp.MemoryOptions(rows=200_000),
                     parquet=sp.ParquetOptions(checkpoint_seconds=15, archive_seconds=15))
row = s.get_mutable_row()            # the ring vocabulary
row.servo.pos = 100                  # struct leaves; strings; lists
s.commit()                           # visible at once; the pool does the rest
s.append(batch)                      # many rows, one C call, then the same
s.cut(label="O0019")                 # end the file; the next carries the label and
                                     # is named by its first row's commit time
s.start_parquet("O0019"); s.stop_parquet()   # parquet on and off, stream live

r = sp.connect(name, input_archive=...)   # a Stream too. In the writer's program:
                                     # the writer's ring, zero copies.
                                     # Elsewhere: a ring the writer's live feed fills.
r = sp.connect(name, input_archive=..., backfill=True)   # and the rows the writer
                                     # still holds from before the connection
r.newest_row().tv                    # one row, attribute per column
for row in r.read_cursor(): ...      # the rows this reader has not read
r.read_cursor(from_oldest=True)      # from the oldest row in memory
t = r.arrow_table(rows=1000)         # the newest 1000 rows, zero copy;
                                     # the table pins its rows until dropped
t = r.arrow_table(since=('tv', t0))  # from a time onward
view = r.duckdb_all(con)             # register once with DuckDB;
con.sql(f"select ... from {view.name}")   # every query sees current data
r.connection_state()                 # .state "streaming", or why not, and
                                     # .reason in words; None on s
r.commit()                           # ValueError: this program does not write it
```

`arrow_table()` with no selector is the rows not yet on disk. The
sequence numbers that address rows inside the library are not part of
this surface.

Deleted from v1, with no compatibility path: numpy dtypes,
`subscribe()` and the Subscriber cursor class, `connect()`,
`write_columns`, `next_row`, `Record`, `margin`, the column banks and
the CFFI transpose. Deleted from v2's first cut: `publish()` (commit
does its step), `flush_parquet` (now `cut`), `write_dict` /
`append_batch` / `append_table` (now `append`), `to_wire`, the static
timeline relation, `get_hot_relation` / `get_dynamic_relation` (now the
three `duckdb_*` views), the sequence calls and `ring` on a reader, the
`archive` field in the ticket.

**Published or internal.** A published stream (the default) has a
ticket in the archive, so other processes find it, and the live feed
serves it, so they read it. An internal stream (`publish=False`) has
neither: only code in its own process reads it, with `connect(name)` or
the `Stream` object. It can still write parquet, and its own views read
those files. `publish()` and `unpublish()` change a running stream; a
stream connected from another process at an `unpublish()` sees what it
sees when a writer closes. In `connect(name)` a stream this process writes is found first,
so a local name wins over the same name in the archive.

**Where a reader looks, and when it waits.** `connect(name)` returns at
once, and the reader looks for its writer once a second until it has
one: first among this process's own streams, then in the archive. So a
reader may start before its writer, and it finds a stream this process
creates later. It waits for a name only when the folder above the name
exists: `connect("plant/line-1/press")` waits when the archive holds anything
under `plant/line-1` (a ticket or a file) or this process has a stream
there, and a name with no folder always waits. A name in a folder that
does not exist is a wrong path, and `connect` raises `ValueError` at
once; the error names the folder. A folder is made the first time a
writer of a stream under it runs, so in a new archive the writer starts
before its readers. A reader that waits says so: one log line when the wait starts,
one warning when it has waited 30 seconds, and
`connection_state().reason` gives the reason at any time. When the writer starts again (a new run in the
ticket) the reader starts on a fresh ring, since row numbers start
again at 0. A view made on the reader before that goes on with no call
from the program: `duckdb_live` shows the new run's rows at the next
query, and `duckdb_all` the archive's rows of both runs and the new
run's rows in memory. This holds when the new run has the same columns.
When it has other columns, `duckdb_live(con)` shows them; a view with
row ids and `duckdb_all` do not, and their queries fail until the
program makes the view again. Go has the same rules: `Connect` returns the error, and
`ConnectionState().Reason` is the reason. These rules are in the stream core
(`src/core/sp.h`, THE READER), once, for both languages.

**One writer per stream.** A stream takes its writer lock the first time
it is published or starts a file, and holds it until it closes. An
internal stream with no parquet holds none, so several processes can
each have one of the same name; the second to publish it or to write
parquet is refused, with the holder named.

**Parquet on and off.** A stream writes files when it has parquet
options. Give them at `create_stream(parquet=...)` and it writes from its
first row; give none and it writes no file until a `start_parquet`.
`start_parquet(label, options)` is a mark in the stream: a new file
starts and holds the rows committed after the call. A file that is open
ends at the mark, with every earlier row in it. Rows committed while no
file was open are in no file. `options` replaces the stream's options
whole, from that file on; without it the stream uses the options it has,
or the defaults. `stop_parquet()` ends the file and keeps the options.
The ring is sized at creation, so a later row group it cannot hold is
refused. The module's `start_parquet` with options acts on every local
stream; without options it acts on the streams that have some and
leaves the others alone.

## Logging

The library logs the standard way of each language, and sets nothing up
itself.

| | Where the lines go | With nothing set up |
|---|---|---|
| Python | the loggers `streaming_parquet`, `parquet_checkpoint` and `arrow_ring` of `logging` | warnings and errors on standard error; no file |
| Go | the `*slog.Logger` given to `streaming.SetLogger` | warnings and errors on standard error, as text |
| C cores | the host. A core writes nowhere: each line comes back, with its level and the time it was made, in the `Report` of the call that made it (`src/core/report.h`), and the host logs it | — |

    import logging
    logging.basicConfig(level=logging.INFO)        # the program's own setup
    sp.log_to_file("telemetry-diag.log")           # or: the library's lines in a file

    err := streaming.SetLogger(slog.Default())      // before the first stream or reader

The levels mean the same in each language. An error is a fault that
loses or delays data. A warning is a condition someone should look at.
An info line is a milestone: a stream starts, a file is finished, the
catalog is published. Debug is detail for a person who is looking for a
fault; in Python, debug on `parquet_checkpoint` logs every S3 call with
its duration.

`sp.log_to_file(path)` adds every line at info and above from the three
Python loggers to the file, one line each with the time of day. Before
2026-11-22 the Python library always wrote `telemetry-diag.log` in the
working directory and printed its lines on standard error; a program
that wants that file now calls `log_to_file`. The DuckDB
extension writes no log lines: its faults are DuckDB errors.

## Go host (go/streaming)

The Go host binds the same C cores as this module, so the ticket,
the ownership check, the write plan, the archive state, a reader's rules
and the catalog are the same code. What it does not have yet is in the
repository README ("Not yet the same").

It works with this module: the same tickets in the archive, the same
live feed, the same files. There is no server role, only the two
calls, as here.

```go
s, _ := streaming.CreateStream("press/fieldbus", schema,
        streaming.StreamOptions{
            Archive: "/data/streams",
            Parquet: &streaming.ParquetOptions{
                CheckpointSeconds: 2}})   // nil = no files until a StartParquet
// The files go to the archive, at <archive>/streams/<name>/. An archive is a
// directory or a whole bucket ("s3://my-bucket", on the standard AWS
// credential chain). With StreamOptions.LocalDir, a directory on this
// machine's disk, the files are written there first and copied to the
// archive every ParquetOptions.ArchiveSeconds; s.ArchiveState() says how
// that goes. With no LocalDir every checkpoint goes straight to the
// archive. A stream with a local dir and no archive writes its files to
// the local dir alone.
// Memory holds two row groups: MemoryOptions.Rows and
// ParquetOptions.RowGroupRows default to 245,760 and DuckDB's 122,880;
// give one and the other follows; memory under two row groups is refused.

x, _ := s.Column("x")
row, _ := s.MutableRow(0)       // ONE goroutine writes a stream
row.SetF64(x, 1.0)
s.Commit()                      // readers see the rows at once; the
                                // stream's goroutine writes the files
// s.Append(record) writes the rows of an Arrow record batch and commits.
// A write fault shows in s.LocalDirState() or s.ArchiveState();
// s.LocalDirRowNumber() and s.ArchiveRowNumber() are the newest row in
// each place, to compare with s.NewestRowNumber() noted after a commit;
// s.MemoryState() is what memory holds, with the rows lost.
// s.StartParquet("job-19", nil) is a mark: a new file from this row on.
// Give options there to replace the stream's, or to start files on a
// stream created with none.
// s.Cut() ends the open file at the last committed row; the next row
// begins a new one. s.CutLabel("job-20") also names the next file.
// StreamOptions{Internal: true} makes a stream no other process finds
// or reads; s.Publish() and s.Unpublish() change it later.

// Connect answers a *Stream too: the same read calls, and its write
// calls return an error.
r, _ := streaming.Connect("probe/voltages", streaming.ConnectOptions{
        InputArchive: "/data/streams",
        Parquet: &streaming.ParquetOptions{},
        OutputArchive: "s3://my-bucket"}) // this program is the stream's writer there
r.WaitConnected(5 * time.Second)      // the columns are known from here
newest, ok := r.NewestRow()           // newest.F64(column)
cursor := r.ReadCursor()              // cursor.Next(): the rows not yet read
table, _ := r.ArrowTable()            // every row in memory, no copy; Release it
r.StartParquet("cal-run", nil)        // a connected stream with an OutputArchive writes files too
st := r.ConnectionState()             // st.State, st.Reason; nil on s

streaming.Close()                     // every stream of the process
```

`streaming.SetLogger(logger)` and `streaming.SetFeedAddress(":8815")`
are set before the first stream or reader.

It is built on the other two Go packages, `ring` and `pqc` (pqarrow
encodes). Archives: a directory, file:// and s3://bucket[/prefix], the same
ticket objects the Python module writes (tickets_s3.go, on the
standard AWS credential chain). Cross-language gate:
`run_go_streaming_compat.py` (hermetic file root) — Go publisher ->
Python connect() exact; Python publisher -> Go Connect exact, with the
Go side archiving to a finalized parquet file while connected, read
back exactly by pyarrow.

## Migration charter (binding)

1. No backwards compatibility. No compatibility shims, no deprecated
   aliases, no dual code paths, no parameters kept for old callers.
   The old module serves old callers until
   each daemon migrates. Migrating a daemon means rewriting its call
   sites.
2. Rework, do not rewrite. Every change starts from the working code.
   Tuned constants, guards, sleeps, and retry shapes are lessons until
   proven otherwise. Removing one requires that the new mechanism
   demonstrably covers it, or a discussion first.
3. A bug found during rework is discussed before it is fixed. A bug
   may have a purpose.

## State

- Library main carries the archive and the local dir, ownership, the ticket with
  its revision, the DuckLake catalog with dated copies, versioned
  checkpoints with the 10-minute rule, the parquet_checkpoint DuckDB
  extension (built for DuckDB 2.0.0) and its loader, and the archive
  views that follow the ticket.
- Suites: run_tests.py (66), run_worker_pool_tests.py, the Go
  compatibility gates, parquet_checkpoint's suites (format, C parity, Go
  parity, stress, S3 contract), arrow_ring's suites, and
  tests/duckdb/run_extension_tests.py (S3 with CKPT_TEST_STORE).
- In production: a machine shop's CNC and probe daemons write
  through this library.
- Open: the Go host (above); DuckDB's
  signing of the extension (a community extension) to end per-platform
  builds and the unsigned flag; V2B (the SQLite catalog; the core asks,
  the host does).
