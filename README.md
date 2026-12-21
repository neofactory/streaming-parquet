# streaming-parquet

**Stream-first Parquet: write rows as they arrive, read them while the file is still open—no brokers, no ETL.**

```python
s = sp.connect("plant/voltages", input_archive="s3://my-bucket")
view = s.duckdb_all(con)                  # register once
con.sql(f"SELECT ... FROM {view.name}")   # archive + open file + live memory
```

Write live streams directly into big, query-ready Parquet row groups while local and remote readers access new rows in milliseconds. Query memory and archive together as one table. No more trade-offs between row group size, latency, and crash loss:

- **Big row groups** — standard `.parquet` files on disk or S3, fast to query with any tool
- **Millisecond live access, anywhere** — read zero-copy in-process or stream immediately to other processes and machines
- **Small data-loss window** — safe through a crash in seconds while files are still open
- **One query** — query the coldest archive right up to the latest committed row in one DuckDB view

## How it works

- **Parquet checkpointing (`parquet_checkpoint`):** Periodically write a small checkpoint footer alongside the in-progress Parquet file. Read them together before the file is complete, or recover into a standard Parquet file.
- **Arrow ring buffer (`arrow_ring`):** Write into a zero-copy, recycling column-major buffer in memory. Committed rows are immutable while pinned.
- **The live feed:** A remote reader connects to the writer and is sent each commit's rows into a local ring, using the archive for discovery with no broker.
- **DuckDB integration:** Query live data plus the archive in one SQL view. Each query sees the latest data when it starts. During queries, DuckDB pins ring spans for under a millisecond.

`streaming_parquet` ties these pieces together over shared C cores with thin bindings in Python and Go, plus a DuckDB extension. `arrow_ring` and `parquet_checkpoint` also stand on their own.

## Quick look

```python
import pyarrow as pa
import duckdb
import streaming_parquet as sp

ARCHIVE = "s3://my-bucket"  # or a directory on a shared volume

schema = pa.schema([
    pa.field("tv", pa.float64(), nullable=False),
    pa.field("volts", pa.float32(), nullable=False),
])

# Writer (any process)
s = sp.create_stream(
    "plant/voltages",
    schema,
    archive=ARCHIVE,
    local_dir="/data/streams",   # optional: written here first, then archived
    parquet=sp.ParquetOptions(checkpoint_seconds=15, archive_seconds=60),
)
row = s.get_mutable_row()
row.tv, row.volts = 1732200000.0, 24.1
s.commit()

# Reader (same process, another process, or another machine): the same class
r = sp.connect("plant/voltages", input_archive=ARCHIVE)
latest = r.newest_row()                                      # millisecond live read

con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
view = r.duckdb_all(con)                                     # register once
con.sql(f"SELECT avg(volts) FROM {view.name}").fetchall()    # archive + open file + memory
```

## Architecture at a glance

```text
  Writer ──► arrow_ring (hot memory) ──► the live feed (a socket) ──► Remote readers
                  │
                  ▼ (async, off the write thread)
        parquet_checkpoint (open file: immutable chunks + versioned .ckpt footer)
                  │
                  ▼ (assembled once on cut, close, or recovery)
         standard .parquet + DuckLake catalog ◄── DuckDB (duckdb_all view)
```

Everything lives under one **archive**: a whole S3 bucket, or a directory (a shared volume, a local disk):

```text
<archive>/
  tickets/<name>.json                  # publisher discovery + current state
  streams/<name>/<stamp>.parquet       # finished standard Parquet files
  streams/<name>/<stamp>.<v>.ckpt      # versioned checkpoints (open files)
  streams/<name>/<stamp>.chunks/       # immutable pieces of open files
  streams/<name>/catalog.sqlite        # per-stream catalog of finished files
```

A stream can also have a **local dir**: a directory on the writer's own disk. With one, every checkpoint is written there first, and the local dir is copied to the archive every `archive_seconds`. The writer keeps running through an outage of the archive and catches up after it. With none, every checkpoint goes straight to the archive.

| | Without a local dir | With a local dir |
|---|---|---|
| A crash of the program loses at most | `checkpoint_seconds` | `checkpoint_seconds` |
| The loss of the machine loses at most | `checkpoint_seconds` | `archive_seconds` |
| Other machines see the archive behind by at most | `checkpoint_seconds` | `archive_seconds` |
| The archive cannot be reached | rows wait in memory, and are lost when it is full | rows are written in the local dir, and archived later |

A `cut()` ends the open file and archives it at once: it does not wait for the interval.

## Glossary

### Concepts

| Term | Meaning |
|---|---|
| **Stream** | A named, Arrow-schema sequence of rows with one writer and any number of readers. Also the one object of the API (`Stream`): a program writes a stream (`create_stream`) or reads it (`connect`), and both calls return the same class with the same read calls. |
| **Archive** | A whole S3 bucket or a directory, where readers find a stream: it holds the tickets, the open checkpoints, the finished `.parquet` files, and the catalogs. No broker needed. "To archive" is to copy rows there. |
| **Input archive / output archive** | The two archives of a `connect` call. The input archive is the archive the stream is in: the reader finds the stream's writer by the ticket there. The output archive is optional: a second archive where the reader is the stream's writer. From its first connection the reader publishes the stream there as a writer does (its own ticket, its own live feed, files, catalog), with the row numbers and the run that the first writer gave the rows. So one process can write rows and serve them with no file work, and a second process writes the files. One writer for a stream in each archive: the input archive is refused as the output archive. |
| **Local dir** | A directory on the writer's own disk (`local_dir=`). When a stream has one, its files are written there first and copied to the archive every `archive_seconds`. |
| **Ticket** | Small JSON file in `<archive>/tickets/<name>.json` advertising the live writer, the port of its live feed, open checkpoints, and catalog version. Its members are listed in `src/core/sp.h`. Until 2026-12 a writer sent its live rows by Arrow Flight and its ticket had `port`; a writer now has `feed_port`, and `port` is null. A reader and a writer on two sides of that change exchange no live rows (the reader's connection state says why); the files and the archive views are the same for both. A reader also takes the names three members had before 2026-12 (`stored_row`, `stored_at`, `upload_seconds`), so it reads the ticket of an older writer; those names are read until 2027-12-04. |
| **Live feed** | How a writer sends its newest rows to the readers connected to it: messages on a TCP socket at the ticket's `feed_port`, one for each commit when the reader keeps up. The ring's C core makes and reads the messages (`src/core/arrow_ring.h`, THE LIVE FEED). |
| **Published / internal** | A published stream has a ticket and is served by the live feed, so other processes find and read it. An internal stream has neither: only its own process reads it. |
| **Run** | One life of a stream's writer, named by its start time. A row is identified by its run and its row number in that run; it keeps both in an output archive. |
| **Ring** | Fixed-size, recycling column-major buffer (`arrow_ring`) holding recent rows in memory for zero-copy Arrow reads. |
| **Span / Pin** | A contiguous range of committed rows in the ring. Readers pin a span to keep those rows immutable until released. |
| **Checkpoint** | Immutable, versioned footer (`.ckpt`) indexing the written pieces of an in-progress file. Costs only the new rows since the previous checkpoint. |
| **Assembly** | Combining an in-progress file's chunks and checkpoint footer into a standard `.parquet` file (server-side multipart copy on S3). Closing and crash recovery use the same step. |
| **Cut** | End the open file at the last committed row and archive it at once; the next row begins a new file. No row is skipped or written twice. |
| **Seam** | The exact row boundary where `duckdb_all` switches from the files in the archive to live memory—no gaps, no duplicates. |
| **Cursor** | The next row to go somewhere. A stream has four, and each is "the next row to": be read by the program (read cursor), be written to a file (file cursor), reach the local dir (local dir cursor), reach the archive (archive cursor). The file cursor is never behind the local dir cursor or the archive cursor; the read cursor is independent of the other three. |
| **Read cursor** | The next row a program reads from a stream's memory (`read_cursor()`). Each read cursor keeps its own place. A new one begins at the current row; `from_oldest=True` begins at the oldest row in memory. Where it begins is evaluated once, when the stream is streaming: at once when it is, else at the moment it next is. |
| **File cursor** | The next row to be written to a file. It is the running process's own number: the rows before it are in a written piece of a file or in a checkpoint. |
| **Local dir cursor** | The next row to reach the local dir, for a stream that has one: `get_local_dir_row_number()` + 1. |
| **Archive cursor** | The next row to reach the archive: `get_archive_row_number()` + 1. The ticket holds it (`archived_row`), and after a restart the catalog's files give it again: a connected stream with an output archive that starts again while its writer runs on writes its files from there. |
| **Backfill** | The rows a writer still holds in memory from before a reader connected. `connect(backfill=True)` asks for them. |
| **Live row** | The writer's next row at the moment a reader's connection was made. The rows before it are the backfill. A read cursor made while the stream is not streaming begins at it. |
| **Streaming** | The state of a connected stream that is connected to its writer and has in memory every row up to the live row: the rows from before the connection that it asked for (a backfill; after a lost connection, the rows of the outage). `connection_state().state` says it. Before a stream first streams a run, the program sees no row of that run. |
| **Catalog** | Per-stream DuckLake catalog in a SQLite file (`catalog.sqlite`) indexing finished `.parquet` files with min/max stats for file skipping. |

### Methods

These are the Python names. Go has the same concepts: see [Python and Go: the same shape](#python-and-go-the-same-shape).

**Module**
- `create_stream(name, schema, archive, local_dir, memory, parquet, publish)` — create and own a stream (one writer per stream). Returns a `Stream`. `parquet=None` writes no files until a `start_parquet`; `publish=False` makes an internal stream.
- `connect(name, input_archive, memory, columns, output_archive, parquet, backfill)` — connect to a stream for reading. Returns a `Stream` too: the same read calls, and its write calls are an error. In the program that writes the stream it reads the writer's ring in place, with no copy; else the writer's live feed sends the rows. A stream connected before its writer starts waits for it; a path whose folder does not exist is an error at once. A reader that loses its connection asks for the row after the rows it has when it connects again, so it has no gap when the writer still holds those rows. With `output_archive`, the connected stream is the stream's writer in that second archive. A reader asks its writer for the earliest row that anything in its process needs: by default the writer's next row; with `backfill=True` the rows the writer still holds in memory from before the connection, as far back as it has them (they are in the reader's memory for `arrow_table()` and the views; a read cursor still begins at the current row). The stream is streaming only when those rows are in memory: until then the program sees no row of the run, `connection_state().reason` says how many rows are to come, and a reader with an output archive has not published its stream. `backfill=True` needs a writer whose library sends its live row: an earlier one is refused, and `connection_state().reason` says so.
- `list_streams(archive)` — list stream names with a ticket in the archive.
- `create_playback_stream(name, parquet_path, ...)` — replay a recorded `.parquet` file as a live stream.
- `cut(label)` / `start_parquet(label, options)` / `stop_parquet()` — roll, start, or pause the writing of files across all local streams.
- `log_to_file(path)` — write the library's log lines to a file (see [Logging](#logging)).
- `close()` — flush, finish open files, and stop serving the live feed.

**Options**
- `MemoryOptions(rows)` — how many rows the ring holds. Default: two row groups.
- `ParquetOptions(checkpoint_seconds, row_group_rows, row_group_seconds, archive_seconds, compression, catalog_copy_seconds)` — how the files are written. Where they go is the archive and, when given, the local dir.

**Writing (a `Stream` from `create_stream`; an error on a connected stream)**
- `get_mutable_row(block_s)` / `commit()` — fill one row directly in ring memory and publish it; slow work (the live feed, the files, S3) runs asynchronously.
- `append(rows)` — bulk-ingest a PyArrow `RecordBatch`, `Table`, or `dict`.
- `wire_map(entries)` / `from_wire(wmap, frame)` — scatter packed binary frames directly into ring columns in one C call.
- `cut(label)` / `start_parquet(label, options)` / `stop_parquet()` — roll to a new file (with optional filename label), or turn the writing of files on and off while keeping the stream live. A cut archives the file it ends at once. `start_parquet` is a mark in the stream: the new file holds the rows committed after it.
- `publish()` / `unpublish()` — make the stream published or internal while it runs.

**A connected stream with an output archive** (connected with `output_archive`)
- From its first connection the stream is published in the output archive: a ticket that names this process, and this process's live feed. A reader of the output archive connects to this process, not to the first writer. When the first writer starts again, the stream in the output archive closes and a new one begins with the new run.
- `start_parquet(label, options)` / `stop_parquet()` / `cut(label)` — the same calls, for the rows the connected stream receives. The files go to `<output_archive>/streams/<name>/` with their catalog, and keep the first writer's run and row numbers. With no `output_archive` the three calls are an error.
- A connected stream with `parquet=` that starts again while its writer runs on goes on from its archive cursor: when the output archive holds rows of the writer's run already, it asks the writer for the row after them, and its files continue there. No row is in the files twice. Rows the writer's live feed no longer gives are a hole in the files, counted in `memory_state().lost_rows` and said in the log; the writing goes on. With no rows of the run in the output archive, the files begin at the first row received. A `start_parquet()` later is a mark: the file begins at the current row.
- `publish()` / `unpublish()` / `published` — as on a stream this program writes, for the stream in the output archive.
- `archive_state()` / `get_archive_row_number()` — the state of the output archive, and the newest row in it.
- A process serves one stream of a name on its live feed: a stream that this process writes is connected with an output archive from another process.

**Reading (every `Stream`)**
- `newest_row()` — read the latest committed row in memory.
- `read_cursor(since, columns, from_oldest)` — a read cursor: iterate the rows not read yet (or grab them as an Arrow table with `.arrow_table()`). It begins at the current row; `from_oldest=True` begins at the oldest row in memory, and `since=(column, value)` at the first row at or after that value. Where it begins is evaluated once, when the stream is streaming: at once when it is now, else at the moment it next is, and until then the read cursor gives no row. A read cursor that waited begins by the same three rules; its current row is the live row, so it gives every row committed from the connection on. Each read cursor keeps its own place. Until 2026-12 the call was `cursor()`.
- `arrow_table(columns, rows, since)` — zero-copy PyArrow `Table` over memory.
- `duckdb_live(con)` — live DuckDB view over memory only: at most the
  newest three quarters of the ring's capacity (a query does not hold the
  rows the writer reuses next).
- `duckdb_archive(con)` — live DuckDB view over the finished and in-progress files in the archive.
- `duckdb_all(con)` — unified DuckDB view across the archive's finished files, its open checkpoints, and live memory.
- `row_ids=True` on any of the three views adds two columns that identify a row for good: `sp_run_start_time` and `sp_run_row_number`.

**Health & status**
- `local_dir_state()` / `archive_state()` / `memory_state()` — one state for each place the rows can be: a write fault in the local dir, a fault or a backlog (`not_archived`) of the archive, and what memory holds (with `lost_rows`). A state is `None` when the stream has no such place.
- `get_newest_row_number()` / `get_local_dir_row_number()` / `get_archive_row_number()` — the number of the last row committed, of the newest row in the local dir, and of the newest row in the archive. A program that must acknowledge its input only when the row is safe compares them.
- `get_in_progress_parquet_file()` — the name of the file open right now, or `None`.
- `connection_state()` — a connected stream's link to its writer: `state` (`"streaming"`: connected, with the rows from before the connection that the reader asked for in memory; or why not: `"no-ticket"`, `"waiting"`, `"connecting"`, `"reconnecting"`, `"archive-unreachable"`, `"closed"`) and `reason`, the same in plain words. `None` on a stream this program writes.

## Python and Go: the same shape

The rule: the two languages have the same concepts, the same words and the same defaults. Only the customs of each language differ (`snake_case` and keyword arguments in Python; `CamelCase`, option structs and returned errors in Go). The rules themselves are written once, in the C cores, so the two cannot decide differently.

| Concept | Python (`import streaming_parquet as sp`) | Go (`.../src/go/streaming`) |
|---|---|---|
| The archive | `archive=` on each call, else `$STREAMING_PARQUET_ARCHIVE` | `Archive:` in the options of each call, else `$STREAMING_PARQUET_ARCHIVE` |
| The one object | `Stream`, from `create_stream` and from `connect` | `*Stream`, from `CreateStream` and from `Connect` |
| Create a stream | `sp.create_stream(name, schema, ...)` | `streaming.CreateStream(name, schema, StreamOptions{...})` |
| Rows kept in memory | `memory=sp.MemoryOptions(rows=n)` | `Memory: &MemoryOptions{Rows: n}` |
| Parquet options | `parquet=sp.ParquetOptions(...)`; `None` = no files | `StreamOptions.Parquet *ParquetOptions`; `nil` = no files |
| Where the files go | the archive; with a local dir, there first and then the archive | the same |
| The local dir | `local_dir=` (a directory; not given = none); `ParquetOptions(archive_seconds=)` | `LocalDir:` (`""` = none); `ParquetOptions{ArchiveSeconds:}` |
| Dated copies of the catalog | `ParquetOptions(catalog_copy_seconds=)`; `None` = none | `ParquetOptions{CatalogCopySeconds:}`; negative = none |
| Published or internal | `publish=True`; `s.publish()`, `s.unpublish()` | `StreamOptions.Internal`; `s.Publish()`, `s.Unpublish()`, `s.Published()` |
| Write a row | `row = s.get_mutable_row()`; `row.x = 1.0`; `s.commit()` | `row, err := s.MutableRow(block)`; `row.SetF64(x, 1.0)`; `s.Commit()` |
| A column, for the Go setters and getters | the attribute `row.x` | `x, err := s.Column("x")` |
| Write many rows | `s.append(table)` | `s.Append(record)` |
| Packed binary frames | `s.wire_map(entries)`; `s.from_wire(m, frame)` | `s.WireMap(entries)`; `row.FromWire(m, frame)` |
| End the file and archive it, begin the next | `s.cut(label)` | `err := s.Cut()`; `err := s.CutLabel(label)` |
| Parquet on and off | `s.start_parquet(label, options)`; `s.stop_parquet()` | `s.StartParquet(label, options)`; `s.StopParquet()` |
| The state of the local dir, the archive and memory | `s.local_dir_state()`; `s.archive_state()`; `s.memory_state()` | `s.LocalDirState()`; `s.ArchiveState()`; `s.MemoryState()` |
| The last row committed, the newest row in the local dir, the newest row in the archive | `s.get_newest_row_number()`; `s.get_local_dir_row_number()`; `s.get_archive_row_number()` | `s.NewestRowNumber()`; `s.LocalDirRowNumber()`; `s.ArchiveRowNumber()` |
| The file open right now | `s.get_in_progress_parquet_file()` | `s.InProgressParquetFile()` |
| Connect to a stream, to read it | `s = sp.connect(name, input_archive=...)` | `s, err := streaming.Connect(name, ConnectOptions{InputArchive: ...})` |
| The rows the writer still holds from before the connection | `backfill=True` | `Backfill: true` |
| A write call on a connected stream | raises `ValueError` | returns an error |
| A connected stream that is the stream's writer in a second archive | `output_archive=`, `parquet=`; then `s.start_parquet`, `s.stop_parquet`, `s.cut`, `s.publish`, `s.unpublish`, `s.archive_state`, `s.get_archive_row_number` | `OutputArchive:`, `Parquet:`; then `s.StartParquet`, `s.StopParquet`, `s.Cut`, `s.CutLabel`, `s.Publish`, `s.Unpublish`, `s.ArchiveState`, `s.ArchiveRowNumber` |
| Read rows (every stream) | `s.newest_row()`; `s.read_cursor()`; `s.arrow_table()` | `s.NewestRow()`; `s.ReadCursor()`; `s.ArrowTable()`, `s.ArrowTableNewest(rows)` |
| A read cursor from the oldest row in memory | `s.read_cursor(from_oldest=True)` | `s.ReadCursor(streaming.ReadCursorOptions{FromOldest: true})` |
| One value of a row | `row.x` | `v, null, err := row.F64(x)` |
| A connected stream's link to its writer, and why it is not streaming | `s.connection_state()`: `.state`, `.reason`; `None` on a stream this program writes | `s.ConnectionState()`: `.State`, `.Reason`; `nil` on a stream this program writes |
| Wait until a connected stream first streams | poll `s.connection_state().state` | `s.WaitConnected(timeout)` |
| DuckDB views | `duckdb_live`, `duckdb_archive`, `duckdb_all` | none: a Go program queries the archive with DuckDB directly |
| List the streams | `sp.list_streams(archive)` | `streaming.ListStreams(archive)` |
| Log lines | logger `streaming_parquet`; `sp.log_to_file(path)` | `streaming.SetLogger(logger)`, a `*slog.Logger` |
| Close | `s.close()`; `sp.close()` | `s.Close()`; `streaming.Close()` |

The same in both, because one C core decides it:

- **The ticket**: its members, its text, and the rule that calls a writer dead.
- **One writer per stream**: the writer lock and the message that names its holder.
- **When a write is due**: row groups by rows or by seconds, checkpoints by seconds.
- **What the archive holds**: which files are unfinished, which checkpoints are kept and for how long.
- **A reader's rules**: wait for a writer, refuse a path whose folder does not exist, say why it is not streaming.
- **The cursors**: the row a reader asks its writer for, where a new read cursor begins, and where the files of a connected stream with an output archive go on.
- **The catalog**: `catalog.sqlite`, written by the same C code from either language, and when a dated copy of it is due.
- **Checkpoint versions**: their names, and when a replaced one is deleted with the objects only it named.
- **The copy from a local dir to the archive**: what is sent, in which order, what is deleted, the steps that end a file, and what a start does with a file an earlier run left.
- **Defaults**: a row group of 122,880 rows, a ring of two row groups, zstd level 9, a file cut at 256 MB.
- **File formats**: a Python reader reads a Go writer's stream and the reverse; the test suite runs each against the other.

Not yet the same (each of these is a difference in words or in reach, not in the data in the archive):

- **Published**: Go's option is `Internal` (the reverse sense of `publish`).
- **Views**: Go has none.
- **A row's number**: Go's rows have `RowNumber()`; Python's rows do not show it.
- **Rows from a value on**: Python's `read_cursor` and `arrow_table` take `since=(column, value)`; Go's do not.
- **One flat row from a dict**: Python's `append` takes one; Go has no such form.
- **The live feed's address**: Go has `streaming.SetFeedAddress`; Python always takes a free port.

## The C cores

Three cores in C11 hold the rules, and each header is its specification:

| Core | Header | What it decides |
|---|---|---|
| The ring | `src/core/arrow_ring.h` | Rows in memory: slots, commits, pins, record sets as Arrow. |
| The checkpoint format | `src/core/pqc.h` | The bytes of a checkpoint and of the objects of an open file; checkpoint versions; the copy of a file from a local dir to an archive; the assembly of a finished file from its checkpoint (which version, the checks, the order of the deletes); the parts of a multipart assembly in a bucket. |
| The stream's rules | `src/core/sp.h` | The ticket, ownership, when a write is due, what the archive holds, a reader's and a view's rules, the catalog. |

A core does no input and no output, calls no function of its host, and never waits. A call returns a status; the reason for a failure and the lines for the host's log come back in a `Report` the caller passed ([`src/core/report.h`](src/core/report.h)). The host (Python, Go, the C sender, the DuckDB extension) does the files, the network, the waiting and the logging. A test reads the three headers and holds them to this rule (`tests/core/run_header_tests.py`).

## Logging

The library logs the way each language does, and never prints by itself.

- **Python**: the standard `logging` module, loggers `streaming_parquet`, `parquet_checkpoint` and `arrow_ring`. No handler and no file by default. `sp.log_to_file(path)` writes INFO and above to a file; `$STREAMING_PARQUET_DIAG_LOG` does the same at import.
- **Go**: `streaming.SetLogger(logger)`, a `*slog.Logger`, before the first stream or reader. With none, warnings and errors go to standard error.
- **The C cores**: no output. Their lines reach the host's log through the `Report`, each with the time the core made it. A line made on a writer's thread is logged by another thread.

## Install

Python 3.11+. One distribution, `streaming-parquet`, holds the three packages; it depends on pyarrow and cffi. Extras: `duckdb` (the views) and `s3` (boto3: `S3Sink`, `s3://` archives). A uv project depends on a checkout like this:

```toml
dependencies = ["streaming-parquet[duckdb]"]

[tool.uv.sources]
streaming-parquet = { path = "../streaming-parquet", editable = true }
```

The packages load the C cores as libraries. `pip install` builds them with `make` and the system C compiler. SQLite's source is part of the stream core (`src/core/sqlite3.inc`, compiled inside the catalog core), so no SQLite of the system is needed or used. In a checkout or an editable install, each package builds its library from `src/core/` into its own directory the first time it is imported, so that directory must be writable.

Go: module `github.com/neofactory/streaming-parquet/src/go`, packages `ring`, `pqc` and `streaming`, built with cgo over checked-in copies of the same cores.

## Layout

- `src/core/` — the three C cores, `report.h`, their C tests and one Makefile
- `src/python/` — the Python packages, each with its own README: [`arrow_ring`](src/python/arrow_ring/README.md), [`parquet_checkpoint`](src/python/parquet_checkpoint/README.md), [`streaming_parquet`](src/python/streaming_parquet/README.md)
- `src/go/` — the Go module (`src/go/sync_core.py` copies the cores into it)
- `src/c/` — the [C sender](src/c/README.md): a C program writes a stream and sends its rows, and a second process writes the files
- `src/duckdb/` — the [DuckDB extension](src/duckdb/README.md) that reads unfinished files; `python3 -m streaming_parquet.install_extension` puts GitHub's build of it on a machine
- `tests/` — the Python test scripts: unit, stress, and each language against the other
- `docs/` — [what a checkpoint costs](docs/checkpoint-cost.md), [failure modes](docs/failure-modes.md)

## Status & License

Active development (pre-1.0). The rules are in the shared C cores, and Python and Go bind them. See [docs/checkpoint-cost.md](docs/checkpoint-cost.md) for measured checkpoint write amplification across row rates.

Apache License 2.0 ([LICENSE](LICENSE)). The build scaffolding in `src/duckdb/` comes from DuckDB's extension template, under its MIT license ([src/duckdb/LICENSE](src/duckdb/LICENSE)).
