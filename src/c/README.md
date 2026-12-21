# The C sender

A C program writes a stream and sends its rows. A second process writes the Parquet files.

The sender is a host, as the Go package and the Python package are, and the smallest one. It has three parts of a writer:

- **The ring.** The program writes rows with the ring's own calls (`ar_row_begin`, the `ar_set_` calls of [`arrow_ring.h`](../core/arrow_ring.h)) and commits them with `sp_sender_commit`.
- **The live feed.** A TCP port, and a thread for each reader that is connected. The ring's core makes every message.
- **The ticket and the writer lock**, in an archive that is a directory. The ticket is written once a beat (60 seconds).

It writes no Parquet file. It has no catalog and no views, and it reads no stream. It needs no Arrow library and no S3 library: it is one C file and three of the cores' ([`Makefile`](Makefile)).

## The other process

A process in Go or Python connects to the stream with an **output archive**. There it is the stream's writer: it has the ticket, a live feed of its own, the files and the catalog. That archive can be a bucket.

```
  C sender                       receiver (Go or Python)               readers
  ring + live feed  -- rows -->  connect(input_archive=DIR,       -->  connect(input_archive=BUCKET)
  ticket in DIR                          output_archive=BUCKET)        the archive views
                                 files, catalog, ticket in BUCKET
```

The readers connect to the receiver, so they need no path to the sender. The receiver finds the sender by the ticket in the directory. On another machine it reads that directory (a shared file system), or it gets a direct ticket: the sender's address and `sp_sender_port`.

A receiver that starts again while the sender runs on asks the sender for the row after the rows its output archive holds, and its files go on from there: no row twice, and none missed while the sender's ring still holds them. For that the receiver finds the sender by the ticket in the directory, which names the sender's run; a direct ticket names no run, and such a receiver begins at the sender's next row. A reader with `backfill=True` (Go: `Backfill: true`) gets the rows the sender still holds from before its connection.

## The calls ([`sp_sender.h`](sp_sender.h))

```c
SpSender *sender;
Report report;
sp_sender_open("plant/line-1/press", &schema, 100000, NULL, "/data/streams", &sender, &report);
ArRing *ring = sp_sender_ring(sender);
int32_t tv = ar_leaf_index(ring, "tv");

ar_row_begin(ring, NULL, &report);        /* a row */
ar_set_f64(ring, tv, 0.25, &report);
sp_sender_commit(sender, NULL, &report);  /* readers get it */

sp_sender_close(sender);
```

Each call that can fail answers a status, and the reason is in the `Report` ([`report.h`](../core/report.h)). [`sender_example.c`](sender_example.c) is a whole program.

## What the program's thread does

In a row and its commit, the program's thread takes no lock of this library and allocates nothing. `ar_row_begin` takes the ring's pin lock for a moment. A commit makes no system call while no reader's thread sleeps. When one sleeps, the commit writes one byte to a pipe to wake it. The reader's thread copies the rows from the ring and writes them to its socket; a slow reader does not hold the program's thread (the margin of `arrow_ring.h`).

The library's own threads write their log lines to stderr.

## Tests

`python3 tests/c_sender/run_tests.py` builds the example program and reads its stream with the Python package and the Go package, in a chain with an output archive, and under AddressSanitizer, UBSan and ThreadSanitizer.
