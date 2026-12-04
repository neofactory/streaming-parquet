# TODO

Status recorded 2026-08-27.

## Done recently (all committed, pushed, suites green)

- **Discovery migration**: MQTT is gone from v2 entirely. Tickets are
  JSON objects at `<root>/streams/<name>.json` (file:// and s3://
  backends); root resolution: call site > `set_root()` >
  `$STREAMING_PARQUET_ROOT` > public bucket (reads only). Go:
  `Config.Root`; paho dependency dropped both languages.
- **Failure-modes ledger closed**: publisher-restart epoch ID in the
  ticket (feeder resyncs on a fresh ring, loudly); recovery at start refuses
  checkpoints touched <30 s ago (mtime = liveness); `Stream.close()`
  unregisters its name; unregister ends subscriber do_gets; unclean
  exit no longer hangs (`threading._register_atexit`); malformed wire
  metadata drops the connection; `first_seq < -1` refused in the core;
  archive seq-overlap detected loudly.
- **CheckpointFile (virtual file)**: `CheckpointReader.open()` — the
  live checkpoint as a read-only seekable file object. Stock
  pyarrow/pandas read live files; column pruning reaches storage
  (byte-metered in tests). `live_file(path)` convenience.
- **DuckDB extension (src/duckdb/)**: `parquet_checkpoint` →
  stock `read_parquet()` over live checkpoints. Bare local `.ckpt`
  claimed by suffix; scheme'd paths wrapped as `pqc://s3://…` (first
  claimer wins in DuckDB's filesystem dispatch and order is
  unknowable, so the marker makes it unambiguous; raw bytes flow
  through httpfs etc.). Shared fuzz-tested C parser (pqc.c). 8/8.

## Open — needs Paul's decision

- **Track A (restart continuation), PARKED**: subscriber continuing
  across publisher restarts on one continuous local count (v1-style
  drain-and-continue) instead of today's fresh-ring resync; file
  open-timestamps as run identity; lifecycle test suite (connect
  before create, dead-ticket revive, restart storms, v1-via-bridge).
  Paul: not settled — wants the Iceberg/DuckLake higher-order
  discussion first. Settled so far: catalog lists closed files only;
  checkpoint stays outside it; run identity by start timestamp (not
  random UUID); rows scoped per run only for the live seam
  (`sp_base_seq` = one anchor per file); restarted publisher = new
  file, never continue the old one.
- **Orphan rows after a publisher crash**: the last seconds may exist
  only in subscribers' rings — no archive file will ever hold them.
  What should a subscriber's history view claim? Could a subscriber
  contribute them back? (Complicated; raised 2026-08-24.)
- **R2 chunk sizing**: R2 multipart requires all parts equal size
  except the last; our chunks are variable (cut at whole row groups).
  Approach settled 2026-08-27: cut parts at a fixed size S, splitting
  row groups across part boundaries. No padding mode — a row group
  larger than S must split anyway, so splitting machinery is required
  regardless and padding wastes ~half a row group per part forever in
  the archived file. Splitting leaves the final object byte-identical
  to whole-row-group cutting, so the format is unchanged; the cutting
  rule is transport-only. assemble() then works as spec'd on R2 (all
  copied ranges = S except the last). Open: do fixed cutting on R2
  only or on both backends — one code path vs. a cutting rule readers
  of the code won't expect. Verify the equal-parts rule (including
  UploadPartCopy) with run_s3_contract.py against a real R2 bucket
  (needs the Cloudflare account — Paul at the keyboard).
- **A writer with restricted privileges in the archive** (raised
  2026-11-28; ideas, not a plan). Today a writer needs put, get, list
  and delete in its bucket. A capture process should hold the least it
  can.
  - **Certain: the features are chosen explicitly.** What a writer
    does without (no delete, no list, no read) is a parameter the
    caller gives. The library never finds out from a refused call and
    falls back: a refused call that the parameters did not announce is
    an error. So the caller and the role say the same thing, and a
    wrong role shows at once.
  - What each permission is for today. Put: the objects of a file, its
    checkpoint versions, the finished file, the ticket, the catalog.
    Get: the ticket (who owns the stream), the catalog, a checkpoint
    at start, and the assembly of a file (a copy of its own objects
    needs read on the source). List: what an earlier run left, the
    checkpoint versions and objects to delete, the finished files for
    the catalog. Delete: a file's objects after its assembly, and old
    checkpoint versions.
  - With no code: a role limited to the writer's own prefixes; bucket
    versioning on and no permission to delete versions, so that a
    delete or an overwrite by the writer can be undone.
  - No list: the writer knows most names (the ticket names the
    unfinished files, a checkpoint names its objects, the local dir has a
    copy). Lost: finding the objects a crashed run sent that no
    checkpoint names. The catalog's source of truth would be the
    ticket and not the folder. Without list, S3 answers "forbidden"
    for an object that is not there: absent and not permitted look the
    same.
  - No delete: objects and old versions stay until something else
    removes them (a cleaner process with more rights; a lifecycle rule
    cannot tell an object still needed from one that is not).
  - Write only: a new stream at each launch, with the launch time in
    its name. No ownership check (nobody else has the name); the
    ticket and catalog need no read (the writer made every version).
    The assembly moves: a cleaner process does it, or the writer sends
    the finished file whole from the local dir (the bytes twice). After a
    crash the last file stays unfinished until the cleaner ends it.
    The cost is on the reader's side: a stream is then a family of
    names, one for each launch.
  - To check: a bucket policy that refuses a put over an existing
    object. Objects, checkpoint versions and finished files are each
    written once; only the ticket and the catalog are written again.

## Open — agreed direction, not yet built

- **assemble() as a named module**: spec the four-item contract
  (endpoint, credentials, dest, [(source, offset, length)]). Homes:
  our sinks (exists); later a `checkpoint_finalize()` SQL function in
  the DuckDB extension using DuckDB secrets + a minimal sigv4 signer
  (~300 lines, no httpfs dependency — extensions can't share code);
  eventually an httpfs upstream PR once there's a public consumer.
- **Small-row-group torture test**: thousands of one-row groups vs
  5 MB chunks — data-region residency assertions, checkpoint-cost
  growth curve, reads mid-churn. Capability exists and is covered
  incidentally; the dedicated test isn't.
- **Warm tier of the relation via the extension** (optional): the
  Python relation's checkpoint piece could become
  `read_parquet('….ckpt')` instead of assemble-in-Python — makes the
  extension a dependency of the relation path, Paul's call.
- **Format spec**: checkpoint object layout, the virtual-file offset
  mapping, `.ckpt` suffix convention, ticket schema, version field
  (must land before first public byte), trust model for connecting to
  third-party streams.
