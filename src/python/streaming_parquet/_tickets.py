"""The tickets: how a reader finds a stream, in a bucket or a directory.

A stream's ticket is one small JSON object at

    <root>/tickets/<name>.json

The publisher heartbeats it (rewrites it with a fresh `ts`); readers
poll it; a clean close deletes it. A missing ticket means "no
publisher"; a stale `ts` means "dead publisher". The ticket dict:
{"name","host","port","ts","run"}; "run" is the writer's start time
(UTC text, to the microsecond), the same value every file it writes
records as sp_run. Where the stream's files are is not in it: they
are at <root>/streams/<name>, the same name under the same root.

The archive is a whole bucket or a whole directory:

    /data/streams  or  file:///data/streams      a directory
    s3://bucket                                  S3 (boto3, standard credential chain)

No prefix inside a bucket: the layout is the archive's contents. Archive
resolution when a call names none:

    1. the STREAMING_PARQUET_ARCHIVE environment variable
    2. READS ONLY: the public demo bucket (DEFAULT_PUBLIC_ARCHIVE)

Writers never fall back to the public archive: create_stream with no archive
disables the ticket, loudly, and keeps the stream local. A misconfigured
daemon must fail visibly, never publish somewhere surprising.
"""

import getpass
import os
import threading

import parquet_checkpoint

from . import _core

DEFAULT_PUBLIC_ARCHIVE = "s3://streaming-parquet"

_lock = threading.Lock()
_archives = {}          # archive uri -> ticket backend (client reuse)

#: where a writer's lock file is, for a stream with no local dir and an
#: archive that is not a directory on this machine
DEFAULT_LOCK_DIR = os.path.join("/var/tmp", "streaming-parquet", getpass.getuser())


def resolve_archive(for_write=False):
    """The archive when a call names none: $STREAMING_PARQUET_ARCHIVE, or
    for reads the public demo bucket. Writes get None (the caller
    disables the ticket, loudly, and keeps the stream local)."""
    env = os.environ.get("STREAMING_PARQUET_ARCHIVE")
    if env:
        return env
    return None if for_write else DEFAULT_PUBLIC_ARCHIVE


def parse_archive(archive):
    """(kind, where) for an archive: ('s3', bucket) for 's3://bucket',
    ('dir', path) for a bare path or 'file://path', ('sink', obj) for a
    parquet_checkpoint sink object (tests). An archive is a WHOLE bucket or
    directory whose contents are the layout; a prefix inside a bucket is
    refused so every deployment has one shape."""
    if archive is None:
        raise ValueError("no archive")
    if not isinstance(archive, str):
        return "sink", archive
    if archive.startswith("s3://"):
        rest = archive[len("s3://"):].strip("/")
        bucket, _, prefix = rest.partition("/")
        if not bucket:
            raise ValueError(f"archive {archive!r}: no bucket in URI")
        if prefix:
            raise ValueError(
                f"archive {archive!r}: an archive is a whole bucket; {prefix!r} is a "
                f"prefix inside it. Give the bucket alone; the layout "
                f"streams/<name>/ and tickets/<name>.json is its contents")
        return "s3", bucket
    if archive.startswith("file://"):
        return "dir", archive[len("file://"):]
    if "://" in archive:
        scheme = archive.split("://", 1)[0]
        raise ValueError(
            f"archive {archive!r}: unsupported scheme {scheme!r} "
            f"(supported: s3://bucket, file://path, a bare path)")
    return "dir", archive


def parse_stream_uri(uri):
    """Split a fully-qualified stream URI into (archive, name).

    'file:///data/streams/streams/probe/voltages' ->
    ('file:///data/streams', 'probe/voltages'). A stream URI names
    the stream's archive directory, <archive>/streams/<name>/; its ticket
    is at <archive>/tickets/<name>.json. The '/streams/' segment is the
    split point.
    """
    marker = "/streams/"
    idx = uri.find(marker)
    if idx < 0:
        raise ValueError(
            f"stream URI {uri!r} has no '/streams/' segment; expected "
            f"<archive>/streams/<name>")
    return uri[:idx], uri[idx + len(marker):]


def stream_folder(archive, name):
    """The stream's folder in an archive: <archive>/streams/<name>. The
    same name under the same archive; nothing in the ticket says so. A
    path for a directory archive, a URI for a bucket archive, None for
    no archive."""
    if archive is None:
        return None
    kind, where = parse_archive(archive)
    if kind == "s3":
        return f"s3://{where}/streams/{name}/"
    if kind == "dir":
        return os.path.join(where, "streams", name)
    return f"{where.uri}streams/{name}/" if hasattr(where, "uri") else None


def _archive_for(archive):
    key = archive if isinstance(archive, str) else id(archive)
    with _lock:
        backend = _archives.get(key)
        if backend is None:
            backend = _make_backend(archive)
            _archives[key] = backend
        return backend


def _make_backend(archive):
    kind, where = parse_archive(archive)
    if kind == "s3":
        return _S3Tickets(where, "")
    if kind == "dir":
        return _DirTickets(where)
    return _SinkTickets(where)


# ---- archive operations (module face) -----------------------------------

def stale_after(ticket):
    """Seconds after its write a ticket means a dead writer. The writer
    says so in the ticket ("stale_after"), by the one rule for a dead
    writer: three of its beats, at least 30 seconds
    (parquet_checkpoint.dead_after). A ticket that does not say gets
    the rule for a writer with no beat."""
    return _core.ticket_stale_after(ticket, parquet_checkpoint.dead_after())


def _text(ticket):
    """A ticket dict as the bytes the archive holds: the stream core
    writes the text (src/core/sp.h is the ticket's spec)."""
    return _core.ticket_text(ticket).encode()


def _ticket(raw):
    """The ticket dict of the bytes the archive holds: the stream core
    reads them. It has every member the core knows, None for one the
    writer did not say; a member of the wrong kind is refused, by name
    (_core.TicketError)."""
    return _core.ticket_from_text(raw)


def put_ticket(archive, name, ticket):
    _archive_for(archive).put(name, ticket)


def get_ticket(archive, name):
    """The ticket dict, or None when no publisher has one up."""
    return _archive_for(archive).get(name)


def delete_ticket(archive, name):
    _archive_for(archive).delete(name)


def list_streams(archive):
    """Names of all streams with a ticket under the archive (sorted).
    Liveness is per-ticket (`ts`); a listed name may be stale."""
    return sorted(_archive_for(archive).list())


def has_folder(archive, folder):
    """True when the archive holds anything in the folder: a ticket under
    tickets/<folder>/ or a file under streams/<folder>/. What a reader
    asks before it waits for a name in that folder (_core.Reader)."""
    return _archive_for(archive).has_folder(folder)


class _SinkTickets:
    """Tickets as objects in a parquet_checkpoint sink (tests: FakeS3)."""

    def __init__(self, sink):
        self._sink = sink.sub("tickets")
        self._streams = sink.sub("streams")

    def put(self, name, ticket):
        self._sink.put(name + ".json", _text(ticket))

    def get(self, name):
        try:
            return _ticket(self._sink.get(name + ".json"))
        except Exception:
            return None

    def delete(self, name):
        try:
            self._sink.delete(name + ".json")
        except Exception:
            pass

    def list(self):
        return [n[:-len(".json")] for n in self._sink.list("") if n.endswith(".json")]

    def has_folder(self, folder):
        return bool(self._sink.list(folder + "/")
                    or self._streams.list(folder + "/"))


# ---- backends ---------------------------------------------------------

class _DirTickets:
    """Tickets as files under <dir>/tickets/. Atomic writes via
    rename so a poller never reads a half-written ticket."""

    def __init__(self, base):
        self._base = os.path.join(base, "tickets")
        self._streams = os.path.join(base, "streams")

    def _path(self, name):
        return os.path.join(self._base, name + ".json")

    def put(self, name, ticket):
        path = self._path(name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(_text(ticket))
        os.replace(tmp, path)

    def get(self, name):
        try:
            with open(self._path(name), "rb") as f:
                return _ticket(f.read())
        except FileNotFoundError:
            return None

    def delete(self, name):
        try:
            os.remove(self._path(name))
        except FileNotFoundError:
            pass

    def has_folder(self, folder):
        return (os.path.isdir(os.path.join(self._base, folder))
                or os.path.isdir(os.path.join(self._streams, folder)))

    def list(self):
        names = []
        for dirpath, _dirs, files in os.walk(self._base):
            for fn in files:
                if fn.endswith(".json"):
                    full = os.path.join(dirpath, fn)
                    rel = os.path.relpath(full, self._base)
                    names.append(rel[:-len(".json")].replace(os.sep, "/"))
        return names


class _S3Tickets:
    """Tickets as objects at s3://bucket/<prefix>/tickets/<name>.json
    (boto3, standard credential chain — the root only picks the
    bucket, never the credentials)."""

    def __init__(self, bucket, prefix):
        import botocore.exceptions
        from parquet_checkpoint import _s3
        self._bucket = bucket
        base = prefix.strip("/")
        self._prefix = (base + "/tickets/") if base else "tickets/"
        # a ticket is a small object: QUICK, so an unreachable bucket
        # surfaces in seconds and never stalls a start
        self._timed = _s3.timed
        self._list_keys = _s3.list_keys
        self._s3 = _s3.client(_s3.QUICK)
        self._client_error = botocore.exceptions.ClientError

    def _key(self, name):
        return self._prefix + name + ".json"

    def put(self, name, ticket):
        key = self._key(name)
        self._timed("put", key, lambda: self._s3.put_object(
            Bucket=self._bucket, Key=key, Body=_text(ticket),
            ContentType="application/json"))

    def get(self, name):
        try:
            key = self._key(name)
            obj = self._timed("get", key, lambda: self._s3.get_object(
                Bucket=self._bucket, Key=key))
        except self._client_error as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return None
            raise
        return _ticket(obj["Body"].read())

    def delete(self, name):
        key = self._key(name)
        self._timed("delete", key, lambda: self._s3.delete_object(
            Bucket=self._bucket, Key=key))

    def has_folder(self, folder):
        # one key is enough: at most two small list requests
        base = self._prefix[:-len("tickets/")]
        for prefix in (self._prefix + folder + "/",
                       base + "streams/" + folder + "/"):
            got = self._timed("list", prefix, lambda: self._s3.list_objects_v2(
                Bucket=self._bucket, Prefix=prefix, MaxKeys=1))
            if got.get("KeyCount", 0):
                return True
        return False

    def list(self):
        return [key[len(self._prefix):-len(".json")]
                for key in self._list_keys(self._bucket, self._prefix)
                if key.endswith(".json")]
