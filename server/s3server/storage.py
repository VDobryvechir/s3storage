"""Object storage on a directory tree.

`<root>/<bucket>/<key>` is a normal file whenever the key can be represented
faithfully by the file system. Keys that cannot (illegal characters, "a" next to
"a/b", names differing only by case on Windows, "folder/" markers, ...) live in
`<root>/.s3server/blobs`, as do non-current versions. An SQLite database in the
same folder holds metadata. Files added or edited by other programs are picked
up automatically; they simply have no stored metadata.
"""
import hashlib
import heapq
import io
import json
import logging
import mimetypes
import os
import re
import shutil
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from .errors import S3Error

log = logging.getLogger("s3server")

WINDOWS = os.name == "nt"
CHUNK = 1024 * 1024
SYNC_EVERY = 64 * CHUNK
MAX_WINDOWS_PATH = 240
BUCKET_NAME = re.compile(r"(?!\d+\.\d+\.\d+\.\d+$)(?!.*\.\.)[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
RESERVED = re.compile(r"(con|prn|aux|nul|com[0-9¹²³]|lpt[0-9¹²³]|conin\$|conout\$) *(\..*)?", re.I)
ILLEGAL = re.compile(r'[<>:"/\\|?*\x00-\x1f]')

SCHEMA = """
CREATE TABLE IF NOT EXISTS buckets(
  name TEXT PRIMARY KEY, created REAL NOT NULL, versioning TEXT, cors TEXT, tags TEXT);
CREATE TABLE IF NOT EXISTS objects(
  bucket TEXT, key TEXT, version_id TEXT NOT NULL, size INTEGER NOT NULL, mtime_ns INTEGER NOT NULL,
  etag TEXT NOT NULL, meta TEXT NOT NULL, blob TEXT, PRIMARY KEY(bucket, key));
CREATE INDEX IF NOT EXISTS objects_blob ON objects(bucket, key) WHERE blob IS NOT NULL;
CREATE TABLE IF NOT EXISTS versions(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, bucket TEXT, key TEXT, version_id TEXT NOT NULL,
  delete_marker INTEGER NOT NULL, size INTEGER NOT NULL, mtime_ns INTEGER NOT NULL,
  etag TEXT NOT NULL, meta TEXT NOT NULL, blob TEXT);
CREATE INDEX IF NOT EXISTS versions_key ON versions(bucket, key, seq);
CREATE TABLE IF NOT EXISTS uploads(
  id TEXT PRIMARY KEY, bucket TEXT, key TEXT, created REAL NOT NULL, meta TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS uploads_key ON uploads(bucket, key, id);
CREATE TABLE IF NOT EXISTS parts(
  upload_id TEXT, number INTEGER, etag TEXT NOT NULL, size INTEGER NOT NULL, modified REAL NOT NULL,
  file TEXT NOT NULL, checksum TEXT, PRIMARY KEY(upload_id, number));
"""


@dataclass
class Object:
    bucket: str
    key: str
    version_id: str
    size: int
    mtime_ns: int
    etag: str
    meta: dict = field(default_factory=dict)
    path: str = ""
    blob: str | None = None
    delete_marker: bool = False
    seq: int | None = None      # set for non-current versions
    latest: bool = True

    @property
    def modified(self):
        return self.mtime_ns / 1e9


def valid_segment(name):
    """Can this path component be stored under its own name?"""
    if name in ("", ".", "..") or "\0" in name or "/" in name:
        return False
    try:
        if len(name.encode("utf-8")) > 255:
            return False
    except UnicodeEncodeError:
        return False
    return not WINDOWS or not (ILLEGAL.search(name) or name[-1] in ". " or RESERVED.fullmatch(name))


def is_exact(path):
    """True if an existing path has exactly this spelling and involves no links."""
    if sys.platform == "darwin":  # realpath() does not normalize case there
        parent, name = os.path.split(path)
        return os.path.realpath(path) == path and name in os.listdir(parent)
    return os.path.realpath(path) == path


def is_link(entry):
    return entry.is_symlink() or (hasattr(entry, "is_junction") and entry.is_junction())


if WINDOWS:
    import ctypes
    import msvcrt
    from ctypes import wintypes

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.CreateFileW.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                                      wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE)
    _kernel32.CreateFileW.restype = wintypes.HANDLE

    def open_shared(path):
        """Open for reading without blocking replacement or deletion of the file."""
        generic_read, share_all, open_existing, sequential = 0x80000000, 7, 3, 0x08000000
        handle = _kernel32.CreateFileW(path, generic_read, share_all, None, open_existing, sequential, None)
        if handle == wintypes.HANDLE(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        return os.fdopen(msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY), "rb", buffering=0)
else:
    def open_shared(path):
        return open(path, "rb", buffering=0)


def _retry(function, *args):
    """Antivirus and indexers briefly lock new files on Windows."""
    for delay in (0.01, 0.05, 0.1, 0.3, 0.6) if WINDOWS else ():
        try:
            return function(*args)
        except PermissionError:
            time.sleep(delay)
    return function(*args)


class TempFile(io.FileIO):
    """Flushes to disk while writing. One flush of many gigabytes at the end could
    outlast the client's timeout; this slows the sender down instead."""

    def __init__(self, path, sync):
        super().__init__(path, "wb")
        self.sync, self.unsynced = sync, 0

    def write(self, data):
        count = super().write(data)
        self.unsynced += count
        if self.sync and self.unsynced >= SYNC_EVERY:
            os.fsync(self.fileno())
            self.unsynced = 0
        return count


class Storage:
    def __init__(self, root, fsync=True):
        Path(root).mkdir(parents=True, exist_ok=True)
        self.root = os.path.realpath(root)
        self.fsync = fsync
        self.lock = threading.RLock()
        self.busy_uploads = set()
        system = os.path.join(self.root, ".s3server")
        self.tmp, self.blobs, self.parts = (os.path.join(system, d) for d in ("tmp", "blobs", "parts"))
        for directory in (self.tmp, self.blobs, self.parts):
            os.makedirs(directory, exist_ok=True)
        self.db = sqlite3.connect(os.path.join(system, "metadata.sqlite3"), timeout=2,
                                  check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        try:
            # The exclusive lock also prevents two servers from sharing one root.
            self.db.execute("PRAGMA locking_mode=EXCLUSIVE")
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute(f"PRAGMA synchronous={'FULL' if fsync else 'NORMAL'}")
            self.db.execute("BEGIN EXCLUSIVE")
            self.db.execute("COMMIT")
        except sqlite3.OperationalError as e:
            self.db.close()
            raise SystemExit(f"Cannot open {system}: {e}. Is another server using this folder?") from None
        self.db.executescript(SCHEMA)
        for name in os.listdir(self.tmp):
            self._remove(os.path.join(self.tmp, name))

    def close(self):
        with self.lock:
            self.db.close()

    @contextmanager
    def _tx(self):
        with self.lock:
            if self.db.in_transaction:
                yield
                return
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
            self.db.execute("COMMIT")

    # ---------------------------------------------------------------- files

    def _remove(self, path):
        try:
            _retry(os.remove, path)
        except FileNotFoundError:
            pass
        except OSError as e:
            log.warning("Could not delete %s: %s", path, e)

    @contextmanager
    def temp_file(self):
        """Yields (file, path). The file is deleted unless it was moved away."""
        path = os.path.join(self.tmp, uuid.uuid4().hex)
        f = TempFile(path, self.fsync)
        try:
            yield f, path
        finally:
            f.close()
            if os.path.exists(path):
                self._remove(path)

    def seal(self, f):
        if self.fsync:
            os.fsync(f.fileno())
        f.close()

    def _move(self, source, target):
        os.makedirs(os.path.dirname(target), exist_ok=True)
        try:
            os.replace(source, target)
            return
        except PermissionError:
            if not WINDOWS:
                raise
        # On Windows an open target cannot be replaced, but it can be renamed.
        aside = None
        if os.path.exists(target):
            aside = os.path.join(self.tmp, uuid.uuid4().hex)
            _retry(os.rename, target, aside)
        try:
            _retry(os.replace, source, target)
        except OSError:
            if aside:
                os.rename(aside, target)
            raise
        if aside:
            self._remove(aside)

    def _blob_path(self, blob):
        return os.path.join(self.blobs, blob[:2], blob)

    def _bucket_dir(self, bucket):
        return os.path.join(self.root, bucket)

    def _natural_path(self, bucket, key):
        """Path mirroring the key, or None if the key needs a blob."""
        segments = key.split("/")
        if not all(map(valid_segment, segments)):
            return None
        base = self._bucket_dir(bucket)
        path = os.path.join(base, *segments)
        if WINDOWS and len(path) > MAX_WINDOWS_PATH:
            return None
        existing = path
        while existing != base and not os.path.lexists(existing):
            existing = os.path.dirname(existing)
        if not is_exact(existing):
            return None
        if existing == path:
            return path if os.path.isfile(path) else None
        return path if os.path.isdir(existing) else None

    def _discard(self, obj):
        """Delete the data of an object and folders that became empty."""
        self._remove(obj.path)
        self._prune(obj)

    def _prune(self, obj):
        if obj.blob:
            return
        base, directory = self._bucket_dir(obj.bucket), os.path.dirname(obj.path)
        while directory != base:
            try:
                os.rmdir(directory)
            except OSError:
                break
            directory = os.path.dirname(directory)

    # -------------------------------------------------------------- buckets

    def _bucket_exists(self, bucket):
        if not BUCKET_NAME.fullmatch(bucket) or not valid_segment(bucket):
            return False
        path = self._bucket_dir(bucket)
        return os.path.isdir(path) and is_exact(path)

    def bucket(self, bucket):
        """Bucket settings as a dict; raises NoSuchBucket."""
        with self.lock:
            if not self._bucket_exists(bucket):
                raise S3Error("NoSuchBucket")
            row = self.db.execute("SELECT * FROM buckets WHERE name=?", (bucket,)).fetchone()
            if row:
                return dict(row)
            created = os.stat(self._bucket_dir(bucket)).st_ctime
            return {"name": bucket, "created": created, "versioning": None, "cors": None, "tags": None}

    def list_buckets(self):
        with self.lock:
            return [self.bucket(n) for n in sorted(os.listdir(self.root)) if self._bucket_exists(n)]

    def create_bucket(self, bucket):
        if not BUCKET_NAME.fullmatch(bucket) or not valid_segment(bucket):
            raise S3Error("InvalidBucketName")
        with self._tx():
            if self._bucket_exists(bucket):
                raise S3Error("BucketAlreadyOwnedByYou")
            if os.path.lexists(self._bucket_dir(bucket)):
                raise S3Error("BucketAlreadyExists")
            # Rows can only be left over from a folder deleted behind our back.
            self._forget_bucket(bucket)
            self.db.execute("INSERT INTO buckets(name, created) VALUES(?,?)", (bucket, time.time()))
            os.mkdir(self._bucket_dir(bucket))

    def _forget_bucket(self, bucket):
        for table in ("objects", "versions"):
            for row in self.db.execute(f"SELECT blob FROM {table} WHERE bucket=? AND blob IS NOT NULL", (bucket,)):
                self._remove(self._blob_path(row["blob"]))
            self.db.execute(f"DELETE FROM {table} WHERE bucket=?", (bucket,))
        for row in self.db.execute("SELECT id FROM uploads WHERE bucket=?", (bucket,)).fetchall():
            self._drop_upload(row["id"])
        self.db.execute("DELETE FROM buckets WHERE name=?", (bucket,))

    def delete_bucket(self, bucket):
        with self._tx():
            self.bucket(bucket)
            if (next(self._keys(bucket), None)
                    or self.db.execute("SELECT 1 FROM versions WHERE bucket=? LIMIT 1", (bucket,)).fetchone()):
                raise S3Error("BucketNotEmpty")
            base = self._bucket_dir(bucket)
            try:
                # rmdir only: files S3 cannot show (links, odd names) are never deleted.
                for directory, _, _ in os.walk(base, topdown=False):
                    os.rmdir(directory)
            except OSError:
                os.makedirs(base, exist_ok=True)
                raise S3Error("BucketNotEmpty") from None
            self._forget_bucket(bucket)

    def configure_bucket(self, bucket, setting, value):
        assert setting in ("versioning", "cors", "tags")
        with self._tx():
            info = self.bucket(bucket)
            self.db.execute("INSERT OR IGNORE INTO buckets(name, created) VALUES(?,?)", (bucket, info["created"]))
            self.db.execute(f"UPDATE buckets SET {setting}=? WHERE name=?", (value, bucket))

    # -------------------------------------------------------------- objects

    def _current(self, bucket, key, path=None):
        row = self.db.execute("SELECT * FROM objects WHERE bucket=? AND key=?", (bucket, key)).fetchone()
        blob = row["blob"] if row else None
        path = self._blob_path(blob) if blob else path or self._natural_path(bucket, key)
        try:
            stat = os.stat(path) if path else None
        except FileNotFoundError:
            stat = None
        if stat is None:
            return None
        if row and (blob or (row["size"], row["mtime_ns"]) == (stat.st_size, stat.st_mtime_ns)):
            return Object(bucket, key, row["version_id"], stat.st_size, stat.st_mtime_ns, row["etag"],
                          json.loads(row["meta"]), path, blob)
        # Created or modified by another program. "-1" tells clients it is not an MD5.
        etag = hashlib.md5(f"{stat.st_size}:{stat.st_mtime_ns}".encode(), usedforsecurity=False).hexdigest() + "-1"
        kind, encoding = mimetypes.guess_type(key)
        headers = {"Content-Type": kind} if kind and not encoding else {}
        return Object(bucket, key, "null", stat.st_size, stat.st_mtime_ns, etag, {"headers": headers}, path)

    def _from_version(self, row):
        return Object(row["bucket"], row["key"], row["version_id"], row["size"], row["mtime_ns"], row["etag"],
                      json.loads(row["meta"]), self._blob_path(row["blob"]) if row["blob"] else "", row["blob"],
                      bool(row["delete_marker"]), row["seq"])

    def _versions(self, bucket, key):
        """All versions of a key, newest first."""
        current = self._current(bucket, key)
        found = [current] if current else []
        found += map(self._from_version, self.db.execute(
            "SELECT * FROM versions WHERE bucket=? AND key=? ORDER BY seq DESC", (bucket, key)))
        for obj in found[1:]:
            obj.latest = False
        return found

    def get(self, bucket, key, version_id=None):
        with self.lock:
            self.bucket(bucket)
            if version_id is None:
                obj = self._current(bucket, key)
                if obj is None:
                    top = self._versions(bucket, key)[:1]
                    headers = ({"x-amz-delete-marker": "true", "x-amz-version-id": top[0].version_id}
                               if top and top[0].delete_marker else {})
                    raise S3Error("NoSuchKey", headers=headers)
                return obj
            for obj in self._versions(bucket, key):
                if obj.version_id == version_id:
                    if obj.delete_marker:
                        raise S3Error("MethodNotAllowed", headers={
                            "x-amz-delete-marker": "true", "x-amz-version-id": version_id})
                    return obj
            raise S3Error("NoSuchVersion")

    def open(self, bucket, key, version_id=None):
        """(Object, open file). The file stays readable if the object is replaced."""
        with self.lock:
            obj = self.get(bucket, key, version_id)
            return obj, _retry(open_shared, obj.path)

    def _archive(self, obj):
        if obj.version_id == "null":
            self._drop_null_version(obj.bucket, obj.key)
        blob = obj.blob
        if not blob:
            blob = uuid.uuid4().hex
            self._move(obj.path, self._blob_path(blob))
            self._prune(obj)
        self.db.execute(
            "INSERT INTO versions(bucket,key,version_id,delete_marker,size,mtime_ns,etag,meta,blob) "
            "VALUES(?,?,?,0,?,?,?,?,?)",
            (obj.bucket, obj.key, obj.version_id, obj.size, obj.mtime_ns, obj.etag, json.dumps(obj.meta), blob))
        self.db.execute("DELETE FROM objects WHERE bucket=? AND key=?", (obj.bucket, obj.key))

    def _drop_version(self, obj):
        self.db.execute("DELETE FROM versions WHERE seq=?", (obj.seq,))
        if obj.blob:
            self._remove(obj.path)

    def _drop_null_version(self, bucket, key):
        for row in self.db.execute("SELECT * FROM versions WHERE bucket=? AND key=? AND version_id='null'",
                                   (bucket, key)).fetchall():
            self._drop_version(self._from_version(row))

    def _place(self, source, obj):
        """Move a finished file into position as the current version of a key."""
        obj.path = self._natural_path(obj.bucket, obj.key)
        obj.blob = None if obj.path else uuid.uuid4().hex
        obj.path = obj.path or self._blob_path(obj.blob)
        self.db.execute("INSERT OR REPLACE INTO objects VALUES(?,?,?,?,?,?,?,?)",
                        (obj.bucket, obj.key, obj.version_id, obj.size, obj.mtime_ns, obj.etag,
                         json.dumps(obj.meta), obj.blob))
        self._move(source, obj.path)

    def put(self, bucket, key, source, etag, meta, precondition=None):
        """Install the finished temp file `source` as the new content of a key."""
        with self._tx():
            versioning = self.bucket(bucket)["versioning"]
            current = self._current(bucket, key)
            if precondition:
                precondition(current)
            stat = os.stat(source)
            obj = Object(bucket, key, uuid.uuid4().hex if versioning == "Enabled" else "null",
                         stat.st_size, stat.st_mtime_ns, etag, meta)
            if current and versioning and (versioning == "Enabled" or current.version_id != "null"):
                self._archive(current)
                current = None
            if versioning == "Suspended":
                self._drop_null_version(bucket, key)
            self._place(source, obj)
            if current and current.path != obj.path:
                self._remove(current.path)
            return obj

    def update_tags(self, bucket, key, version_id, tags):
        with self._tx():
            obj = self.get(bucket, key, version_id)
            obj.meta["tags"] = tags
            meta = json.dumps(obj.meta)
            if obj.seq is not None:
                self.db.execute("UPDATE versions SET meta=? WHERE seq=?", (meta, obj.seq))
            else:
                self.db.execute("INSERT OR REPLACE INTO objects VALUES(?,?,?,?,?,?,?,?)",
                                (bucket, key, obj.version_id, obj.size, obj.mtime_ns, obj.etag, meta, obj.blob))
            return obj

    def delete(self, bucket, key, version_id=None, precondition=None):
        """Returns (version id, delete marker flag) for the response."""
        with self._tx():
            versioning = self.bucket(bucket)["versioning"]
            current = self._current(bucket, key)
            if precondition:
                precondition(current)
            if version_id is not None:
                return self._delete_version(bucket, key, version_id)
            if not versioning:
                if current:
                    self._delete_current(current)
                return None, False
            if current and (versioning == "Enabled" or current.version_id != "null"):
                self._archive(current)
            elif current:
                self._delete_current(current)
            marker = uuid.uuid4().hex if versioning == "Enabled" else "null"
            if marker == "null":
                self._drop_null_version(bucket, key)
            self.db.execute(
                "INSERT INTO versions(bucket,key,version_id,delete_marker,size,mtime_ns,etag,meta) "
                "VALUES(?,?,?,1,0,?,'','{}')", (bucket, key, marker, time.time_ns()))
            return marker, True

    def _delete_current(self, obj):
        self.db.execute("DELETE FROM objects WHERE bucket=? AND key=?", (obj.bucket, obj.key))
        self._discard(obj)

    def _delete_version(self, bucket, key, version_id):
        obj = next((v for v in self._versions(bucket, key) if v.version_id == version_id), None)
        if obj is None:
            return version_id, False
        if obj.seq is None:
            self._delete_current(obj)
        else:
            self._drop_version(obj)
        # The newest remaining version becomes current.
        top = next(iter(self._versions(bucket, key)), None)
        if top and top.seq is not None and not top.delete_marker:
            self.db.execute("DELETE FROM versions WHERE seq=?", (top.seq,))
            self._place(top.path, top)
        return version_id, obj.delete_marker

    # -------------------------------------------------------------- listing

    def _walk(self, directory, base, prefix, after, first_only):
        """Sorted (key, path) of files below `directory`. With first_only, folders
        beyond the prefix yield one key: enough to produce a common prefix."""
        entries = []
        try:
            with os.scandir(directory) as scan:
                for e in scan:
                    if valid_segment(e.name) and not is_link(e):
                        if e.is_dir(follow_symlinks=False):
                            entries.append((base + e.name + "/", e.path, True))
                        elif e.is_file(follow_symlinks=False):
                            entries.append((base + e.name, e.path, False))
        except (FileNotFoundError, NotADirectoryError, PermissionError) as error:
            log.warning("Cannot list %s: %s", directory, error)
            return
        entries.sort()
        for key, path, is_dir in entries:
            if not is_dir:
                if key > after and key.startswith(prefix):
                    yield key, path
                continue
            if not (key.startswith(prefix) or prefix.startswith(key)):
                continue
            if key < after and not after.startswith(key):
                continue  # everything below sorts before the marker
            inner = self._walk(path, key, prefix, after, first_only)
            if first_only and key != prefix and key.startswith(prefix):
                first = next(inner, None)
                if first:
                    yield first
            else:
                yield from inner

    def _keys(self, bucket, prefix="", after="", first_only=False):
        """Sorted (key, path or None) of all current objects."""
        def blobs():
            for row in self.db.execute(
                    "SELECT key FROM objects WHERE bucket=? AND blob IS NOT NULL AND key>? AND key>=? ORDER BY key",
                    (bucket, after, prefix)):
                if not row["key"].startswith(prefix):
                    return
                yield row["key"], None

        previous = None
        files = self._walk(self._bucket_dir(bucket), "", prefix, after, first_only)
        for key, path in heapq.merge(files, blobs(), key=lambda item: item[0]):
            if key != previous:
                yield key, path
            previous = key

    @staticmethod
    def _page(entries, prefix, delimiter, skip_group, limit):
        """Splits sorted (key, value) into items and common prefixes.
        Returns (items, prefixes, last entry or None if complete)."""
        items, prefixes, last = [], [], None
        if limit <= 0:
            return items, prefixes, None
        for key, value in entries:
            group = None
            if delimiter:
                index = key.find(delimiter, len(prefix))
                if index >= 0:
                    group = key[:index + len(delimiter)]
                    if group == skip_group or (prefixes and prefixes[-1] == group):
                        continue
            if len(items) + len(prefixes) >= limit:
                return items, prefixes, last
            if group:
                prefixes.append(group)
            else:
                items.append((key, value))
            last = group or key
        return items, prefixes, None

    def list_objects(self, bucket, prefix, delimiter, after, skip_group, limit):
        with self.lock:
            self.bucket(bucket)
            keys = self._keys(bucket, prefix, after, first_only=delimiter == "/")
            items, prefixes, last = self._page(keys, prefix, delimiter, skip_group, limit)
            objects = [self._current(bucket, key, path) for key, path in items]
            return [o for o in objects if o], prefixes, last

    def list_versions(self, bucket, prefix, delimiter, key_marker, version_marker, limit):
        """Returns (versions, prefixes, next key marker, next version marker)."""
        def noncurrent():
            for row in self.db.execute("SELECT DISTINCT key FROM versions WHERE bucket=? AND key>=? ORDER BY key",
                                       (bucket, prefix)):
                if not row["key"].startswith(prefix):
                    return
                yield row["key"], None

        def entries():
            previous = None
            for key, _ in heapq.merge(self._keys(bucket, prefix), noncurrent(), key=lambda item: item[0]):
                if key == previous or key < key_marker or (key == key_marker and not version_marker):
                    continue
                previous = key
                versions = self._versions(bucket, key)
                if key == key_marker:
                    ids = [v.version_id for v in versions]
                    versions = versions[ids.index(version_marker) + 1:] if version_marker in ids else []
                for version in versions:
                    yield key, version

        with self.lock:
            self.bucket(bucket)
            items, prefixes, last = self._page(entries(), prefix, delimiter, key_marker, limit)
            versions = [v for _, v in items]
            if last is None:
                return versions, prefixes, None, None
            is_version = versions and versions[-1].key == last
            return versions, prefixes, last, versions[-1].version_id if is_version else None

    # ------------------------------------------------------------ multipart

    def create_upload(self, bucket, key, meta):
        with self._tx():
            self.bucket(bucket)
            upload_id = uuid.uuid4().hex
            self.db.execute("INSERT INTO uploads VALUES(?,?,?,?,?)",
                            (upload_id, bucket, key, time.time(), json.dumps(meta)))
            return upload_id

    def upload(self, bucket, key, upload_id):
        with self.lock:
            self.bucket(bucket)
            row = self.db.execute("SELECT * FROM uploads WHERE id=? AND bucket=? AND key=?",
                                  (upload_id, bucket, key)).fetchone()
            if not row:
                raise S3Error("NoSuchUpload")
            return {**dict(row), "meta": json.loads(row["meta"])}

    def list_uploads(self, bucket, prefix, delimiter, key_marker, id_marker, limit):
        with self.lock:
            self.bucket(bucket)
            rows = self.db.execute("SELECT * FROM uploads WHERE bucket=? ORDER BY key, id", (bucket,)).fetchall()
            entries = ((r["key"], r) for r in rows if r["key"].startswith(prefix) and (
                r["key"] > key_marker or (id_marker and r["key"] == key_marker and r["id"] > id_marker)))
            items, prefixes, last = self._page(entries, prefix, delimiter, key_marker, limit)
            uploads = [{**dict(r), "meta": json.loads(r["meta"])} for _, r in items]
            is_upload = last is not None and uploads and uploads[-1]["key"] == last
            return uploads, prefixes, last, uploads[-1]["id"] if is_upload else None

    def _part_path(self, name):
        return os.path.join(self.parts, name)

    def put_part(self, bucket, key, upload_id, number, source, etag, checksum):
        with self._tx():
            self.upload(bucket, key, upload_id)
            if upload_id in self.busy_uploads:
                raise S3Error("OperationAborted")
            old = self.db.execute("SELECT file FROM parts WHERE upload_id=? AND number=?",
                                  (upload_id, number)).fetchone()
            name, size, now = f"{upload_id}.{number}.{uuid.uuid4().hex}", os.path.getsize(source), time.time()
            self._move(source, self._part_path(name))
            self.db.execute("INSERT OR REPLACE INTO parts VALUES(?,?,?,?,?,?,?)",
                            (upload_id, number, etag, size, now, name, checksum))
            if old:
                self._remove(self._part_path(old["file"]))
            return now

    def list_parts(self, upload_id, after=0, limit=10000):
        with self.lock:
            return [dict(r) for r in self.db.execute(
                "SELECT * FROM parts WHERE upload_id=? AND number>? ORDER BY number LIMIT ?",
                (upload_id, after, limit))]

    def _drop_upload(self, upload_id):
        for part in self.list_parts(upload_id):
            self._remove(self._part_path(part["file"]))
        self.db.execute("DELETE FROM parts WHERE upload_id=?", (upload_id,))
        self.db.execute("DELETE FROM uploads WHERE id=?", (upload_id,))

    def abort_upload(self, bucket, key, upload_id):
        with self._tx():
            self.upload(bucket, key, upload_id)
            if upload_id in self.busy_uploads:
                raise S3Error("OperationAborted")
            self._drop_upload(upload_id)

    def complete_upload(self, bucket, key, upload_id, parts, etag, meta, precondition, full_checksum):
        """Concatenate parts. `full_checksum(hasher)` stores the checksum in meta."""
        with self.lock:
            self.upload(bucket, key, upload_id)
            if upload_id in self.busy_uploads:
                raise S3Error("OperationAborted")
            precondition(self._current(bucket, key))
            self.busy_uploads.add(upload_id)
        try:
            hasher, verify = full_checksum
            with self.temp_file() as (target, path):
                for part in parts:
                    with open(self._part_path(part["file"]), "rb", buffering=0) as source:
                        if hasher:
                            while chunk := source.read(CHUNK):
                                hasher.update(chunk)
                                target.write(chunk)
                        else:
                            shutil.copyfileobj(source, target, CHUNK)
                if target.tell() != sum(p["size"] for p in parts):
                    raise OSError("Short write while assembling the upload")
                if hasher:
                    verify(hasher)
                self.seal(target)
                with self._tx():
                    obj = self.put(bucket, key, path, etag, meta, precondition)
                    self._drop_upload(upload_id)
                    return obj
        finally:
            with self.lock:
                self.busy_uploads.discard(upload_id)
