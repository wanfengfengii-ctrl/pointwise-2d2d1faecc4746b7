"""Local page journal, immutable snapshots, and checkpoint publication."""

from __future__ import annotations

import errno
import fcntl
import os
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from threading import Lock
from types import MappingProxyType
from typing import BinaryIO

from pageformat import (
    BATCH, BEGIN, MAX_PAYLOAD, PAGE_SIZE, ROWS, SEAL, CorruptStore,
    decode_entries, decode_page, encode_entry, encode_page,
)

_MAX_REVISION = (1 << 64) - 1


class StoreBusy(RuntimeError):
    """The data directory already has an open owner."""


class StaleCheckpoint(RuntimeError):
    """The source journal was replaced after the checkpoint was staged."""


@dataclass(frozen=True, slots=True)
class Snapshot:
    revision: int
    _data: Mapping[bytes, bytes] = field(repr=False)

    def get(self, key: bytes) -> bytes | None:
        return self._data.get(key)

    def items(self) -> tuple[tuple[bytes, bytes], ...]:
        return tuple(sorted(self._data.items()))


@dataclass(frozen=True, slots=True)
class Compaction:
    base_revision: int
    published_revision: int
    copied_batches: int
    bytes_before: int
    bytes_after: int


class Checkpoint:
    def __init__(
        self, store: Store, revision: int, source: BinaryIO, boundary: int,
        path: Path, target: BinaryIO,
    ) -> None:
        self._store = store
        self._revision = revision
        self._source = source
        self._boundary = boundary
        self._path = path
        self._target = target
        self._active = True

    @property
    def revision(self) -> int:
        return self._revision

    def publish(self) -> Compaction:
        return self._store._publish(self)


def _apply(data: dict[bytes, bytes], changes: Mapping[bytes, bytes | None]) -> None:
    for key, value in changes.items():
        if value is None:
            data.pop(key, None)
        else:
            data[key] = value


def _read_page(stream: BinaryIO) -> bytes:
    raw = stream.read(PAGE_SIZE)
    while len(raw) < PAGE_SIZE:
        more = stream.read(PAGE_SIZE - len(raw))
        if not more:
            break
        raw += more
    return raw


def _write_all(stream: BinaryIO, data: bytes) -> None:
    remaining = memoryview(data)
    while remaining:
        count = stream.write(remaining)
        if not count:
            raise OSError("file write made no progress")
        remaining = remaining[count:]


def _recover(stream: BinaryIO) -> tuple[int, dict[bytes, bytes], int, int]:
    kind, revision, payload = decode_page(_read_page(stream))
    if kind != BEGIN or payload:
        raise CorruptStore("missing checkpoint start")
    data: dict[bytes, bytes] = {}
    digest = sha256()
    previous = b""
    while True:
        kind, page_revision, payload = decode_page(_read_page(stream))
        if page_revision != revision:
            raise CorruptStore("checkpoint revision mismatch")
        if kind == SEAL:
            if payload != digest.digest():
                raise CorruptStore("checkpoint digest mismatch")
            break
        if kind != ROWS or revision == 0:
            raise CorruptStore("invalid checkpoint page")
        entries = decode_entries(payload, allow_deletes=False)
        if next(iter(entries)) <= previous:
            raise CorruptStore("checkpoint keys are not strictly ordered")
        _apply(data, entries)
        previous = next(reversed(entries))
        digest.update(payload)
    while True:
        boundary = stream.tell()
        raw = _read_page(stream)
        if len(raw) < PAGE_SIZE:
            return revision, data, boundary, len(raw)
        kind, page_revision, payload = decode_page(raw)
        if kind != BATCH or page_revision != revision + 1:
            raise CorruptStore(
                f"expected batch revision {revision + 1}, found kind {kind} revision {page_revision}"
            )
        _apply(data, decode_entries(payload, allow_deletes=True))
        revision = page_revision


def _checkpoint_chunks(snapshot: Snapshot) -> Iterator[bytes]:
    chunk = bytearray()
    for key, value in snapshot.items():
        row = encode_entry(key, value)
        if len(chunk) + len(row) > MAX_PAYLOAD:
            yield bytes(chunk)
            chunk.clear()
        chunk.extend(row)
    if chunk:
        yield bytes(chunk)


def _write_checkpoint(stream: BinaryIO, snapshot: Snapshot) -> None:
    revision = snapshot.revision
    digest = sha256()
    _write_all(stream, encode_page(BEGIN, revision, b""))
    for payload in _checkpoint_chunks(snapshot):
        digest.update(payload)
        _write_all(stream, encode_page(ROWS, revision, payload))
    _write_all(stream, encode_page(SEAL, revision, digest.digest()))


def _sync_directory(directory: Path) -> None:
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@contextmanager
def _staged_file(directory: Path) -> Iterator[tuple[Path, BinaryIO]]:
    descriptor, name = tempfile.mkstemp(dir=directory, prefix=".stonepage-")
    path = Path(name)
    try:
        with os.fdopen(descriptor, "w+b", buffering=0) as stream:
            yield path, stream
    finally:
        path.unlink(missing_ok=True)


class Store:
    def __init__(self, directory: str | os.PathLike[str]) -> None:
        self._directory = Path(directory).resolve(strict=True)
        self._path = self._directory / "store.pages"
        self._lock = Lock()
        self._closed = False
        self._needs_reopen = False
        self._ownership = (self._directory / "store.lock").open("a+b", buffering=0)
        try:
            try:
                fcntl.flock(self._ownership.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                if error.errno in {errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK}:
                    raise StoreBusy(f"directory already open: {self._directory}") from error
                raise
            self._stream = self._open_journal()
            try:
                revision, data, boundary, discarded = _recover(self._stream)
                if discarded:
                    self._stream.truncate(boundary)
                    os.fsync(self._stream.fileno())
                self._head = Snapshot(revision, MappingProxyType(data))
                self._discarded_tail_bytes = discarded
            except BaseException:
                self._stream.close()
                raise
        except BaseException:
            self._ownership.close()
            raise

    def _open_journal(self) -> BinaryIO:
        try:
            return self._path.open("r+b", buffering=0)
        except FileNotFoundError:
            with _staged_file(self._directory) as (path, stream):
                _write_checkpoint(stream, Snapshot(0, MappingProxyType({})))
                os.fsync(stream.fileno())
                os.replace(path, self._path)
                _sync_directory(self._directory)
            return self._path.open("r+b", buffering=0)

    @property
    def discarded_tail_bytes(self) -> int:
        return self._discarded_tail_bytes

    def _require_open(self) -> None:
        if self._closed:
            raise RuntimeError("store is closed")
        if self._needs_reopen:
            raise RuntimeError("reopen store after a journal I/O failure")

    def snapshot(self) -> Snapshot:
        with self._lock:
            self._require_open()
            return self._head

    def commit(self, changes: Mapping[bytes, bytes | None]) -> int:
        updates = dict(changes)
        if not updates:
            raise ValueError("a batch must contain at least one update")
        records = [(key, encode_entry(key, value)) for key, value in updates.items()]
        records.sort(key=lambda record: record[0])
        payload = b"".join(record for _, record in records)
        with self._lock:
            self._require_open()
            if self._head.revision == _MAX_REVISION:
                raise OverflowError("revision space exhausted")
            revision = self._head.revision + 1
            page = encode_page(BATCH, revision, payload)
            updated = dict(self._head._data)
            _apply(updated, updates)
            next_snapshot = Snapshot(revision, MappingProxyType(updated))
            try:
                self._stream.seek(0, os.SEEK_END)
                _write_all(self._stream, page)
                os.fsync(self._stream.fileno())
                self._head = next_snapshot
            except BaseException:
                self._needs_reopen = True
                raise
            return revision

    @contextmanager
    def stage_checkpoint(self) -> Iterator[Checkpoint]:
        with self._lock:
            self._require_open()
            snapshot = self._head
            source = self._stream
            boundary = source.seek(0, os.SEEK_END)
        with _staged_file(self._directory) as (path, target):
            _write_checkpoint(target, snapshot)
            checkpoint = Checkpoint(self, snapshot.revision, source, boundary, path, target)
            try:
                yield checkpoint
            finally:
                with self._lock:
                    checkpoint._active = False

    def compact(self) -> Compaction:
        with self.stage_checkpoint() as checkpoint:
            return checkpoint.publish()

    def _publish(self, checkpoint: Checkpoint) -> Compaction:
        with self._lock:
            self._require_open()
            if not checkpoint._active:
                raise RuntimeError("checkpoint stage is closed or already used")
            checkpoint._active = False
            source = self._stream
            if checkpoint._source is not source:
                raise StaleCheckpoint("source journal was replaced")
            target = checkpoint._target
            source.seek(checkpoint._boundary)
            while chunk := source.read(PAGE_SIZE * 16):
                _write_all(target, chunk)
            os.fsync(target.fileno())
            report = Compaction(
                checkpoint.revision, self._head.revision,
                self._head.revision - checkpoint.revision, source.tell(), target.tell(),
            )
            try:
                os.replace(checkpoint._path, self._path)
                _sync_directory(self._directory)
                self._stream = self._path.open("r+b", buffering=0)
                source.close()
            except BaseException:
                self._needs_reopen = True
                raise
            return report

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._stream.close()
            finally:
                self._ownership.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
