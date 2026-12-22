"""X13–14. Small, host-owned T7 test journals only. No execution entry point.

The host supplies a fresh private TemporaryDirectory, a synthetic trial opening,
trusted writer identities and times. Retain the returned reference separately.
Replay successful operations through MemoryLedger, including lease renewals.
Only the atomically published file counts, even if a writer died before replying.
"""
from contextlib import closing, contextmanager, suppress
from copy import deepcopy
import fcntl
import json
import os
from pathlib import Path
import stat
from uuid import uuid4

from domains.control.contracts import _require, digest
from domains.data_support import storage
from domains.execution.ledger import MemoryLedger


PREFIX = "execution-journal-"
_FILE = "journal.json"
_STAGE = ".journal.pending"
_FORMAT = "isolated-execution-test/1"


@contextmanager
def _locked(path, *, write):
    root = storage.TEMP
    _require(path.parent == root and path.name.startswith(PREFIX) and path.name != PREFIX
             and all(os.environ.get(k) == str(root) for k in ("TMPDIR", "TMP", "TEMP")),
             "HOST_TEST_DIRECTORY_REQUIRED")
    for part in (storage.guard.MOUNT, storage.guard.ROOT, root, path):
        _require(stat.S_ISDIR(part.lstat().st_mode), "DIRECT_DIRECTORY_REQUIRED")
    # Lock the stable directory inode, never the file replaced at publication.
    with storage._directory(path) as fd:
        info = os.fstat(fd)
        _require(info.st_uid == os.geteuid() and not info.st_mode & 0o077, "PRIVATE_DIRECTORY_REQUIRED")
        fcntl.flock(fd, fcntl.LOCK_EX if write else fcntl.LOCK_SH)
        _require(os.path.samestat(info, path.lstat()), "DIRECTORY_REPLACED")
        names = set(os.listdir(fd))
        _require(names <= {_FILE, _STAGE}, "FOREIGN_DIRECTORY_CONTENT")
        for name in names:
            entry = os.stat(name, dir_fd=fd, follow_symlinks=False)
            _require(stat.S_ISREG(entry.st_mode) and entry.st_nlink == 1
                     and entry.st_dev == info.st_dev, "UNSAFE_JOURNAL_FILE")
        yield fd


def _reference(path, fd, data, first):
    identity = os.fstat(fd)
    key = digest([_FORMAT, str(path), identity.st_dev, identity.st_ino,
                  data["nonce"], first["digest"]])
    return dict(journal_id=key, ledger_id=first["ledger_id"], account_id=first["account_id"])


def _encode(data):
    return storage._encode([data, digest(data)])


def _decode(raw, fd):
    envelope = json.loads(raw)
    _require(type(envelope) is list and len(envelope) == 2, "INVALID_TEST_JOURNAL")
    data = envelope[0]
    _require(type(data) is dict and raw == _encode(data) and data.get("format") == _FORMAT
             and data.get("inode") == os.stat(_FILE, dir_fd=fd, follow_symlinks=False).st_ino
             and type(data.get("opening")) is dict and data["opening"].get("mode") == "trial"
             and type(data.get("nonce")) is str and type(data.get("steps")) is list
             and type(data.get("version")) is int, "INVALID_TEST_JOURNAL")
    return data


def _publish(path, fd, data, previous):
    """Stage and verify under the same lock. An orphan stage is never promoted."""
    if _STAGE in os.listdir(fd):
        os.unlink(_STAGE, dir_fd=fd)
    stage = os.open(_STAGE, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
    with os.fdopen(stage, "w+b") as stream:
        published = False
        try:
            storage._regular(stage, fd, _STAGE)
            # Every atomic replace installs a fresh inode. A copied old image must
            # not silently roll the writer fence back, even with a valid checksum.
            raw = _encode(dict(data, inode=os.fstat(stage).st_ino))
            stream.write(raw)
            stream.flush()
            os.fsync(stage)
            stream.seek(0)
            _require(stream.read() == raw, "STAGE_MISMATCH")
            with storage._directory(path) as checked:
                _require(os.path.samestat(os.fstat(fd), os.fstat(checked)), "DIRECTORY_REPLACED")
                storage._regular(stage, checked, _STAGE)
                if previous is None:
                    _require(set(os.listdir(checked)) == {_STAGE}, "DIRECTORY_NOT_EMPTY")
                else:
                    _require(storage._read(checked, _FILE) == previous, "JOURNAL_CHANGED")
                os.replace(_STAGE, _FILE, src_dir_fd=checked, dst_dir_fd=checked)
                published = True
                os.fsync(checked)
                storage._regular(stage, checked, _FILE)
                _require(storage._read(checked, _FILE) == raw, "PUBLICATION_MISMATCH")
        finally:
            if not published:
                with suppress(FileNotFoundError):
                    if os.path.samestat(os.fstat(stage), os.stat(_STAGE, dir_fd=fd, follow_symlinks=False)):
                        os.unlink(_STAGE, dir_fd=fd)


def _restore(book, data):
    """Recheck every receipt, including old cuts and the writer fence at each append."""
    version = 1
    for kind, request, receipt in data["steps"]:
        if kind == "acquire":
            result = book.acquire(**request)
        else:
            _require(kind == "append", "UNKNOWN_JOURNAL_OPERATION")
            result = book.append(**request)
            version += 1
            _require(result["account_version"] == version, "INVALID_JOURNAL_SEQUENCE")
        _require(digest(result) == receipt, "JOURNAL_RECEIPT_MISMATCH")
    _require(version == data["version"], "INCOMPLETE_JOURNAL")


class IsolatedJournal:
    """Use create for a new fixture and reopen(directory, **reference) thereafter."""

    def __init__(self, directory, *, journal_id, ledger_id, account_id):
        self._path = Path(directory)
        self._reference = dict(journal_id=journal_id, ledger_id=ledger_id, account_id=account_id)
        self._closed = False

    @property
    def reference(self):
        return self._reference.copy()

    @classmethod
    def create(cls, directory, opening):
        path = Path(directory)
        opening = deepcopy(opening)
        _require(type(opening) is dict and opening.get("mode") == "trial", "TEST_OPENING_REQUIRED")
        with _locked(path, write=True) as fd:
            _require(not os.listdir(fd), "DIRECTORY_NOT_EMPTY")
            with closing(MemoryLedger(opening)) as book:
                data = dict(format=_FORMAT, nonce=uuid4().hex, opening=opening, steps=[], version=1)
                reference = _reference(path, fd, data, book.snapshot())
                _publish(path, fd, data, None)
        return cls(path, **reference)

    @classmethod
    def reopen(cls, directory, *, journal_id, ledger_id, account_id):
        journal = cls(directory, journal_id=journal_id, ledger_id=ledger_id, account_id=account_id)
        journal.snapshot()
        return journal

    @contextmanager
    def _transaction(self, *, write=False):
        _require(not self._closed, "JOURNAL_CLOSED")
        with _locked(self._path, write=write) as fd:
            raw = storage._read(fd, _FILE)
            data = _decode(raw, fd)
            with closing(MemoryLedger(data["opening"])) as book:
                reference = _reference(self._path, fd, data, book.snapshot())
                _require(reference == self._reference, "JOURNAL_IDENTITY_MISMATCH")
                _restore(book, data)
                count = len(data["steps"])
                yield book, data
                if write and len(data["steps"]) != count:
                    _publish(self._path, fd, data, raw)

    def acquire(self, writer_id, *, now, until):
        request = dict(writer_id=writer_id, now=now, until=until)
        with self._transaction(write=True) as (book, data):
            lease = book.acquire(**request)
            data["steps"].append(["acquire", request, digest(lease)])
            return dict(lease, journal_id=self._reference["journal_id"])

    def append(self, event, *, lease, expected_version, now):
        _require(type(lease) is dict and lease.get("journal_id") == self._reference["journal_id"],
                 "LEASE_LOST")
        native = lease.copy()
        del native["journal_id"]
        request = dict(event=deepcopy(event), lease=native, expected_version=expected_version, now=now)
        with self._transaction(write=True) as (book, data):
            result = book.append(**request)
            # A retry returns its original receipt without rewriting even the current head.
            if result["account_version"] > data["version"]:
                data["steps"].append(["append", request, digest(result)])
                data["version"] = result["account_version"]
            return result

    def history(self, version=None):
        with self._transaction() as (book, _):
            return book.history(version)

    def snapshot(self, version=None):
        return self.history(version)["snapshot"]

    def close(self):
        self._closed = True
