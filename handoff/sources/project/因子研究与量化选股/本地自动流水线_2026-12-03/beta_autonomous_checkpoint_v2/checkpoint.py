"""Durable Beta task storage. A unit becomes visible by a single directory rename."""
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil

from worker import PART_CAP, RESERVE, packed


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(raw):
    return sha256(raw).hexdigest()


def stat_identity(path):
    s = path.stat()
    return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]


def syncdir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def create(path, raw):
    with path.open("xb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())


def load(path):
    return json.loads(path.read_bytes())


class Store:
    def __init__(self, path, identity, units, inputs):
        self.path = path
        self.identity = identity
        self.units = units
        self.inputs = {x["path"]: x for x in inputs}
        require(len(self.inputs) == len(inputs), "duplicate inputs")
        require(all(re.fullmatch(r"[0-9a-z_-]+", name) for name in units), "invalid unit name")
        self.bound = {
            "identity": identity, "layout": 2, "units_sha256": digest(packed(units)),
            "inputs": dict(self.inputs),
        }
        self.journal = None

    @contextmanager
    def claim(self, attempt, mode, *, writing=True):
        require(mode in ("fresh", "checkpoint", "check"), "invalid run mode")
        if not self.path.exists():
            require(writing and mode == "fresh", "missing owned checkpoint")
            require(shutil.disk_usage(self.path.parent).free >= RESERVE + PART_CAP, "disk reserve")
            self.path.mkdir()
            syncdir(self.path.parent)
        require(self.path.is_dir() and self.path.resolve() == self.path, "unexpected output or symbolic link")
        directory = os.open(self.path, os.O_RDONLY)
        try:
            fcntl.flock(directory, fcntl.LOCK_NB | (fcntl.LOCK_EX if writing else fcntl.LOCK_SH))
            bound = self.path / "IDENTITY.json"
            if not bound.exists():
                require(writing and mode == "fresh" and not any(self.path.iterdir()), "unowned output")
                create(bound, packed(self.bound))
                (self.path / "units").mkdir()
                (self.path / "attempts").mkdir()
                (self.path / "quarantine").mkdir()
                syncdir(self.path)
            else:
                require(load(bound) == self.bound, "checkpoint identity, scope, inputs or code changed")
            previous = self.reconcile()
            self.validate_input_stats()
            if not writing or (self.path / "manifest.json").exists():
                require(not writing or mode == "checkpoint", "completed output requires checkpoint mode")
                require(writing or (self.path / "manifest.json").is_file(), "checker requires all committed units")
                yield previous
                return
            require(writing and (mode == "checkpoint" or not self.journals()), "partial output requires checkpoint mode")
            self.journal = self.path / "attempts" / f"attempt-{attempt:06d}.jsonl"
            create(self.journal, b"")
            syncdir(self.journal.parent)
            self.event("ATTEMPT_ENTER", attempt=attempt, mode=mode, committed=list(previous), pid=os.getpid())
            for parent in (self.path, self.path / "units"):
                for pending in sorted(parent.glob(".*.pending")):
                    destination = self.path / "quarantine" / f"{attempt:06d}-{parent.name}-{pending.name}"
                    pending.rename(destination)
                    syncdir(parent)
                    syncdir(destination.parent)
                    self.event("PARTIAL_ISOLATED", path=str(destination))
            try:
                yield previous
            except BaseException as err:
                self.event("ATTEMPT_EXCEPTION", error=type(err).__name__)
                raise
            else:
                self.event("ATTEMPT_RETURN", actual_exit_requires_native_supervisor=True)
            finally:
                self.journal = None
        finally:
            os.close(directory)

    def journals(self):
        return sorted((self.path / "attempts").glob("attempt-*.jsonl"))

    def events(self):
        for path in self.journals():
            with path.open("rb") as f:
                for raw in f:
                    # A torn final line is not a successful record. Disclose it in the native audit.
                    if not raw.endswith(b"\n"):
                        break
                    yield json.loads(raw)

    def event(self, kind, **data):
        if self.journal is not None:
            with self.journal.open("ab") as f:
                f.write(packed(dict(kind=kind, **data)))
                f.flush()
                os.fsync(f.fileno())

    def validate_input_stats(self):
        for item in self.events():
            if item["kind"] == "READ_BEGIN":
                p = Path(item["path"])
                require(str(p) in self.inputs and stat_identity(p) == item["stat"],
                        "prepared input stat changed since first attempted read")

    def read_unit(self, name):
        directory = self.path / "units" / name
        require(directory.is_dir() and not directory.is_symlink() and
                {x.name for x in directory.iterdir()} == {"COMMIT.json", "payload.json"},
                "missing or invalid committed unit")
        require(not any(x.is_symlink() for x in directory.iterdir()), "unexpected commit symlink")
        commit_raw = (directory / "COMMIT.json").read_bytes()
        raw = (directory / "payload.json").read_bytes()
        expected = {
            "identity": self.identity, "unit": name, "scope_sha256": digest(packed(self.units[name])),
            "payload_bytes": len(raw), "payload_sha256": digest(raw),
        }
        require(json.loads(commit_raw) == expected, "committed payload or scope drift")
        value = json.loads(raw)
        self.validate_rows(name, value)
        return dict(commit_sha256=digest(commit_raw), **expected), value

    def reconcile(self):
        root = self.path / "units"
        present = {p.name for p in root.iterdir() if not p.name.startswith(".")}
        require(present <= self.units.keys(), "unexpected unit")
        audit = {name: self.read_unit(name)[0] for name in sorted(present)}
        for item in self.events():
            if item["kind"] == "UNIT_COMMITTED":
                require(audit.get(item["unit"], {}).get("commit_sha256") == item["commit_sha256"],
                        "previously published unit missing or changed")
        ready = self.path / "manifest.json"
        if ready.exists():
            require(present == self.units.keys() and load(ready) == self.final_document(audit),
                    "published task snapshot or unit set changed")
        return audit

    def validate_rows(self, name, data):
        keys = self.units[name]
        if keys is not None:
            require(isinstance(data, list) and
                    [[r["month"], r["permaticker"]] for r in data] == keys,
                    "wrong, missing or out of order target keys")

    def add(self, name, data, after_publish=None):
        self.validate_rows(name, data)
        require(self.journal is not None, "active writer required")
        root = self.path / "units"
        unit = root / name
        require(not unit.exists(), "cannot replace a committed unit")
        raw = packed(data)
        self.check_capacity(len(raw) + 1024)
        pending = root / ("." + name + "." + self.journal.stem + ".pending")
        pending.mkdir()
        create(pending / "payload.json", raw)
        commit_raw = packed(dict(identity=self.identity, unit=name, scope_sha256=digest(packed(self.units[name])),
                                 payload_bytes=len(raw), payload_sha256=digest(raw)))
        create(pending / "COMMIT.json", commit_raw)
        syncdir(pending)
        pending.rename(unit)
        syncdir(root)
        if after_publish is not None:
            after_publish(name)
        result = dict(commit_sha256=digest(commit_raw), **json.loads(commit_raw))
        self.event("UNIT_COMMITTED", unit=name, commit_sha256=result["commit_sha256"])
        return result

    def check_capacity(self, next_bytes):
        size = sum(p.stat().st_size for p in self.path.rglob("*") if p.is_file())
        require(size + next_bytes <= PART_CAP and shutil.disk_usage(self.path).free >= RESERVE + next_bytes,
                "checkpoint task output cap or disk reserve")

    def final_document(self, audit):
        return dict(schema_version=2, bound=self.bound, units=audit, stage="calculation_correctness_only",
                    efficacy_authorized=False)

    def finish(self, audit):
        require(set(audit) == set(self.units), "not all declared units committed")
        output = self.path / "manifest.json"
        raw = packed(self.final_document(audit))
        self.check_capacity(len(raw))
        temporary = self.path / ("." + self.journal.stem + ".pending")
        create(temporary, raw)
        temporary.rename(output)
        syncdir(self.path)
