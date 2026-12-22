"""D09-14..16. Explicit, isolated JSON drills only. No production state or startup I/O."""
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
from uuid import uuid4

from domains.control import storage as control_storage
from domains.control.storage import guard


TEMP = guard.ROOT / ".临时计算"
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def verified_portal_state():
    """Pin the legacy state directory across the Portal's existing storage checks."""
    state = control_storage.STATE
    mount = guard.MOUNT.stat()
    guard.require_external_output(state)
    original = state.lstat()
    if not stat.S_ISDIR(original.st_mode) or original.st_dev != mount.st_dev:
        raise RuntimeError("Portal state is not a direct T7 directory")
    control_storage.verify_storage()
    if (not os.path.samestat(mount, guard.MOUNT.stat()) or not os.path.samestat(original, state.lstat())
            or control_storage.ENTRY.resolve(strict=True) != state):
        raise RuntimeError("Portal storage changed during verification")
    return state


def _encode(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _key(name, version, input_version):
    parts = [name, version, input_version]
    if not all(isinstance(s, str) and s.strip() for s in parts):
        raise ValueError("Expected object name, version and input version")
    return _sha(_encode(parts))


def _filename(key, backup):
    if not re.fullmatch("[0-9a-f]{64}", key):
        raise ValueError("Invalid cache key")
    return ("backup-" if backup else "") + key + ".json"


@contextmanager
def _directory(path, *, create=False):
    """Walk by descriptor, pin the device across the UUID check, create only the leaf."""
    if not path.is_absolute() or path == TEMP or not path.is_relative_to(TEMP) or ".." in path.parts:
        raise ValueError("Expected a new absolute directory below the T7 temporary root")
    device = guard.MOUNT.stat().st_dev
    guard.require_external_output(path)
    fd = os.open("/", _DIRECTORY)
    try:
        for i, part in enumerate(path.parts[1:], 1):
            if create and i == len(path.parts) - 1:
                os.mkdir(part, 0o700, dir_fd=fd)
            child = os.open(part, _DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = child
            if i >= len(guard.MOUNT.parts) - 1 and os.fstat(fd).st_dev != device:
                raise RuntimeError("Unexpected device")
        if not os.path.samestat(os.fstat(fd), path.lstat()) or path.resolve(strict=True) != path:
            raise RuntimeError("Redirected directory")
        yield fd
    finally:
        os.close(fd)


def _regular(fd, directory, name):
    info = os.fstat(fd)
    entry = os.stat(name, dir_fd=directory, follow_symlinks=False)
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or info.st_dev != os.fstat(directory).st_dev or not os.path.samestat(info, entry)):
        raise RuntimeError("Expected a private regular file on T7")


def _read(directory, name):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        _regular(fd, directory, name)
        data = stream.read()
        _regular(fd, directory, name)
        return data


def _record(name, version, input_version, payload, writer, policy):
    key = _key(name, version, input_version)
    if not isinstance(writer, str) or not writer.strip() or policy != "keep":
        raise ValueError("A writer and append-only retention are required")
    meta = dict(name=name, version=version, input_version=input_version, writer=writer, policy=policy)
    return dict(**meta, key=key, sha256=_sha(_encode([meta, payload])))


class IsolatedStore:
    """Create a fresh directory. Keep the instance as the capability for this drill."""

    def __init__(self, path):
        self._path = Path(path)
        with _directory(self._path, create=True) as directory:
            self._identity = os.fstat(directory)

    @contextmanager
    def _open(self):
        with _directory(self._path) as directory:
            if not os.path.samestat(self._identity, os.fstat(directory)):
                raise RuntimeError("Store directory was replaced")
            yield directory

    @contextmanager
    def checked_writes(self, verify):
        """Keep previous versions on failure. Only undo links created in this operation."""
        created = []
        handles = ExitStack()

        def publish(*args, **kwargs):
            return self.publish(*args, **kwargs, _check=(verify, created, handles))

        verify()
        try:
            yield publish
            verify()
        except BaseException:
            if created:
                with self._open() as directory:
                    for name, identity in reversed(created):
                        try:
                            current = os.stat(name, dir_fd=directory, follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        if not os.path.samestat(identity, current) or current.st_nlink != 1:
                            raise RuntimeError("Cannot undo a replaced publication")
                        os.unlink(name, dir_fd=directory)
            raise
        finally:
            handles.close()

    def _write(self, key, data, *, backup=False, _check=None):
        name = _filename(key, backup)
        stage = f".{uuid4().hex}.partial"
        with self._open() as directory:
            fd = os.open(stage, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o600, dir_fd=directory)
            try:
                with os.fdopen(fd, "w+b") as stream:
                    _regular(fd, directory, stage)
                    stream.write(data)
                    stream.flush()
                    os.fsync(fd)
                    stream.seek(0)
                    if stream.read() != data:
                        raise ValueError("Staged content mismatch")
                    os.fchmod(fd, 0o400)
                    with self._open() as verified:
                        _regular(fd, verified, stage)
                        # Atomic create-if-absent. Never replace even a dangling destination.
                        if _check is not None:
                            verify, created, handles = _check
                            held = os.dup(fd)
                            handles.callback(os.close, held)
                            verify()
                            _regular(held, verified, stage)
                        os.link(stage, name, src_dir_fd=verified, dst_dir_fd=verified,
                                follow_symlinks=False)
                        if _check is not None:
                            created.append((name, os.fstat(held)))
            finally:
                os.unlink(stage, dir_fd=directory)
            if _read(directory, name) != data:
                raise ValueError("Published content mismatch")

    def publish(self, name, version, input_version, payload, *, writer, policy="keep", _check=None):
        """Return a portable read reference with its publication metadata."""
        snapshot = json.loads(_encode(payload))
        if snapshot != payload:
            raise ValueError("Expected stable JSON")
        ref = _record(name, version, input_version, snapshot, writer, policy)
        self._write(ref["key"], _encode([ref, snapshot]), _check=_check)
        return ref

    def _load(self, key, *, backup=False):
        filename = _filename(key, backup)
        with self._open() as directory:
            raw = _read(directory, filename)
        ref, payload = json.loads(raw)
        expected = _record(ref["name"], ref["version"], ref["input_version"], payload,
                           ref["writer"], ref["policy"])
        if key != expected["key"] or raw != _encode([expected, payload]):
            raise ValueError("Invalid version or checksum")
        return expected, payload

    def lookup(self, name, version, input_version):
        """Find a validated cache reference. A miss raises FileNotFoundError."""
        return self._load(_key(name, version, input_version))[0]

    def read(self, ref):
        expected, payload = self._load(_key(ref["name"], ref["version"], ref["input_version"]))
        if expected != ref:
            raise ValueError("Publication reference mismatch")
        return payload

    def backup(self, ref):
        payload = self.read(ref)
        data = _encode([ref, payload])
        self._write(ref["key"], data, backup=True)
        return {"reference": dict(ref), "bytes": len(data), "sha256": _sha(data)}

    def restore(self, index, target):
        """Verify the independent copy against the supplied index before any target write."""
        if type(target) is not IsolatedStore or os.path.samestat(self._identity, target._identity):
            raise ValueError("Use a separate isolated store")
        ref = index["reference"]
        key = _key(ref["name"], ref["version"], ref["input_version"])
        try:
            restored, payload = self._load(key, backup=True)
        except FileNotFoundError:
            return {"ok": False, "differences": ["missing backup"]}
        except (ValueError, KeyError, TypeError):
            return {"ok": False, "differences": ["corrupt backup"]}
        data = _encode([restored, payload])
        actual = {"reference": restored, "bytes": len(data), "sha256": _sha(data)}
        differences = [k for k in actual if actual[k] != index.get(k)]
        if differences:
            return {"ok": False, "differences": differences}
        target._write(key, data)
        if _encode(target.read(restored)) != _encode(payload):
            raise ValueError("Restore readback mismatch")
        return {"ok": True, "differences": [], "reference": restored}


def environment_report(node, inventory, required, *, resources):
    """Compare exact version and observed run status. Presence alone is insufficient."""
    available, missing, failed = [], [], []
    for tool, version in required.items():
        item = inventory.get(tool)
        if item is None:
            missing.append(tool)
        elif item.get("version") != version or item.get("ran") is not True:
            failed.append(tool)
        else:
            available.append(tool)
    return dict(node=node, inventory=inventory, resources=resources, available=available,
                missing=missing, failed=failed, ok=bool(required) and not (missing or failed))


def fixed_input():
    return [{"id": "A", "units": 3}, {"id": "B", "units": 8}, {"id": "A", "units": 2}]


def fixed_query(rows):
    return sum(row["units"] for row in rows if row["id"] == "A")


def run_sample(store, *, verify=None):
    """Exercise only this interpreter and this isolated T7 store, once per store."""
    if type(store) is not IsolatedStore:
        raise ValueError("Use an isolated store")
    with store.checked_writes(verify if verify is not None else lambda: None) as publish:
        source = publish("sample", "1", "fixture-1", fixed_input(), writer="fixture")
        result = fixed_query(store.read(source))
        output = publish("query", "1", source["sha256"], {"A": result}, writer="python")
        verified = store.read(output) == {"A": 5}
    version = ".".join(map(str, sys.version_info[:2]))
    inventory = {"python": {"version": version, "patch": sys.version_info.micro, "ran": verified}}
    report = environment_report(sys.executable, inventory, {"python": "3.12"},
                                resources={"cpu_count": os.cpu_count(), "volume": guard.UUID})
    return dict(report, source=source, output=output)
