"""Expose one recovered TECH265 product through its sealed logical addresses."""
from contextlib import ExitStack, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat

DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
HASH = re.compile(r"[0-9a-f]{64}")


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


class ArchiveProduct:
    def __init__(self, manifest_bytes, manifest_sha256, *, logical_root, custody_root, content_root):
        need(sha256(manifest_bytes).hexdigest() == manifest_sha256, "ARCHIVE_MANIFEST_SHA")
        manifest = json.loads(manifest_bytes)
        need(manifest["format"] == "TECH265-PACK-V1", "ARCHIVE_MANIFEST_FORMAT")
        scopes = manifest["scopes"]
        labels = [scope["label"] for scope in scopes]
        roots = [scope["original_root"] for scope in scopes]
        need(len(set(labels)) == len(set(roots)) == len(scopes) and str(logical_root) in roots,
             "ARCHIVE_LOGICAL_SCOPE")
        self.logical_root = logical_root
        self.custody_root = custody_root
        self.content_root = content_root
        self._label = labels[roots.index(str(logical_root))]
        need(logical_root.is_absolute() and ".." not in logical_root.parts
             and custody_root.is_absolute() and content_root.is_absolute()
             and content_root.is_relative_to(custody_root) and content_root != custody_root
             and ".." not in content_root.parts and custody_root.resolve(strict=True) == custody_root
             and not logical_root.is_relative_to(custody_root), "ARCHIVE_ROOT_BOUNDARY")
        self._pins = {}
        for name, item in manifest["members"].items():
            member = Path(name)
            need(member.parts and member.parts[0] in labels and not member.is_absolute()
                 and name == member.as_posix() and len(member.parts) >= 2 and ".." not in member.parts,
                 "ARCHIVE_MEMBER_RELATIVE_PATH")
            owner = Path(roots[labels.index(member.parts[0])])
            logical = owner.joinpath(*member.parts[1:])
            need(item["original"] == str(logical), "ARCHIVE_MEMBER_LOGICAL_OWNER")
            if member.parts[0] != self._label:
                continue
            size, digest = item["bytes"], item["sha256"]
            need(type(size) is int and 0 < size <= 128 << 20 and HASH.fullmatch(digest),
                 "ARCHIVE_MEMBER_PIN_FORMAT")
            self._pins[str(logical)] = (member.parts[1:], size, digest)
        need(str(logical_root / "READY.json") in self._pins
             and str(logical_root / "SCOPE.json") in self._pins, "ARCHIVE_PRODUCT_INDEX_MISSING")
        self._seen = set()
        self._root_fd = None

    def _directory(self, stack, name, parentfd=None):
        fd = os.open(name, DIRECTORY, dir_fd=parentfd)
        stack.callback(os.close, fd)
        return fd

    @contextmanager
    def opened(self):
        need(self._root_fd is None, "ARCHIVE_READER_ALREADY_OPEN")
        with ExitStack() as stack:
            fd = self._directory(stack, self.custody_root)
            self._dev = os.fstat(fd).st_dev
            for name in (*self.content_root.relative_to(self.custody_root).parts, self._label):
                fd = self._directory(stack, name, fd)
                need(os.fstat(fd).st_dev == self._dev, "ARCHIVE_MEMBER_WRONG_VOLUME")
            self._root_fd = fd
            self._seen.clear()
            try:
                yield self
            finally:
                self._root_fd = None

    def _member(self, address):
        need(address in self._pins, "ARCHIVE_UNBOUND_LOGICAL_MEMBER")
        return self._pins[address]

    def pin(self, logical):
        address = str(logical)
        _, size, digest = self._member(address)
        return dict(path=address, bytes=size, sha256=digest)

    def read(self, ref, cap):
        need(self._root_fd is not None, "ARCHIVE_READER_NOT_OPEN")
        address = ref["path"]
        names, size, digest = self._member(address)
        need(ref == dict(path=address, bytes=size, sha256=digest), "ARCHIVE_REFERENCE_PIN")
        need(size <= cap, "ARCHIVE_MEMBER_CAP")
        with ExitStack() as stack:
            fd = self._root_fd
            for name in names[:-1]:
                fd = self._directory(stack, name, fd)
                need(os.fstat(fd).st_dev == self._dev, "ARCHIVE_MEMBER_WRONG_VOLUME")
            member_fd = os.open(names[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
            file = stack.enter_context(os.fdopen(member_fd, "rb"))
            before = os.fstat(member_fd)
            need(stat.S_ISREG(before.st_mode) and before.st_dev == self._dev
                 and before.st_nlink == 1 and before.st_size == size, "ARCHIVE_MEMBER_FILE_OR_SIZE")
            data = file.read(size + 1)
            after = os.fstat(member_fd)
        need((before.st_size, before.st_mtime_ns, before.st_ctime_ns)
             == (after.st_size, after.st_mtime_ns, after.st_ctime_ns), "ARCHIVE_MEMBER_CHANGED_DURING_READ")
        need(len(data) == size and sha256(data).hexdigest() == digest, "ARCHIVE_MEMBER_SHA")
        self._seen.add(address)
        return data

    def obj(self, ref):
        return json.loads(self.read(ref, 8 << 20))

    def require_complete(self):
        need(self._seen == self._pins.keys(), "ARCHIVE_MEMBER_COVERAGE")
