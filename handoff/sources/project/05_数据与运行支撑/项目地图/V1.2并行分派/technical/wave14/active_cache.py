"""Bounded checkpoint for a single active native/year. Cache bytes are advisory."""
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
import stat
from pathlib import Path
import re

FORMAT="PRICE265_ACTIVE_NATIVE_TRAJECTORY_V3"
HEADER_LIMIT=64<<10
PAYLOAD_LIMIT=24<<20
EXPANDED_LIMIT=96<<20


class CacheMiss(ValueError):
    pass


def guard(ok,reason):
    if not ok:
        raise CacheMiss(reason)


def encode(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,allow_nan=False,separators=(",",":")).encode()


def sync(location):
    fd=os.open(location,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class ActiveCache:
    def __init__(self,root,identity):
        self.root=Path(root)
        guard(self.root.is_absolute() and self.root.resolve()==self.root,"EXACT_CACHE_OWNER_ROOT")
        native,year=identity["native"],identity["year"]
        guard(type(native) is int and native>0 and type(year) is str and re.fullmatch(r"20[0-9]{2}",year),"EXACT_NATIVE_YEAR")
        self.identity=json.loads(encode(identity))
        self.path=(self.root/str(native)/year)
        self.active=self.path/"CURRENT.cache"
        self.staged=self.path/"NEXT.cache"
        self.lock=self.path/"writer.lock"

    @contextmanager
    def writer(self):
        guard(self.path.resolve()==self.path,"CACHE_SCOPE_SYMLINK")
        self.path.mkdir(parents=True,exist_ok=True)
        fd=os.open(self.lock,os.O_NOFOLLOW|os.O_CREAT|os.O_RDWR,0o600)
        try:
            try:
                fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise CacheMiss("ACTIVE_CACHE_WRITER_BUSY") from exc
            yield
        finally:
            os.close(fd)

    def read(self,*,verify_anchor,expected_sha256=None):
        """Read only a complete atomically published envelope; ignore any staged file."""
        try:
            guard(self.path.resolve()==self.path,"CACHE_SCOPE_SYMLINK")
            fd=os.open(self.active,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
            with os.fdopen(fd,"rb") as stream:
                body=os.fstat(stream.fileno())
                total=body.st_size
                guard(stat.S_ISREG(body.st_mode) and 0<total<=HEADER_LIMIT+PAYLOAD_LIMIT+1,"CACHE_FILE_LIMIT")
                line=stream.readline(HEADER_LIMIT+1)
                guard(line.endswith(b"\n") and len(line)<=HEADER_LIMIT,"CACHE_ENVELOPE_HEADER")
                header=json.loads(line)
                guard(header["format"]==FORMAT and header["identity"]==self.identity,"CACHE_WRONG_ACTIVE_SCOPE_OR_VERSION")
                count=header["payload_bytes"]
                expanded=header["expanded_bytes"]
                guard(type(count) is int and type(expanded) is int and 0<expanded<=EXPANDED_LIMIT and
                      0<count<=PAYLOAD_LIMIT and total==len(line)+count,"CACHE_COMPRESSED_AND_EXPANDED_BOUND")
                guard(verify_anchor(header["producer_anchor"]),"CACHE_ANCHOR_NOT_COMMITTED")
                payload=stream.read(count+1)
                guard(len(payload)==count and sha256(payload).hexdigest()==header["payload_sha256"],"CACHE_PAYLOAD_DRIFT")
                if expected_sha256 is not None:
                    envelope=sha256(line)
                    envelope.update(payload)
                    guard(envelope.hexdigest()==expected_sha256,"CACHE_HANDOFF_SHA_DRIFT")
            return header,payload
        except (OSError,ValueError,TypeError,KeyError,AttributeError) as exc:
            raise CacheMiss(str(exc)) from exc

    def retire(self,terminal,*,verify_terminal):
        guard(verify_terminal(terminal,self.identity) is True,"CACHE_OWNER_NOT_TERMINALLY_ACCEPTED")
        with self.writer():
            targets=(self.active,self.staged)
            guard(all(not p.is_symlink() and (not p.exists() or p.is_file()) for p in targets),"CACHE_RETIRE_OWNED_FILE")
            for path in targets:
                if path.is_file():
                    path.unlink()
            sync(self.path)

    def publish(self,*,anchor,verify_anchor,payload,expanded_bytes,after_sync=None):
        guard(verify_anchor(anchor),"CACHE_CANNOT_PUBLISH_UNCOMMITTED_ANCHOR")
        guard(type(expanded_bytes) is int and 0<expanded_bytes<=EXPANDED_LIMIT
              and 0<len(payload)<=PAYLOAD_LIMIT,"CACHE_PUBLISH_SIZE")
        header=dict(format=FORMAT,identity=self.identity,producer_anchor=anchor,payload_bytes=len(payload),
                    expanded_bytes=expanded_bytes,payload_sha256=sha256(payload).hexdigest())
        line=encode(header)+b"\n"
        guard(len(line)<=HEADER_LIMIT,"CACHE_ENVELOPE_HEADER")
        with self.writer():
            guard(verify_anchor(anchor),"CACHE_ANCHOR_CHANGED_BEFORE_WRITE")
            if self.staged.is_symlink():
                raise CacheMiss("UNTRUSTED_STAGED_PATH")
            if self.staged.exists():
                guard(self.staged.is_file(),"STAGED_PATH_NOT_REGULAR")
                self.staged.unlink()
                sync(self.path)
            try:
                previous,prior=self.read(verify_anchor=verify_anchor)
                if previous==header and prior==payload:
                    return dict(changed=False,written_bytes=0,file_bytes=len(line)+len(payload))
            except CacheMiss:
                pass
            guard(not self.active.is_symlink(),"UNTRUSTED_ACTIVE_PATH")
            with self.staged.open("xb") as out:
                out.write(line)
                out.write(payload)
                out.flush()
                os.fsync(out.fileno())
            sync(self.path)
            if after_sync is not None:
                after_sync()
            os.replace(self.staged,self.active)
            sync(self.path)
            return dict(changed=True,written_bytes=len(line)+len(payload),file_bytes=len(line)+len(payload))
