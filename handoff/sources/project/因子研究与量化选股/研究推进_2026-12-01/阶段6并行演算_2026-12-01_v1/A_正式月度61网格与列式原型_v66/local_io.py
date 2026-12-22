"""Bounded read helpers for A66; no source discovery or numeric readers."""
from bisect import bisect_right
from hashlib import sha256
import io
import json
from pathlib import Path
import resource
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
BOARD = ROOT.parents[1]
CTL = BOARD/'中控/新中控接手_2026-12-01'
MIB = 2**20


def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def save(name,value):
    payload=canonical(value)+b'\n'
    with (HERE/name).open('xb') as out:
        out.write(payload)


def ref(path, body=None):
    path=Path(path)
    if body is None:
        body=path.read_bytes()
    return dict(path=str(path),bytes=len(body),sha256=sha256(body).hexdigest())


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform=='darwin' else 1024)


def identity(path):
    s=path.stat()
    return s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns


class Inputs:
    def __init__(self,caps):
        self.reads=[]
        self.caps=caps
        self.counts=dict.fromkeys(caps,0)
        self.seen=set()

    def read(self,path,expected=None,role='control'):
        path=Path(path).resolve()
        if path in self.seen:
            raise ValueError('REPEATED_INPUT:'+str(path))
        before=identity(path)
        if self.counts[role]+before[2]>self.caps[role]:
            raise ValueError('INPUT_CAP:'+role+':'+str(path))
        self.seen.add(path)
        with path.open('rb') as f:
            body=f.read(before[2]+1)
        actual=ref(path,body)
        self.counts[role]+=len(body)
        self.reads.append(dict(actual,role=role,opens=1,stat_before=list(before),stat_stable=identity(path)==before))
        if len(body)!=before[2] or identity(path)!=before:
            raise ValueError('INPUT_DRIFT:'+str(path))
        if isinstance(expected,dict) and any(actual[k]!=expected[k] for k in ('bytes','sha256')):
            raise ValueError('PIN_DRIFT:'+str(path))
        if isinstance(expected,str) and actual['sha256']!=expected:
            raise ValueError('PIN_DRIFT:'+str(path))
        return body

    def load(self,path,expected=None):
        return json.loads(self.read(path,expected))


class RangeFile(io.RawIOBase):
    def __init__(self, file, size, footer_cap, data_cap):
        self.file=file
        self.size=size
        self.phase='footer'
        self.ranges=[]
        self.begins=[]
        self.caps=dict(footer=footer_cap,body=data_cap)
        self.counts=dict.fromkeys(self.caps,0)
        self.events=[]

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.file.tell()
    def seek(self, p, mode=0): return self.file.seek(p,mode)

    def enable_body(self,ranges):
        self.ranges=merge(ranges)
        self.begins=[a for a,_ in self.ranges]
        self.phase='body'

    def read(self,n=-1):
        start=self.tell()
        n=self.size-start if n<0 else min(n,self.size-start)
        if n<0 or start<0 or self.counts[self.phase]+n>self.caps[self.phase]:
            raise ValueError('PROJECTED_READ_CAP')
        if self.phase=='body' and n:
            i=bisect_right(self.begins,start)-1
            if i<0 or start+n>self.ranges[i][1]:
                raise ValueError('OUTSIDE_COLUMN_CHUNKS:'+str((start,n)))
        body=self.file.read(n)
        self.counts[self.phase]+=len(body)
        self.events.append((self.phase,start,len(body)))
        return body

    def readinto(self,buf):
        raw=self.read(len(buf))
        buf[:len(raw)]=raw
        return len(raw)


def parquet_footer(reader):
    reader.seek(0)
    assert reader.read(4)==b'PAR1'
    reader.seek(-8,2)
    trailer=reader.read(8)
    assert trailer[-4:]==b'PAR1'
    n=struct.unpack('<I',trailer[:4])[0]
    start=reader.size-8-n
    assert start>=4
    reader.seek(start)
    raw=reader.read(n)
    return pq.read_metadata(pa.BufferReader(b'PAR1'+raw+trailer)),start


def merge(ranges):
    out=[]
    for a,b in sorted(ranges):
        if out and a<=out[-1][1]:
            out[-1]=(out[-1][0],max(out[-1][1],b))
        else:
            out.append((a,b))
    return out


def chunk(group,column,index,body_end):
    c=group.column(index)
    offsets=[p for p in (c.dictionary_page_offset,c.data_page_offset) if p is not None and p>=4]
    a=min(offsets)
    b=a+c.total_compressed_size
    if c.path_in_schema!=column or a<4 or b>body_end or b<=a:
        raise ValueError('INVALID_PARQUET_CHUNK:'+column)
    return a,b,c.total_uncompressed_size
