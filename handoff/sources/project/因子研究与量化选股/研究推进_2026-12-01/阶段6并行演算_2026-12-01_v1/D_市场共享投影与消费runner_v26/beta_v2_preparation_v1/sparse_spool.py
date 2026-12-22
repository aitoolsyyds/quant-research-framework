"""Own-spool metadata cached once. Explicit metadata avoids64KiB per-month reread."""
from pathlib import Path
import struct
import pyarrow as pa,pyarrow.parquet as pq
class SpoolReader:
    def __init__(self,allowed,metadata_cap=67108864):self.allowed={str(Path(p).resolve())for p in allowed};self.cache={};self.metadata_bytes=0;self.cap=metadata_cap
    def metadata(self,path):
        p=Path(path).resolve();key=str(p)
        if key not in self.allowed:raise ValueError('UNREGISTERED_SPOOL_FILE')
        s=p.stat();stat=(s.st_size,s.st_mtime_ns)
        if key in self.cache:
            old,md=self.cache[key]
            if old!=stat:raise ValueError('OWN_SPOOL_STAT_DRIFT')
            return md
        with p.open('rb')as f:
            f.seek(0);head=f.read(4);f.seek(-8,2);tail=f.read(8);n=struct.unpack('<I',tail[:4])[0]
            if head!=b'PAR1'or tail[4:]!=b'PAR1'or n+12>s.st_size:raise ValueError('INVALID_OWN_FOOTER')
            if self.metadata_bytes+n+12>self.cap:raise ValueError('METADATA_CACHE_CAP_BEFORE_READ')
            f.seek(-8-n,2);footer=f.read(n)
        md=pq.ParquetFile(pa.BufferReader(head+footer+tail)).metadata;self.metadata_bytes+=n+12;self.cache[key]=(stat,md);return md
    def batches(self,path,rg,columns=None):
        p=Path(path);md=self.metadata(p)
        with p.open('rb')as f:
            pf=pq.ParquetFile(f,metadata=md,pre_buffer=False)
            yield from pf.iter_batches(batch_size=8192,row_groups=[rg],columns=columns,use_threads=False)
        self.metadata(p) # stat-only after read
