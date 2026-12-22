"""Bounded raw footer cache and small parsed-metadata LRU. No source discovery."""
from pathlib import Path
from collections import OrderedDict
import struct,hashlib
import pyarrow as pa,pyarrow.parquet as pq
class RawFooterReader:
    def __init__(self,paths,raw_cap=134217728,parsed_limit=4,allow_body=False):
        if parsed_limit<1:raise ValueError('PARSED_CACHE_POSITIVE_LIMIT')
        self.allowed={str(Path(p).resolve())for p in paths};self.raw={};self.parsed=OrderedDict();self.cap=raw_cap;self.limit=parsed_limit;self.allow_body=allow_body;self.raw_bytes=0;self.disk_footer_bytes=0;self.parse_calls=0;self.parsed_highwater=0;self.evictions=0;self.read_ranges=[]
    def metadata(self,path):
        p=Path(path).resolve();key=str(p)
        if key not in self.allowed:raise ValueError('NOT_WHITELISTED')
        st=p.stat();stamp=(st.st_size,st.st_mtime_ns)
        if key not in self.raw:
            with p.open('rb')as f:
                f.seek(0);head=f.read(4);f.seek(-8,2);tail=f.read(8);n=struct.unpack('<I',tail[:4])[0]
                if head!=b'PAR1'or tail[4:]!=b'PAR1'or n+12>st.st_size:raise ValueError('INVALID_FOOTER')
                if self.raw_bytes+n+12>self.cap:raise MemoryError('RAW_FOOTER_CAP_BEFORE_READ')
                start=st.st_size-8-n;f.seek(start);footer=f.read(n)
                if len(footer)!=n:raise ValueError('SHORT_FOOTER')
            self.raw[key]=(stamp,head+footer+tail);self.raw_bytes+=n+12;self.disk_footer_bytes+=n+12;self.read_ranges.append({'path':key,'ranges':[[0,4],[st.st_size-8,st.st_size],[start,start+n]],'footer_start':start,'bytes':n+12,'footer_sha256':hashlib.sha256(footer).hexdigest()})
        elif self.raw[key][0]!=stamp:raise ValueError('CACHED_SPOOL_STAT_DRIFT')
        if key in self.parsed:md=self.parsed.pop(key);self.parsed[key]=md;return md
        # Evict before parsing so live cache never exceeds the configured limit.
        if len(self.parsed)>=self.limit:self.parsed.popitem(last=False);self.evictions+=1
        md=pq.ParquetFile(pa.BufferReader(self.raw[key][1])).metadata;self.parse_calls+=1;self.parsed[key]=md;self.parsed_highwater=max(self.parsed_highwater,len(self.parsed));return md
    def batches(self,path,row_groups,columns=None):
        if not self.allow_body:raise PermissionError('METADATA_ONLY_NO_BODY_AUTHORITY')
        md=self.metadata(path);groups=[row_groups]if type(row_groups)is int else list(row_groups)
        with Path(path).open('rb')as f:
            pf=pq.ParquetFile(f,metadata=md,pre_buffer=False)
            yield from pf.iter_batches(batch_size=8192,row_groups=groups,columns=columns,use_threads=False)
        st=Path(path).stat()
        if(self.raw[str(Path(path).resolve())][0])!=(st.st_size,st.st_mtime_ns):raise ValueError('SPOOL_CHANGED_DURING_READ')
    def report(self):return {'raw_bytes':self.raw_bytes,'disk_footer_bytes':self.disk_footer_bytes,'parse_calls':self.parse_calls,'parsed_limit':self.limit,'parsed_highwater':self.parsed_highwater,'evictions':self.evictions,'files_cached':len(self.raw),'body_authorized':self.allow_body}
