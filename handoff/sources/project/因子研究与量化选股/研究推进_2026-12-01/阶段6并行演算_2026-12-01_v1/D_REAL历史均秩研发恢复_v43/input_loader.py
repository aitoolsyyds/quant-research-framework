"""Original D42 prepare method with a new authorized once-only read round and explicit ledger."""
from pathlib import Path
import importlib.util,sys,json,hashlib
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent
p=H.parent/'D_REAL历史均秩研发两项共享接入_v42/input_loader.py'
s=importlib.util.spec_from_file_location('_D43_FROZEN_D42_INPUT_PREPARE',p);old=importlib.util.module_from_spec(s);sys.modules[s.name]=old;s.loader.exec_module(old)
class Inputs(old.Inputs):
    def __init__(self,plan,progress):
        self.plan=plan;self.progress=progress;self.files={x['path']:x for x in plan['readset']};self.reads={};self.bytes=0;self.schemas={}
    def read(self,f):
        p=Path(f['path']);st=p.stat()
        if(st.st_size,st.st_mtime_ns)!=(f['bytes'],f['mtime_ns']):raise ValueError('EXACT_D22_STAT_DRIFT')
        if str(p)in self.reads:raise ValueError('NO_REOPEN_IN_D43_ROUND')
        buf=p.read_bytes();self.bytes+=len(buf);digest=hashlib.sha256(buf).hexdigest()
        if self.bytes>self.plan['new_shared_payload_max']or self.plan['baseline_old_input_plus_diagnostics']+self.bytes>self.plan['cumulative_read_cap']:raise ValueError('CUMULATIVE64MIB')
        if len(buf)!=f['bytes']or digest!=f['sha256']:raise ValueError('EXACT_D22_HASH_DRIFT')
        self.reads[str(p)]=dict(bytes=len(buf),sha256=digest,opens=1,kind=f['kind'],round='D43')
        if f['kind']in ['facts','quality','qualification','identity_overlay','coverage']:
            t=pq.read_table(pa.BufferReader(buf),use_threads=False);self.schemas.setdefault(f['kind'],str(t.schema));return t
        return buf
