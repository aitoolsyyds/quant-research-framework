"""Logical file-transfer ledger, not physical disk/cache statistics. Fail before IO."""
import builtins,io,os
from pathlib import Path
class TransferLimit(RuntimeError):pass
class Ledger:
    def __init__(self,cap,root,payload_whitelist,runroot):
        self.cap=cap;self.root=str(Path(root).resolve());self.allowed={str(Path(p).resolve())for p in payload_whitelist};self.runroot=str(Path(runroot).resolve());self.authorized=False;self.total=0;self.counts={};self.calls={};self.original_builtin=builtins.open;self.original_io=io.open
    def charge(self,path,n,action):
        if n<0 or self.total+n>self.cap:raise TransferLimit('TOTAL_INPUT_CHECKPOINT_IO_CAP_BEFORE_TRANSFER')
        self.total+=n;k=(path,action);self.counts[k]=self.counts.get(k,0)+n;self.calls[k]=self.calls.get(k,0)+1
    def open(self,original,file,*args,**kwargs):
        if isinstance(file,int):return original(file,*args,**kwargs)
        p=str(Path(file).resolve())
        if not(p==self.root or p.startswith(self.root+os.sep)):return original(file,*args,**kwargs)
        if p.endswith('.parquet'):
            if not self.authorized:raise TransferLimit('PRE_GUARD_PARQUET_OPEN_FORBIDDEN')
            if p not in self.allowed and not p.startswith(self.runroot+os.sep):raise TransferLimit('PARQUET_OUTSIDE_MONTHLY_WHITELIST')
        return Tracked(original(file,*args,**kwargs),self,p)
    def __enter__(self):
        builtins.open=lambda f,*a,**k:self.open(self.original_builtin,f,*a,**k)
        io.open=lambda f,*a,**k:self.open(self.original_io,f,*a,**k)
        return self
    def __exit__(self,*args):builtins.open=self.original_builtin;io.open=self.original_io
    def report(self):return {'logical_file_transfer_bytes':self.total,'cap':self.cap,'entries':[{'path':p,'action':a,'bytes':n,'calls':self.calls[p,a]}for(p,a),n in sorted(self.counts.items())],'measurement':'Python logical file transfers incl source projection, metadata, checkpoint hashes/writes/reads. No claim of physical disk bytes; native code/loader internal reads outside Python IO not included.'}
class Tracked:
    def __init__(self,f,ledger,path):self.f=f;self.ledger=ledger;self.path=path
    def __getattr__(self,k):return getattr(self.f,k)
    def __enter__(self):return self
    def __exit__(self,*args):self.close()
    def close(self):return self.f.close()
    def __iter__(self):return self
    def __next__(self):
        r=self.readline()
        if not r:raise StopIteration
        return r
    def read(self,n=-1):
        if n<0:
            pos=self.f.tell();self.f.seek(0,2);n=self.f.tell()-pos;self.f.seek(pos)
        # Reservation before transfer; actual EOF correction below.
        self.ledger.charge(self.path,n,'read');r=self.f.read(n);size=len(r.encode()if isinstance(r,str)else r)
        self.ledger.total+=size-n;self.ledger.counts[self.path,'read']+=size-n
        return r
    def readinto(self,b):
        r=self.read(len(b));b[:len(r)]=r;return len(r)
    def readline(self,n=-1):
        # Metadata line reader: bytes bound by file size, account exact returned line.
        if self.ledger.total+os.fstat(self.f.fileno()).st_size>self.ledger.cap:raise TransferLimit('LINE_READ_CAP_BEFORE_IO')
        r=self.f.readline(n);self.ledger.charge(self.path,len(r.encode()if isinstance(r,str)else r),'read');return r
    def write(self,b):
        n=len(b.encode()if isinstance(b,str)else b);self.ledger.charge(self.path,n,'write');return self.f.write(b)
