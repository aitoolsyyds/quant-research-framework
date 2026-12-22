"""Project logical reads, split payload/checkpoint vs controls; not disk telemetry."""
import builtins,io,os
from pathlib import Path
from collections import Counter


class Wrapped:
    def __init__(self,f,path,meter,category):self.f=f;self.path=path;self.meter=meter;self.category=category
    def __getattr__(self,k):return getattr(self.f,k)
    def __enter__(self):return self
    def __exit__(self,*a):return self.f.__exit__(*a)
    def read(self,*a):
        x=self.f.read(*a);self.meter.charge(self.path,len(x.encode('utf-8'))if isinstance(x,str)else len(x),self.category);return x
    def readline(self,*a):
        x=self.f.readline(*a);self.meter.charge(self.path,len(x.encode('utf-8'))if isinstance(x,str)else len(x),self.category);return x
    def readlines(self,*a):
        x=self.f.readlines(*a);self.meter.charge(self.path,sum(len(y.encode('utf-8'))if isinstance(y,str)else len(y)for y in x),self.category);return x
    def readinto(self,b):
        n=self.f.readinto(b);self.meter.charge(self.path,n or 0,self.category);return n
    def __iter__(self):return self
    def __next__(self):
        line=self.readline()
        if not line:raise StopIteration
        return line


class Meter:
    def __init__(self,project,payloads,output,data_cap,control_cap,combined_cap):
        self.project=Path(project).resolve();self.payloads={str(Path(x).resolve())for x in payloads};self.output=Path(output).resolve()
        self.caps={'data':data_cap,'control':control_cap};self.combined_cap=combined_cap;self.bytes=Counter();self.reads=Counter();self.opens=Counter();self.authorized=False
        self.original_builtin=builtins.open;self.original_io=io.open
    def category(self,path):
        p=Path(path).resolve();q=str(p)
        if not p.is_relative_to(self.project):return None
        if p.is_relative_to(self.project/'.venv-qlib'):return None
        if q in self.payloads:return 'data'
        if p.is_relative_to(self.output):return 'data'
        if p.suffix in ('.parquet','.arrow','.ipc','.csv','.gz','.npy','.sqlite','.duckdb'):
            raise PermissionError('UNLISTED_DATA_PATH: '+q)
        if '/D_市场共享投影与消费runner_v26/'in q and '/runs/'in q:
            raise PermissionError('UNLISTED_PRODUCER_BODY: '+q)
        return 'control'
    def charge(self,path,n,category):
        if category is None:return
        if self.bytes[category]+n>self.caps[category]or sum(self.bytes.values())+n>self.combined_cap:raise RuntimeError('LOGICAL_IO_BUDGET_BEFORE_CHARGE')
        self.bytes[category]+=n;self.reads[str(path),category]+=n
    def opening(self,original,file,mode='r',*a,**kw):
        if isinstance(file,(str,bytes,os.PathLike))and('r'in mode or '+'in mode):
            p=Path(file).resolve();cat=self.category(p)
            if cat=='data'and str(p)in self.payloads:
                if not self.authorized:raise PermissionError('PAYLOAD_ACCESS_BEFORE_ACTUAL_GUARD')
                if self.opens[str(p),cat]:raise RuntimeError('PAYLOAD_REOPEN_REJECT: '+str(p))
            if cat is not None:
                size=p.stat().st_size
                if size>self.caps[cat]-self.bytes[cat]or size>self.combined_cap-sum(self.bytes.values()):raise RuntimeError('FILE_READ_BUDGET_PREFLIGHT: '+str(p))
                self.opens[str(p),cat]+=1
                return Wrapped(original(file,mode,*a,**kw),p,self,cat)
        return original(file,mode,*a,**kw)
    def __enter__(self):
        builtins.open=lambda f,m='r',*a,**k:self.opening(self.original_builtin,f,m,*a,**k)
        io.open=lambda f,m='r',*a,**k:self.opening(self.original_io,f,m,*a,**k)
        return self
    def __exit__(self,*a):builtins.open=self.original_builtin;io.open=self.original_io
    def report(self):
        return {'read_bytes':dict(self.bytes),'combined_read_bytes':sum(self.bytes.values()),'paths':[{'path':p,'category':c,'bytes':n,'opens':self.opens[p,c]}for(p,c),n in sorted(self.reads.items())],
                'basis':'Python logical application/project read transfers through builtins.open/io.open/Path; code and metadata explicitly read/pinned. Not OS disk IO; native/import-loader internal reads and installed-environment imports outside this application meter are not claimed. Output writes reported under output caps separately.'}
