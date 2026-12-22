"""Three IO domains + observed memory + durable stage boundary. No data engine."""
import builtins,io,os,json,resource,sys,time
from pathlib import Path
from support import atomic_json
class Limit(RuntimeError):pass
class RecoveryHold(RuntimeError):pass
class IO:
    def __init__(self,project,run,sources,payloads,caps,restored=None):
        self.project=Path(project).resolve();self.run=Path(run).resolve();self.sources={str(Path(p).resolve())for p in sources};self.payloads={str(Path(p).resolve())for p in payloads}|self.sources
        self.caps=caps;self.restored_upper_bound=dict(restored or {k:0 for k in caps});self.used=self.restored_upper_bound.copy();self.audit_reserve=4194304;self.counts={};self.authorized=False;self.stage='bootstrap';self.open_events=[];self.originals=(builtins.open,io.open)
    def domain(self,p):
        if p in self.sources:return 'source'
        return 'derived'if p in self.payloads or str(p).startswith(str(self.run)+os.sep)else'control'
    def charge(self,p,n,action):
        d=self.domain(p)
        ceiling=self.caps[d]-(self.audit_reserve if d=='derived'and self.stage!='audit'else 0)
        if n<0 or self.used[d]+n>ceiling:raise Limit(d.upper()+'_IO_CAP_BEFORE_TRANSFER')
        self.used[d]+=n;k=(d,self.stage,p,action);self.counts[k]=self.counts.get(k,0)+n
    def refund(self,p,n,action):
        d=self.domain(p);self.used[d]-=n;self.counts[d,self.stage,p,action]-=n
    def opened(self,original,file,*a,**kw):
        if isinstance(file,int):return original(file,*a,**kw)
        p=str(Path(file).resolve());mode=a[0]if a else kw.get('mode','r');write=any(x in mode for x in 'wax+')
        if p in self.sources and write:raise Limit('IMMUTABLE_SOURCE_WRITE_OPEN')
        if p in self.payloads and not self.authorized:raise Limit('PAYLOAD_OPEN_BEFORE_ALL_GATES')
        if p.endswith('.parquet') and p not in self.payloads and not p.startswith(str(self.run)+os.sep):raise Limit('PARQUET_NOT_WHITELISTED')
        if not p.startswith(str(self.project)+os.sep):return original(file,*a,**kw)
        self.open_events.append((self.stage,p,mode));return File(original(file,*a,**kw),self,p)
    def __enter__(self):
        builtins.open=lambda f,*a,**k:self.opened(self.originals[0],f,*a,**k)
        io.open=lambda f,*a,**k:self.opened(self.originals[1],f,*a,**k);return self
    def __exit__(self,*_):builtins.open,io.open=self.originals
    def report(self):return {'used':self.used.copy(),'restored_prior_upper_bound':self.restored_upper_bound,'this_attempt_measured_transfer':{d:sum(n for(k,s,p,a),n in self.counts.items()if k==d)for d in self.caps},'caps':self.caps,'entries':[{'domain':d,'stage':s,'path':p,'action':a,'bytes':n}for(d,s,p,a),n in sorted(self.counts.items())],'measurement':'LogicalPythonfiletransfer incl footer/prefetch/hash/control,notphysicaldisk/native-code-loaderIO'}
class File:
    def __init__(self,f,ledger,path):self.f=f;self.ledger=ledger;self.path=path
    def __getattr__(self,n):return getattr(self.f,n)
    def __enter__(self):return self
    def __exit__(self,*_):self.f.close()
    def __iter__(self):return self
    def __next__(self):
        r=self.readline()
        if not r:raise StopIteration
        return r
    def close(self):return self.f.close()
    def read(self,n=-1):
        if n<0:
            off=self.f.tell();self.f.seek(0,2);n=self.f.tell()-off;self.f.seek(off)
        self.ledger.charge(self.path,n,'read');r=self.f.read(n);actual=len(r.encode()if isinstance(r,str)else r);self.ledger.refund(self.path,n-actual,'read');return r
    def readinto(self,b):x=self.read(len(b));b[:len(x)]=x;return len(x)
    def readline(self,n=-1):
        # Public calendar only: bounded by remaining budget before native readline.
        d=self.ledger.domain(self.path)
        if self.ledger.used[d]+os.fstat(self.f.fileno()).st_size>self.ledger.caps[d]:raise Limit('READLINE_CAP')
        r=self.f.readline(n);self.ledger.charge(self.path,len(r.encode()if isinstance(r,str)else r),'read');return r
    def write(self,b):self.ledger.charge(self.path,len(b.encode()if isinstance(b,str)else b),'write');return self.f.write(b)
class Memory:
    def __init__(self,caps):self.caps=caps;self.peak_RSS=0;self.peak_Arrow_pool=0;self.max_table={};self.samples=[]
    def sample(self,stage,table=None,kind='active'):
        import pyarrow as pa
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024);pool=pa.total_allocated_bytes();n=table.nbytes if table is not None else 0
        self.peak_RSS=max(self.peak_RSS,rss);self.peak_Arrow_pool=max(self.peak_Arrow_pool,pool);self.max_table[kind]=max(self.max_table.get(kind,0),n)
        if pool>self.caps['Arrow_pool']or rss>self.caps['RSS']or n>self.caps['history'if kind=='history'else'active']:raise Limit('OBSERVED_MEMORY_CAP')
        if len(self.samples)<5000:self.samples.append({'stage':stage,'RSS':rss,'Arrow_pool':pool,'table_nbytes':n,'kind':kind})
    def report(self):return {'observed_RSS_highwater':self.peak_RSS,'observed_Arrow_pool_highwater':self.peak_Arrow_pool,'observed_table_nbytes_highwater':self.max_table,'samples':self.samples,'meaning':'RealPyArrowallocator/nbytes and OSprocesshighwater; encodedParquetuncompressedmetadata isnotArrowmeasurement'}
class Boundary:
    def __init__(self,root,ledger,identity,resume=False):
        self.root=Path(root);self.file=self.root/'checkpoint.json';self.ledger=ledger;self.identity=identity;self.pending=None;self.completed=[]
        if self.file.exists():
            c=json.loads(self.file.read_text())
            if not resume or c['identity']!=identity:raise RecoveryHold('RESUME_IDENTITY_REQUIRED')
            if c['pending']:raise RecoveryHold('UNCERTAIN_STAGE_IO_OR_SOURCE_READ:'+c['pending'])
            self.completed=c['completed']
    def save(self):atomic_json(self.file,{'identity':self.identity,'pending':self.pending,'completed':self.completed,'used_upper_bound':{k:v+(4194304 if k=='derived'else 0)for k,v in self.ledger.used.items()},'checkpoint_tail_reserve':4194304})
    def begin(self,key):
        if key in self.completed:return False
        self.pending=key;self.save();return True
    def commit(self,key):
        if self.pending!=key:raise RecoveryHold('COMMIT_WITHOUT_MATCHING_BEGIN')
        self.completed.append(key);self.pending=None;self.save()
