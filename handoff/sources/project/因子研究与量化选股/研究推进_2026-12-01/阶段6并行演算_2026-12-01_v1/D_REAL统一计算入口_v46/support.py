"""Small public-code cache and isolated imports; never a provider/data reader."""
from pathlib import Path
from functools import lru_cache
from contextlib import contextmanager
from decimal import Decimal
from fractions import Fraction
from datetime import date,datetime
import json,hashlib,importlib.util,sys,threading,os
H=Path(__file__).resolve().parent;BASE=H.parent;LOCK=threading.RLock();CACHE={};READS=[];ACTIVE=False
ALIASES=('runtime','bridge','real_context','context','component','api','native','stable_project','stable_fosc','dependencies','consumer','input_checks','rickshaw_project','frozen_dependencies','phase_domain_v19','interval_export')
FORBIDDEN={'dependency_windows.json','read_scope_incident.json','incident_command_excerpt.txt','raw_values.json','raw_results.json','features_REAL.json','033_native_key_effective.json','age_REAL.json','fam_REAL.json','beta_REAL.json','real_results.json'}
ORIG_BYTES=Path.read_bytes;ORIG_TEXT=Path.read_text

def canonical(x):
 def norm(v):
  if isinstance(v,dict):
   if all(type(k)is str for k in v):return {k:norm(a)for k,a in sorted(v.items())}
   return {'__typed_map__':[[norm(k),norm(a)]for k,a in sorted(v.items(),key=lambda z:repr(z[0]))]}
  if isinstance(v,(tuple,list)):return [norm(a)for a in v]
  if isinstance(v,(date,datetime)):return {'__datetime__':v.isoformat()}
  if isinstance(v,Decimal):return {'__Decimal__':str(v)}
  if isinstance(v,Fraction):return {'__Fraction__':str(v)}
  if isinstance(v,(bytes,bytearray,memoryview)):return {'__bytes_sha256__':hashlib.sha256(v).hexdigest(),'length':len(v)}
  if type(v).__module__.startswith('numpy'):
   import numpy as np
   if isinstance(v,np.ndarray):
    if v.dtype.hasobject or not v.flags.c_contiguous:raise TypeError('CONTIGUOUS_NONOBJECT_TYPED_ARRAY_REQUIRED')
    return {'__ndarray__':{'dtype':v.dtype.str,'shape':list(v.shape),'bytes_sha256':hashlib.sha256(memoryview(v).cast('B')).hexdigest()}}
   if isinstance(v,np.generic):return {'__numpy_scalar__':str(v.dtype),'value':norm(v.item())}
  if v is None or type(v)in(str,int,float,bool):return v
  raise TypeError('EXPLICIT_TYPED_INPUT_FINGERPRINT_REQUIRED:'+type(v).__name__)
 return json.dumps(norm(x),sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)
def digest(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
@lru_cache(maxsize=1)
def catalog():return json.loads(ORIG_TEXT(H/'catalog.json'))
def check_path(p):
 p=Path(p).resolve()
 if p.name in FORBIDDEN or p.suffix in ['.parquet','.npz','.npy','.csv','.gz','.zip','.duckdb']or any(x in p.parts for x in ['runs','facts','quality','target_parts','months']):raise ValueError('NO_IMPLICIT_DATA_OR_OLD_RESULT_IO:'+str(p))
 return p

def public_bytes(p):
 p=check_path(p);st=p.stat()
 if p in CACHE:
  old,b=CACHE[p]
  if old!=(st.st_size,st.st_mtime_ns):raise ValueError('PUBLIC_CACHE_SOURCE_STAT_DRIFT')
  return b
 b=ORIG_BYTES(p)
 if sum(r['bytes']for r in READS)+len(b)>67108864:raise ValueError('PUBLIC_METADATA64MIB')
 CACHE[p]=((st.st_size,st.st_mtime_ns),b);READS.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()));return b

def public_text(p,encoding=None,errors=None):return public_bytes(p).decode(encoding or'utf-8',errors or'strict')
def audit(event,args):
 if not ACTIVE:return
 if event in ['socket.connect','subprocess.Popen']:raise ValueError('NO_EXTERNAL_MODEL_NETWORK_OR_CLI_IN_CALCULATE')
 if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
  p=Path(os.fsdecode(args[0])).resolve()
  if p.is_relative_to(BASE.parents[2]):
   if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT):
    if not p.is_relative_to(H):raise ValueError('NO_UPSTREAM_WRITES')
   else:check_path(p)
sys.addaudithook(audit)
@contextmanager
def isolated():
 global ACTIVE
 with LOCK:
  paths=sys.path[:];old={k:sys.modules.pop(k,None)for k in ALIASES};previous=ACTIVE;ACTIVE=True;beforebytes=Path.read_bytes;beforetext=Path.read_text;Path.read_bytes=public_bytes;Path.read_text=public_text
  try:yield
  finally:
   Path.read_bytes=beforebytes;Path.read_text=beforetext;ACTIVE=previous;sys.path[:]=paths
   for k,v in old.items():
    if v is None:sys.modules.pop(k,None)
    else:sys.modules[k]=v

def module(name,path):
 path=check_path(path);s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;exec(compile(public_bytes(path),str(path),'exec'),m.__dict__);return m
