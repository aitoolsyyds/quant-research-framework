"""Dedicated Beta QA boundaries. Public fixture tests do not activate REAL input."""
from pathlib import Path
import json,hashlib,os,time,sys,resource,zoneinfo
class StopQA(RuntimeError):pass
def canonical(x):return json.dumps(x,sort_keys=True,separators=(',',':'),default=str,allow_nan=False)
def sha(b):return hashlib.sha256(b).hexdigest()
class Meter:
 def __init__(self,caps,root,payloads,calendar):
  self.caps=caps;self.root=Path(root).resolve();self.payloads={str(Path(x).resolve())for x in payloads};self.calendar=str(Path(calendar).resolve());self.used=dict(payload=0,control=0,checkpoint=0);self.events=[];self.authorized=False;self.active=True;self.payloadopens={};self.timezone_roots=[Path(x).resolve()for x in zoneinfo.TZPATH];self.native_loads=set();self.output_storage_cap=None;self.json_streams=[]
 def charge(self,domain,n,path,op):
  if type(n)is not int or n<0:raise StopQA('INVALID_IO_CHARGE')
  if self.used[domain]+n>self.caps[domain]or sum(self.used.values())+n>self.caps['combined']:raise StopQA('IO_CAP_BEFORE_'+op)
  self.used[domain]+=n;self.events.append(dict(domain=domain,bytes=n,path=str(path),operation=op))
 def audit(self,event,args):
  if not self.active:return
  if event=='import'and len(args)>1 and isinstance(args[1],str)and Path(args[1]).suffix in ['.so','.dylib']:
   p=Path(args[1]).resolve()
   if str(p)not in self.native_loads:self.charge('control',p.stat().st_size,p,'native_module_file_size_reserve');self.native_loads.add(str(p))
   return
  if event!='open'or not isinstance(args[0],(str,bytes)):return
  p=Path(os.fsdecode(args[0])).resolve();mode=args[1];flags=args[2]or 0;write=(isinstance(mode,str)and any(x in mode for x in 'wax+'))or bool(flags&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND))
  if write:
   if not p.is_relative_to(self.root):raise StopQA('WRITE_OUTSIDE_QA_ROOT')
   return # actual write bytes precharged by dedicated writer, no generic writer used
  s=str(p)
  if s in self.payloads:
   if not self.authorized:raise StopQA('PAYLOAD_BEFORE_GUARD')
   if self.payloadopens.get(s,0):raise StopQA('D_PAYLOAD_REOPEN')
   self.charge('payload',p.stat().st_size,s,'read');self.payloadopens[s]=1
  elif p.is_relative_to(self.root/'vectors'):
   if p.suffix!='.bin':raise StopQA('UNKNOWN_VECTOR_FORMAT')
   self.charge('payload',p.stat().st_size,s,'spill_read')
  elif p.is_relative_to(self.root):self.charge('checkpoint',p.stat().st_size,s,'read')
  else:
   if s!=self.calendar and not any(p.is_relative_to(t)for t in self.timezone_roots) and not(p.parent.name.endswith('.dist-info')and p.parent.parent.name=='site-packages'and p.name in ['METADATA','WHEEL','RECORD','entry_points.txt','top_level.txt']) and p.suffix.lower()not in ['.py','.pyc','.json','.so','.dylib','.pth','.txt','.pem']:raise StopQA('UNLISTED_EXTERNAL_DATA_PATH:'+s)
   self.charge('control',p.stat().st_size,s,'read')
 def report(self):return dict(used=self.used.copy(),caps=self.caps.copy(),events=list(self.events),payloadopens=self.payloadopens.copy(),json_streams=list(self.json_streams))
def put(path,obj,meter=None):
 """Exact old JSON format, 64KiB writes, no full serialized str/bytes copy."""
 p=Path(path);temp=p.with_name(p.name+'.tmp')
 if temp.exists():raise StopQA('EXISTING_JSON_TEMP_REQUIRES_RECONCILIATION')
 storage=0
 if meter and meter.output_storage_cap is not None:
  storage=sum(f.stat().st_size for f in meter.root.rglob('*')if f.is_file()and not f.is_relative_to(meter.root/'vectors'))
 encoder=json.JSONEncoder(ensure_ascii=False,indent=2,default=str,allow_nan=False)
 digest=hashlib.sha256();total=0;chunks=0;peak=0;buf=bytearray()
 with temp.open('xb')as out:
  def flush():
   nonlocal total,chunks,peak
   if not buf:return
   if meter:
    if meter.output_storage_cap is not None and storage+total+len(buf)>meter.output_storage_cap:raise StopQA('OUTPUT_STORAGE_CAP_BEFORE_WRITE')
    meter.charge('checkpoint',len(buf),p,'stream_write')
   out.write(buf);digest.update(buf);total+=len(buf);chunks+=1;peak=max(peak,len(buf));buf.clear()
  for token in encoder.iterencode(obj):
   for i in range(0,len(token),16384):
    part=token[i:i+16384].encode('utf-8')
    if len(buf)+len(part)>65536:flush()
    buf.extend(part)
  if len(buf)+1>65536:flush()
  buf.extend(b'\n');flush()
 os.replace(temp,p)
 info=dict(path=str(p),bytes=total,chunks=chunks,max_write_bytes=peak)
 if meter:meter.json_streams.append(info)
 put.last_stream=info
 return dict(path=str(p),bytes=total,sha256=digest.hexdigest())
def read_pin(pin):
 p=Path(pin['path']);b=p.read_bytes()
 if len(b)!=pin['bytes']or sha(b)!=pin['sha256']:raise StopQA('PIN_MISMATCH:'+str(p))
 return b
class Boundary:
 def __init__(self,root,identity,meter,resume=False):
  self.path=Path(root)/'checkpoint.json';self.identity=identity;self.meter=meter;self.done=[];self.pending=None
  if self.path.exists():
   d=json.loads(self.path.read_bytes())
   if not resume or d['identity']!=identity or d['pending']is not None:raise StopQA('UNCERTAIN_OR_DIFFERENT_RUN_NO_AUTO_REPLAY')
   self.done=d['done'];old=d['io_used']
   for k,v in old.items():meter.used[k]+=v
   if any(meter.used[k]>meter.caps[k]for k in old)or sum(meter.used.values())>meter.caps['combined']:raise StopQA('RESTORED_IO_CAP')
 def save(self):put(self.path,dict(identity=self.identity,done=self.done,pending=self.pending,io_used=self.meter.used.copy()),self.meter)
 def begin(self,key):
  if key in self.done:return False
  self.pending=key;self.save();return True
 def commit(self,key):
  if self.pending!=key:raise StopQA('COMMIT_IDENTITY')
  self.done.append(key);self.pending=None;self.save()
def sample_memory(limit,active_bytes=0,active_limit=268435456):
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 if rss>limit or active_bytes>active_limit:raise StopQA('MEMORY_CAP')
 return dict(RSS=rss,active=active_bytes)

def finish_report(root,meter):
 """Persist final counted upper bound including a small self-write reserve."""
 root=Path(root);report_pin=put(root/'IO.json',meter.report(),meter);reserve=65536
 if meter.output_storage_cap is not None:
  storage=sum(f.stat().st_size for f in root.rglob('*')if f.is_file()and not f.is_relative_to(root/'vectors'))
  if storage+reserve>meter.output_storage_cap:raise StopQA('FINAL_REPORT_STORAGE_RESERVE')
 meter.charge('checkpoint',reserve,root/'IO_END.json','final_summary_selfwrite_upper_reserve')
 pin=put(root/'IO_END.json',dict(status='FINAL_IO_UPPER_BOUND',used_upper_bound=meter.used.copy(),caps=meter.caps.copy(),report=report_pin,selfwrite_reserve_bytes=reserve,selfwrite_basis='This report actual bytes <=65536, charged before write; not an uncounted final file.'),None)
 if pin['bytes']>reserve:raise StopQA('FINAL_REPORT_EXCEEDS_RESERVED_BYTES')
 return pin
