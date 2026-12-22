"""Archive an exact reviewed whitelist; never glob data or transform facts."""
from pathlib import Path
import os,json,hashlib,tarfile,datetime,sys,shutil,argparse
HERE=Path(__file__).resolve().parent
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write_json(p,d):
 p=Path(p);q=p.with_suffix(p.suffix+'.pending');q.write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n');os.replace(q,p)
def stamp():return datetime.datetime.now(datetime.timezone.utc).isoformat()
class HashRead:
 def __init__(self,f):self.f=f;self.h=hashlib.sha256();self.n=0
 def read(self,n):
  b=self.f.read(n);self.h.update(b);self.n+=len(b);return b
class HashWrite:
 def __init__(self,f):self.f=f;self.h=hashlib.sha256();self.n=0
 def write(self,b):
  n=self.f.write(b)
  if n!=len(b):raise IOError('short archive write')
  self.h.update(b);self.n+=n;return n
 def flush(self):return self.f.flush()
def same_stat(p,entry):
 s=Path(p).stat()
 if s.st_size!=entry['bytes'] or s.st_mtime_ns!=entry['mtime_ns']:raise RuntimeError('source changed '+str(p))
 return s

def pack_one(entries,out,package_id,closure_hash):
 out=Path(out);out.mkdir(exist_ok=True,parents=True);dest=out/(package_id+'.tar');receipt=out/(package_id+'.json');temp=out/(package_id+'.tar.pending')
 if receipt.exists():
  prev=json.loads(receipt.read_text());assert prev['closure_sha256']==closure_hash and dest.stat().st_size==prev['bytes']
  for e in entries:same_stat(e['source_path'],e)
  return prev,False
 if temp.exists() or dest.exists():raise RuntimeError('incomplete attempt preserved; do not overwrite '+str(dest))
 results=[]
 with temp.open('xb') as f:
  w=HashWrite(f)
  with tarfile.open(fileobj=w,mode='w|',format=tarfile.PAX_FORMAT,bufsize=1024*1024) as tar:
   for entry in entries:
    p=Path(entry['source_path']);st=same_stat(p,entry);name=entry['restore_relative_path']
    if Path(name).is_absolute() or '..' in Path(name).parts:raise ValueError('unsafe restore path')
    info=tarfile.TarInfo(name);info.size=st.st_size;info.mode=0o644;info.mtime=st.st_mtime_ns//10**9;info.pax_headers={'mtime':str(st.st_mtime_ns//10**9)+'.'+str(st.st_mtime_ns%10**9).zfill(9)}
    with p.open('rb') as raw:
     r=HashRead(raw);tar.addfile(info,r)
    same_stat(p,entry);actual=r.h.hexdigest()
    if r.n!=entry['bytes']:raise RuntimeError('source stream short read '+str(p))
    if entry['sha256'] and actual!=entry['sha256']:raise RuntimeError('source checksum mismatch '+str(p))
    results.append({'source_path':str(p),'restore_relative_path':name,'bytes':r.n,'mtime_ns':st.st_mtime_ns,'sha256':actual,'checksum_evidence':'existing frozen digest matched during stream' if entry['sha256'] else 'new digest computed during packing stream','tables':entry.get('tables',[]),'roles':entry.get('roles',[])})
  w.flush();os.fsync(f.fileno());size=w.n;digest=w.h.hexdigest()
 if size>512*1024**2:raise RuntimeError('oversized package retained pending')
 # Read headers only (seek over payload), no second full byte hash or source read.
 with tarfile.open(temp,'r:') as tf:members=[(m.name,m.size) for m in tf]
 if members!=[(x['restore_relative_path'],x['bytes']) for x in results]:raise RuntimeError('archive member manifest mismatch')
 os.replace(temp,dest)
 result={'status':'PACKAGE_COMMITTED_LOCAL_NOT_UPLOADED','package_id':package_id,'path':str(dest),'bytes':size,'sha256':digest,'closure_sha256':closure_hash,'created_at_utc':stamp(),'members':results,'header_manifest_verified':True,'source_stream_passes':1,'fact_decodes':0,'source_stat_before_after':True}
 write_json(receipt,result);return result,True

def run():
 ap=argparse.ArgumentParser();ap.add_argument('--package',action='append');ap.add_argument('--all',action='store_true');args=ap.parse_args()
 if not args.all and not args.package:raise ValueError('explicit packages or --all required')
 closure_path=HERE/'closure_manifest.json';closure=json.loads(closure_path.read_text());plan=json.loads((HERE/'package_plan.json').read_text());entries={e['source_path']:e for e in closure['files']};bind=sha(closure_path);selected=[p for p in plan['packages'] if args.all or p['package_id'] in args.package]
 if args.package and set(args.package)!={p['package_id'] for p in selected}:raise ValueError('unknown package')
 output=HERE/'packages';output.mkdir(exist_ok=True);journal=HERE/'pack_progress.jsonl'
 # Budget is finite: outstanding package bytes +8GiB, never delete sources.
 remaining=sum(p['estimated_tar_bytes_upper'] for p in selected if not(output/(p['package_id']+'.json')).exists())
 if shutil.disk_usage(HERE).free<remaining+8*1024**3:raise RuntimeError('insufficient disk before source stream')
 write_json(HERE/'run_state.json',{'status':'RUNNING','pid':os.getpid(),'closure_sha256':bind,'start_utc':stamp(),'selected':[p['package_id'] for p in selected]})
 try:
  for planpart in selected:
   result,wrote=pack_one([entries[p] for p in planpart['members']],output,planpart['package_id'],bind)
   with journal.open('a') as f:f.write(json.dumps({'at':stamp(),'package_id':result['package_id'],'bytes':result['bytes'],'status':'COMMITTED' if wrote else 'REUSED_NO_SOURCE_READ','pid':os.getpid()},ensure_ascii=False)+'\n')
   print(json.dumps({'package_id':result['package_id'],'bytes':result['bytes'],'wrote':wrote},ensure_ascii=False),flush=True)
  write_json(HERE/'run_state.json',{'status':'COMPLETE_SELECTED_PACKAGES','pid':os.getpid(),'closure_sha256':bind,'end_utc':stamp(),'selected':[p['package_id'] for p in selected]})
 except BaseException as e:
  write_json(HERE/'run_state.json',{'status':'FAILED_PRESERVED','pid':os.getpid(),'closure_sha256':bind,'end_utc':stamp(),'error':str(e)});raise
if __name__=='__main__':run()
