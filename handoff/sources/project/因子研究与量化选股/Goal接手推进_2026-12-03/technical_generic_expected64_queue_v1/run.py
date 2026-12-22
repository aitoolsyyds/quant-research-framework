"""Bounded64-scope serial original CLI, no producer and no retry of partials."""
from pathlib import Path
import sys,json,hashlib,subprocess,os,time,fcntl
H=Path(__file__).resolve().parent;G=H.parent;GEN=G/'technical_generic_scope_execution_v2';PY=G.parents[1]/'.venv-qlib/bin/python'
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def pin(p):
 p=Path(p);h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):n+=len(b);h.update(b)
 return dict(path=str(p.resolve()),bytes=n,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def save(p,d):
 with Path(p).open('x')as f:json.dump(d,f,indent=2);f.write('\n')
 return pin(p)
def cpuwait(attempt):
 while True:
  v=[]
  for i in range(3):
   v.append(sum(float(x)for x in subprocess.check_output(['ps','-axo','%cpu='],text=True).split()))
   if i<2:time.sleep(5)
  with(attempt/'CPU_WINDOWS.jsonl').open('a')as f:f.write(json.dumps(dict(at=time.time(),cpu=v,allowed=max(v)<=1650))+'\n')
  if max(v)<=1650:return
  time.sleep(15)
def verify(r):
 o=Path(r['write_path']);assert o==GEN/'scopes'/f"bucket_{r['bucket']:02d}"/r['year'] and r['bucket']not in [8,27,30,44],'EXACT_GENERIC_NS1_OWNER';e=doc(o/'EXPECTED_READY.json');pre=doc(o/'PRESPECIFIED_READY.json');t=doc(o/'TARGETS.json');l=doc(o/'native/scope/expected.launch.json');x=doc(o/'native/scope/expected.exit.json');rel=doc(o/'PRODUCTION_RELEASE.json')
 assert e['year']==r['year'] and e['bucket']==r['bucket'] and e['target_sha256']==t['target_sha256'] and e['component_keys']==r['keys'] and len(e['expected_rows'])+len(e['stc_expected_rows'])==pre['sample_cases']==r['sample_cases'] and e['tolerance']==dict(abs=1e-12,rel=1e-12)
 assert l['argv']==[str(PY),'-B','-u',str(o/'recover.py'),'expected','scope'] and l['rss_cap']==1<<30 and x['source']=='OWN_SUBPROCESS_WAIT'and x['native_exit']==0 and x['reason']is None and x['pid']==l['pid'] and x['identity']==l['identity'] and x['peak_sampled_rss']<=1<<30 and x['seconds']<=7200
 assert rel['expected_exit']==pin(o/'native/scope/expected.exit.json') and all(any(z==pin(o/n)for z in rel['pins'])for n in ['EXPECTED_READY.json','ordered_sample_dependencies.json','read_ledger.json'])
 return dict(year=r['year'],bucket=r['bucket'],keys=r['keys'],samples=r['sample_cases'],expected=pin(o/'EXPECTED_READY.json'),release=pin(o/'PRODUCTION_RELEASE.json'),launch=pin(o/'native/scope/expected.launch.json'),exit=pin(o/'native/scope/expected.exit.json'),readset=pin(o/'read_ledger.json'),not_full_native_input_qa=True,production_calls=0)
def cli(action,r,a):
 argv=[str(PY),'-B','-u',str(GEN/'run.py'),action,str(r['bucket']),r['year']]
 with(a/(action+'.log')).open('x')as log:
  p=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,start_new_session=True);identity=process_identity(p.pid);assert identity
  save(a/(action+'.launch.json'),dict(pid=p.pid,identity=identity,argv=argv));start=time.monotonic();code=p.wait()
 save(a/(action+'.exit.json'),dict(pid=p.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',seconds=time.monotonic()-start))
 assert code==0,'ORIGINAL_CLI_FAILED_PRESERVE_NO_RETRY'
def main():
 assert sys.argv[1:]in [['pilot'],['continue']];mode=sys.argv[1]
 for p in doc(H/'RELEASE.json')['pins']:assert pin(p['path'])==p
 plan=doc(H/'PLAN.json');assert pin(GEN/'RELEASE.json')==plan['generic_release'] and pin(GEN/'PLAN.json')==plan['generic_plan']
 with(H/'queue.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  save(H/(mode+'_STARTED.json'),dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.orig_argv),release=pin(H/'RELEASE.json')))
  rows=plan['scopes'][:1]if mode=='pilot'else plan['scopes']
  for r in rows:
   result=H/('RESULT_'+f"{r['bucket']:02d}_{r['year']}"+'.json');o=Path(r['write_path'])
   if result.exists():assert doc(result)==verify(r);continue
   assert not o.exists(),'EXISTING_UNOWNED_OR_PARTIAL_SCOPE_NO_AUTORETRY'
   a=H/f"{r['bucket']:02d}_{r['year']}";a.mkdir(exist_ok=False);cpuwait(a);cli('bind',r,a);cli('expected',r,a);save(result,verify(r))
  save(H/(mode+'_TERMINAL.json'),dict(status='ORIGINAL_EXPECTED_NATIVE0_WAIT_ROOT_NOT_PRODUCTION',records=[doc(H/('RESULT_'+f"{r['bucket']:02d}_{r['year']}"+'.json'))for r in rows],production_calls=0))
if __name__=='__main__':main()
