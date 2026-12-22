"""One original native-year CLI, original phase supervisors/checker unchanged."""
from pathlib import Path
import sys,os,json,subprocess,time,hashlib,fcntl
H=Path(__file__).resolve().parent;G=H.parent;P=G/'technical_ns2_production_candidate_v3';OWN=P/'scopes/bucket_27/2025/ns1';PY=G.parents[1]/'.venv-qlib/bin/python'
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def pin(path):
 path=Path(path);h=hashlib.sha256();n=0
 with path.open('rb')as f:
  for block in iter(lambda:f.read(1<<20),b''):n+=len(block);h.update(block)
 return dict(path=str(path.resolve()),bytes=n,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def save(name,value):
 path=H/name
 with path.open('x')as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(path)
def main():
 for ref in doc(H/'RELEASE.json')['pins']:assert pin(ref['path'])==ref,'LOCAL_EXECUTION_RELEASE_DRIFT'
 pre=doc(H/'PREFLIGHT.json');assert pre['native']==109467 and pre['keys']==79000 and pre['original_sample_count']==16 and pre['annual_output_cap']==256<<20
 assert pin(OWN/'PRODUCTION_RELEASE.json')==pre['original_release']
 assert not(OWN/'runs/109467').exists()and not(OWN/'CHECK_109467.json').exists()and not list((OWN/'native').glob('109467*'))and not list((OWN/'segments').glob('109467*')),'NO_AUTORETRY_OR_RECOMPUTE'
 with(H/'execution.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  argv=[str(PY),'-B','-u',str(P/'run.py'),'native','27','2025','ns1','109467'];env=os.environ.copy()
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:env[key]='2'
  start=time.monotonic()
  with(H/'original_cli.log').open('x')as log:
   child=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,start_new_session=True,env=env);identity=process_identity(child.pid);assert identity is not None
   save('LAUNCH.json',dict(owner_pid=os.getpid(),owner_identity=process_identity(os.getpid()),pid=child.pid,identity=identity,argv=argv,source_release=pin(H/'RELEASE.json'),preflight=pin(H/'PREFLIGHT.json'),original_production_release=pre['original_release'],original_per_phase_rss=1<<30,threads=2,original_per_phase_seconds=7200,whole_native_year_output_cap=256<<20,production_native_concurrency=1,formal_credit=0))
   code=child.wait()
  save('EXIT.json',dict(pid=child.pid,identity=identity,argv=argv,native_exit=code,source='OWN_SUBPROCESS_WAIT',seconds=time.monotonic()-start,formal_credit=0))
  if code!=0:
   save('FAILED.json',dict(status='ORIGINAL_NATIVE_YEAR_CLI_FAILED_PRESERVED_NO_RETRY',exit=pin(H/'EXIT.json'),log=pin(H/'original_cli.log'),partial_preserved=True,formal_credit=0));raise SystemExit(code)
  check=doc(OWN/'CHECK_109467.json');assert check['native']==109467 and check['all_keys_independent_arithmetic']is False
  ready=doc(OWN/'runs/109467/READY.json');assert ready['keys']==79000
  phases=[]
  for segment in range(1,7):
   task=f'109467_segment{segment:03d}';root=OWN/'native'/task
   if not root.exists():break
   launch=doc(root/'compute.launch.json');exit=doc(root/'compute.exit.json');assert exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None and exit['pid']==launch['pid']and exit['identity']==launch['identity']and launch['rss_cap']==1<<30
   assert launch['argv']==[str(PY),'-B','-u',str(OWN/'recover.py'),'compute',task]
   result=doc(OWN/'segments'/(task+'.json'));assert result['pid']==launch['pid']and result['native']==109467 and result['result']['published']<=12
   phases.append(dict(task=task,launch=pin(root/'compute.launch.json'),exit=pin(root/'compute.exit.json'),result=pin(OWN/'segments'/(task+'.json'))))
  root=OWN/'native/109467';launch=doc(root/'check.launch.json');exit=doc(root/'check.exit.json');assert exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None and exit['pid']==launch['pid']and exit['identity']==launch['identity']
  save('TERMINAL.json',dict(status='ORIGINAL_NATIVE_YEAR_FULL_STRUCTURE_STORAGE_CHECK0_FROZEN_ORIGINAL_GOLD_WAIT_ROOT',native=109467,year='2025',bucket=27,keys=79000,original_numeric_samples=16,phases=phases,check_phase=dict(launch=pin(root/'check.launch.json'),exit=pin(root/'check.exit.json')),check=pin(OWN/'CHECK_109467.json'),ready=pin(OWN/'runs/109467/READY.json'),original_cli_exit=pin(H/'EXIT.json'),not_all_key_arithmetic=True,scope60_samples_not_completed_here=True,formal_credit=0))
if __name__=='__main__':main()
