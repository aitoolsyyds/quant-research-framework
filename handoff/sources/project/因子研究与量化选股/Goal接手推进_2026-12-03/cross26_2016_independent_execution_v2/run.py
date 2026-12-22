"""Explicit independent-year selection; original runners/collector, no 2013 adoption impersonation."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import sys,os,json,fcntl,time,subprocess
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'cross26_2013_2023_execution_bridge_v1'
sys.path.insert(0,str(OLD));import binding as B
R=B.load(OLD/'run.py','_immutable_original_year_runner')
def admitted(cpu,rss,disk,pressure):
 return len(cpu)==3 and max(cpu)<=1650 and rss+(1<<30)<=18<<30 and disk>=40<<30 and pressure=='1'
def setup():
 for p in json.loads((H/'RELEASE.json').read_text())['pins']:B.checked(p)
 B.verify();return json.loads((H/'SELECTION.json').read_text())
def main():
 mode,y=sys.argv[1:];assert mode in ['preflight','run'] and y in ['2016'];selection=setup();assert selection['years']==['2016'] and selection['status']=='EXPLICIT_INDEPENDENT_YEAR_SELECTION_NOT_2013_PILOT_ADOPTION'
 a=B.adoption(y);q=B.doc(B.queue_ref(y));assert q['keys']==a['keys'] and q['sample_count']==a['sample_count']==312 and len(q['jobs'])==16
 owner=H/'years'/y;owner.mkdir(parents=True,exist_ok=True)
 with(owner/'owner.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  assert not(owner/'STARTED.json').exists(),'NO_AUTORETRY'
  for j in q['jobs']:
   p=B.doc(j['plan']);assert p['rss_bytes']==1<<30 and p['threads']==2 and p['output_bytes']==256<<20
   assert not Path(p['execution_invocation']['target']).exists() and not(Path(j['directory'])/'COMPLETED.json').exists(),'NO_RECOMPUTE_PRIOR_OUTPUT'
  ready=dict(year=y,keys=a['keys'],samples=a['sample_count'],source=B.source_binding(y),queue=B.queue_ref(y),adoption=a,production_calls=0)
  if mode=='preflight':B.save(owner/'PREFLIGHT.json',ready);print(json.dumps(dict(year=y,keys=a['keys'],samples=312)));return
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  # Require spare CPU across three real snapshots; otherwise stop without numeric launch.
  import shutil
  deadline=time.monotonic()+21600
  while True:
   cpu=[]
   for i in range(3):
    cpu.append(sum(float(x)for x in subprocess.check_output(['ps','-axo','%cpu='],text=True).split()))
    if i<2:time.sleep(5)
   rss=sum(int(x.split(maxsplit=1)[0])*1024 for x in subprocess.check_output(['ps','-axo','rss=,command='],text=True).splitlines()if 'python'in x.lower());pressure=subprocess.run(['sysctl','-n','kern.memorystatus_vm_pressure_level'],capture_output=True,text=True);disk=shutil.disk_usage(G).free;admit=admitted(cpu,rss,disk,pressure.stdout.strip())and pressure.returncode==0
   B.save(owner/('RESOURCE_WINDOW_'+str(time.time_ns())+'.json'),dict(cpu_percent=cpu,python_rss_conservative=rss,additional_reserved_rss=1<<30,disk_free=disk,pressure=pressure.stdout.strip(),admitted=admit))
   if admit:break
   assert time.monotonic()<deadline,'RESOURCE_ADMISSION_6H_LIMIT_NO_FORMULA'
   time.sleep(30)
  sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
  B.save(owner/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=list(sys.orig_argv),selection=B.pin(H/'SELECTION.json'),release=B.pin(H/'RELEASE.json')))
  facade=SimpleNamespace(**vars(B));facade.H=H
  facade.runner=FunctionType(B.runner.__code__,B.runner.__globals__|dict(H=H),B.runner.__name__)
  full=FunctionType(R.full_result.__code__,R.full_result.__globals__|dict(H=H,B=facade),R.full_result.__name__)
  advance=FunctionType(R.advance.__code__,R.advance.__globals__|dict(H=H,B=facade,full_result=full),R.advance.__name__)
  try:B.save(owner/'TERMINAL.json',advance(y))
  except BaseException as e:B.save(owner/'FAILED.json',dict(error=repr(e),retry=False));raise
if __name__=='__main__':main()
