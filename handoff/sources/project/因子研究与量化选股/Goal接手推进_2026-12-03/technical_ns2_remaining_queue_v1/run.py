"""Three exact NS2 jobs, one lane. No expected/formula reimplementation or retry."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import sys,json,hashlib,subprocess,os,time,signal,fcntl,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;V3=GOAL/'technical_ns2_production_candidate_v3';PROJECT=GOAL.parent.parent;PYTHON=PROJECT/'.venv-qlib/bin/python';PIPE=GOAL.parent/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
JOBS=[(27,'2025',641563),(30,'2024',641950),(30,'2025',641950)]
def need(ok,why):
 if not ok:raise ValueError(why)
def pin(p):
 p=Path(p);need(not p.is_symlink(),'NO_SYMLINK_ARTIFACT');p=p.resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'PIN_DRIFT');return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2)
 return pin(p)
def load(p,name):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def scope(b,y):return V3/'scopes'/f'bucket_{b}'/y/'ns2'
def original_collector_recheck(b,y):
 """Execute same original proof, replace only final write by exact existing-result check."""
 sys.path.insert(0,str(V3));m=load(V3/'collect.py','_remaining_original_collector');own=scope(b,y)
 def no_write(path,value):need(Path(path)==own/'COLLECTED.json'and doc(path)==value,'EXISTING_COLLECTED_FULL_PROOF_CHANGED');return pin(path)
 proxy=SimpleNamespace(**vars(m.p));proxy.save=no_write
 fn=FunctionType(m.collect.__code__,dict(m.collect.__globals__,p=proxy),m.collect.__name__,m.collect.__defaults__,m.collect.__closure__)
 return fn(b,y,'ns2')
def first_acceptance(recheck=True):
 ref=doc(HERE/'PLAN.json')['first_acceptance'];root=doc(checked(ref));need(root['status']=='ROOT_NS2_FIRST_NATIVE_FULL_STRUCTURE_AND_FIXED_SAMPLES_ADOPTED'and root['scope']==dict(bucket=27,year='2024',namespace='ns2',native=641563)and root['keys']==51192 and root['prespecified_cases']==8 and root['actual_compute_segments']==4 and root['actual_check_pid']==62507,'EXACT_ROOT_FIRST_NATIVE_ACCEPTANCE')
 need(root['collected']==pin(scope(27,'2024')/'COLLECTED.json')and root['formal_credit']==0 and root['full_bucketyear_complete']is False,'FIRST_SCOPE_ONLY_NOT_FULL_BUCKET')
 result=original_collector_recheck(27,'2024')if recheck else doc(checked(root['collected']))
 need(result['keys']==51192 and result['samples']==8 and result['states']==root['states'],'FIRST_ACTUAL_COLLECTED_COUNTS');return root

def receipt(folder,kind,argv):
 launch=doc(folder/(kind+'.launch.json'));exit=doc(folder/(kind+'.exit.json'))
 need(launch['argv']==argv and launch['pid']==exit['pid']and launch['identity']==exit['identity']and launch['identity']is not None,'EXACT_CHILD_PID_START_ARGV')
 need(exit['source']=='OWN_SUBPROCESS_WAIT'and exit['native_exit']==0 and exit['reason']is None and exit['peak_descendant_rss']<=1<<30,'ACTUAL_NATIVE0_WITHIN_1GIB')
 return dict(launch=pin(folder/(kind+'.launch.json')),exit=pin(folder/(kind+'.exit.json')))
def argv(job,kind):
 b,y,n=job
 return [str(PYTHON),'-B','-u',str(V3/'run.py'),'native',str(b),y,'ns2',str(n)]if kind=='native'else[str(PYTHON),'-B','-u',str(V3/'collect.py'),str(b),y,'ns2']
def tree_rss(pid):
 out=subprocess.run(['ps','-axo','pid=,ppid=,rss='],capture_output=True,text=True,check=True).stdout;rows=[]
 for line in out.splitlines():
  a,b,c=line.split();rows.append((int(a),int(b),int(c)*1024))
 wanted={pid}
 while True:
  more={p for p,parent,_ in rows if parent in wanted};new=more-wanted
  if not new:break
  wanted.update(new)
 return sum(rss for p,_,rss in rows if p in wanted),wanted

def phase(job,kind,folder,max_seconds):
 command=argv(job,kind);need(not(folder/(kind+'.launch.json')).exists(),'NO_PHASE_RETRY')
 env=os.environ.copy()
 for k in['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:env[k]='2'
 with(folder/(kind+'.log')).open('x')as log:
  child=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,env=env,start_new_session=True);identity=process_identity(child.pid);need(identity is not None,'CHILD_START_IDENTITY_UNAVAILABLE');save(folder/(kind+'.launch.json'),dict(pid=child.pid,identity=identity,argv=command,rss_cap=1<<30,threads=2,effects=False));start=time.monotonic();peak=0;reason=None;descendants={child.pid};starts={child.pid:identity}
  try:
   while child.poll()is None:
    rss,descendants=tree_rss(child.pid);peak=max(peak,rss);starts={pid:process_identity(pid)for pid in descendants}
    if rss>1<<30 or time.monotonic()-start>max_seconds or log.tell()>16<<20:reason='RESOURCE_OR_TIME_BOUND';break
    time.sleep(.5)
   if reason:
    # Stop descendants by captured current identities/groups; no unrelated process selection.
    for pid in sorted(descendants,reverse=True):
     try:
      if starts.get(pid)is not None and process_identity(pid)==starts[pid]:os.kill(pid,signal.SIGTERM)
     except ProcessLookupError:pass
   try:code=child.wait(timeout=10)
   except subprocess.TimeoutExpired:
    for pid in sorted(descendants,reverse=True):
     try:
      if starts.get(pid)is not None and process_identity(pid)==starts[pid]:os.kill(pid,signal.SIGKILL)
     except ProcessLookupError:pass
    code=child.wait()
  except BaseException:
   if child.poll()is None:
    os.killpg(child.pid,signal.SIGTERM);child.wait()
   raise
 save(folder/(kind+'.exit.json'),dict(pid=child.pid,identity=identity,native_exit=code,source='OWN_SUBPROCESS_WAIT',reason=reason,seconds=time.monotonic()-start,peak_descendant_rss=peak,effects=False));need(code==0 and reason is None,'FAILED_PHASE_PRESERVED_NO_RETRY');return receipt(folder,kind,command)

def completed(job,folder):
 proofs={kind:receipt(folder,kind,argv(job,kind))for kind in['native','collect']};b,y,n=job;result=original_collector_recheck(b,y);planned=next(x for x in doc(HERE/'PLAN.json')['jobs']if x['bucket']==b and x['year']==y)
 need(result['keys']==planned['keys']and result['samples']==planned['samples']and len(result['records'])==1 and result['records'][0]['native']==n,'EXACT_COMPLETED_JOB_PROOF')
 return dict(job=list(job),proofs=proofs,collected=pin(scope(b,y)/'COLLECTED.json'),keys=result['keys'],samples=result['samples'],states=result['states'],formal_increment=0)

def main():
 need(sys.argv[1:]==['run'],'EXPLICIT_RUN_ONLY')
 for ref in doc(HERE/'RELEASE.json')['pins']:checked(ref)
 with(HERE/'lane.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);first_acceptance(True);records=[]
  for job in JOBS:
   b,y,n=job;folder=HERE/'jobs'/f'{b}_{y}_{n}'
   if folder.exists():
    # Every completed native+collector proof must revalidate. Partial/failed data
    # raises here, leaving its evidence; no original run is invoked again.
    record=completed(job,folder)
    if(folder/'DONE.json').exists():need(doc(folder/'DONE.json')==record,'DONE_RECEIPT_DRIFT')
    else:save(folder/'DONE.json',record)
    records.append(record);continue
   own=scope(b,y);need(not(own/f'CHECK_{n}.json').exists()and not(own/'COLLECTED.json').exists()and not(own/'native').exists()and not(own/'runs').exists(),'PREEXISTING_SCOPE_REQUIRES_ROOT_REVIEW_NO_RETRY')
   folder.mkdir(parents=True);maximum=next(x for x in doc(HERE/'PLAN.json')['jobs']if x['bucket']==b and x['year']==y)['maximum_native_segments'];phase(job,'native',folder,(maximum+1)*7210+120);phase(job,'collect',folder,7200);record=completed(job,folder);save(folder/'DONE.json',record);records.append(record)
  terminal=dict(status='THREE_NS2_SCOPES_NATIVE_AND_COLLECTED_VERIFIED_NOT_POSTED',records=records,keys=sum(x['keys']for x in records),samples=sum(x['samples']for x in records),first_acceptance=pin(V3/'ROOT_FIRST_NATIVE_ACCEPTANCE.json'),single_lane=True,formal_write=False,formal_increment=0,effects=False)
  if(HERE/'TERMINAL.json').exists():need(doc(HERE/'TERMINAL.json')==terminal,'TERMINAL_DRIFT')
  else:save(HERE/'TERMINAL.json',terminal)
  print(json.dumps(dict(status=terminal['status'],keys=terminal['keys'],samples=terminal['samples'],formal_increment=0)))
if __name__=='__main__':
 try:main()
 except BaseException as error:
  save(HERE/('HALTED_'+str(time.time_ns())+'.json'),dict(status='STOPPED_NO_AUTOMATIC_RETRY',pid=os.getpid(),identity=process_identity(os.getpid()),reason=repr(error),formal_write=False,effects=False))
  raise
