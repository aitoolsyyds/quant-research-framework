"""Original phase supervisor + existing three-window CPU gate; one attempt, no retry/post."""
from pathlib import Path
import ast,importlib.util,sys,json,hashlib,os,time,fcntl,subprocess
H=Path(__file__).resolve().parent;G=H.parents[1]

def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,indent=2);f.write('\n')
def verify():
 for r in json.loads((H/'RELEASE.json').read_bytes())['pins']:assert pin(r['path'])==r,'SOURCE_RELEASE_DRIFT'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
source=G/'technical_generic_expected_eight_queue_v1/run.py';raw=source.read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='cpuwait');exec(compile(ast.Module(body=[fn],type_ignores=[]),str(source)+':unchanged_cpuwait','exec'),globals())
original=G/'fiscal_partial_recovery/supervise.py';m=load(original,'_original_bounded_supplement_supervisor');m.HERE=H
observe=load(G/'technical_27_2024_memory_candidate_v1/observe.py','_original_parent_rss');m.PARENT_RSS=observe.current_rss
text=ast.get_source_segment(original.read_text(),next(n for n in ast.parse(original.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'));a="cap=(3 if kind=='compute' else 2)*(1<<30)";b='rss=group_rss().get(child.pid,0)';assert text.count(a)==text.count(b)==1;exec(compile(text.replace(a,'cap=1<<30').replace(b,b+'+PARENT_RSS()').replace('time.monotonic()-start>7200','time.monotonic()-start>PHASE_REMAINING'),str(original)+':same_fulltree_1GiB','exec'),vars(m))
for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
def check_account():
 original=G/'month61_remaining_native/native_state/attempts/month61.24.2010/check-010/exit.json';e=json.loads(original.read_bytes());assert e['phase']=='check'and e['attempt']==10 and e['native_exit']==e['supervisor_exit']==0 and e['reason']is None
 rows=[dict(kind='original_B_check',seconds=e['wall_seconds'],exit=pin(original))]
 for ep in sorted((H/'native/scope').glob('*.exit.json')):
  r=json.loads(ep.read_bytes());assert r['source']=='OWN_SUBPROCESS_WAIT'and type(r['native_exit'])is int and r['seconds']>=0
  rows.append(dict(kind=ep.name,seconds=r['seconds'],exit=pin(ep)))
 charged=sum(x['seconds']for x in rows);assert charged<=3600,'ORIGINAL_CHECK_AGGREGATE_BUDGET_EXHAUSTED'
 return dict(total_seconds=3600,charged_seconds=charged,remaining_seconds=3600-charged,records=rows,old_B_check_never_removed=True,CPU_wait_charged=False)
def main():
 assert sys.argv[1:]==['run'];verify()
 with(H/'supervisor.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);save(H/'STARTED.json',dict(pid=os.getpid(),identity=m.process_identity(os.getpid()),argv=sys.argv,release=pin(H/'RELEASE.json'),budget=dict(rss=1<<30,threads=2,logical_check_total_seconds=3600,output=64<<20),initial_charge=check_account(),effects=False))
  try:
   for phase in ['input','expected','readback','compare']:
    verify();cpuwait(H);verify();account=check_account();assert account['remaining_seconds']>0;m.PHASE_REMAINING=account['remaining_seconds'];save(H/(phase+'.BUDGET_BEFORE.json'),account)
    try:m.phase('scope',phase)
    finally:save(H/(phase+'.BUDGET_AFTER.json'),check_account())
    e=json.loads((H/f'native/scope/{phase}.exit.json').read_bytes());assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['peak_sampled_rss']<=1<<30
   save(H/'TERMINAL.json',dict(status='SUPPLEMENT_INPUT_EXPECTED_READBACK_COMPARE_NATIVE0_WAIT_ROOT',result=pin(H/'SUPPLEMENT_RESULT.json'),formal_write=False))
  except BaseException as e:save(H/'FAILED.json',dict(error=repr(e),status='ACTUAL_FAILURE_PRESERVED_NO_RETRY',formal_write=False));raise
if __name__=='__main__':main()
