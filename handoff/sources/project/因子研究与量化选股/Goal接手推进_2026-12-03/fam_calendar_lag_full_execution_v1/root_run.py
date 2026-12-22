"""Serial original native supervisor, unchanged1GiB/2threads phase budget."""
from pathlib import Path
import os,sys,ast,json,fcntl,importlib.util
from phase_impl import HERE,BASE,plan,checked,pin,doc,validate_phase

def main():
 assert sys.argv[1:]==['run'];p=plan()
 with (HERE/'supervisor.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[name]='2'
  source=BASE/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_existing_native_supervisor',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
  node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(source.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
  exec(compile(code.replace(old,'cap=1<<30'),str(source)+':same_smoke_oneGiB','exec'),vars(s))
  completed=[]
  for b in p['batches']:
   phases={}
   for phase in ['prepare','compute','check']:
    exitpath=HERE/'native'/b['task']/(phase+'.exit.json')
    if exitpath.exists():
     e=doc(exitpath);assert e['native_exit']==0 and e['reason']is None and e['source']=='OWN_SUBPROCESS_WAIT','FAILED_PHASE_REQUIRES_ROOT_REVIEW_NO_AUTO_RETRY'
    else:
     assert not exitpath.with_name(phase+'.launch.json').exists(),'UNRESOLVED_NATIVE_LAUNCH_REQUIRES_ROOT_REVIEW'
     s.phase(b['task'],phase)
    receipt=doc(exitpath);launch=doc(exitpath.with_name(phase+'.launch.json'))
    assert receipt['source']=='OWN_SUBPROCESS_WAIT' and receipt['native_exit']==0 and receipt['reason'] is None and receipt['pid']==launch['pid'] and receipt['identity']==launch['identity']
    assert launch['argv'][-2:]==[phase,b['task']] and Path(launch['argv'][-3])==HERE/'recover.py' and launch['rss_cap']==1<<30 and receipt['peak_sampled_rss']<=1<<30
    phases[phase]=dict(native_exit=pin(exitpath),artifact=validate_phase(b,phase))
   completed.append(dict(task=b['task'],bucket=b['bucket'],keys=b['count'],phases=phases))
   tmp=HERE/'PROGRESS.tmp';tmp.write_text(json.dumps(dict(completed=completed,keys=sum(r['keys']for r in completed),formal_credit=0),ensure_ascii=False,indent=2));tmp.replace(HERE/'PROGRESS.json')
  assert sum(r['keys']for r in completed)==328261
  with (HERE/'TERMINAL.json').open('x')as f:json.dump(dict(status='ALL_REMAINING328261_NATIVE_PHASES_DONE_PENDING_ROOT_ACCEPTANCE',completed=completed,reused_smoke_keys=100,formal_credit=0,final_factor_certified=False),f,ensure_ascii=False,indent=2)
if __name__=='__main__':
 for ref in doc(HERE/'ROOT_EXECUTION_RELEASE.json')['pins']:checked(ref)
 main()
