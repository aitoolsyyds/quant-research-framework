"""One lightweight original supervisor -> one phase process; no nested driver."""
from pathlib import Path
import ast,fcntl,hashlib,importlib.util,json,os,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;TASK='tech265.27.2024.109467.dailycompact.firstblock'
def doc(p):return json.loads(Path(p).read_bytes())
def main():
 assert sys.argv[1:]in[['prepare'],['run']],'EXPLICIT_PREPARE_OR_ROOT_FACTOR_START';action=sys.argv[1]
 for ref in doc(HERE/'CODE_RELEASE.json')['pins']+doc(HERE/'PLAN.json')['source_pins']:
  b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'SOURCE_CODE_DRIFT'
 with(HERE/(action+'.supervisor.lock')).open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
  source=GOAL/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_original_firstblock_phase',source);s=importlib.util.module_from_spec(sp);sp.loader.exec_module(s);s.HERE=HERE
  node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(source.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
    # Preserve original group monitor, add this lightweight supervisor's own current RSS.
  observer=GOAL/'technical_27_2024_memory_candidate_v1';sys.path.insert(0,str(observer));import observe
  s.CURRENT_SUPERVISOR_RSS=observe.current_rss
  rss_old='rss=group_rss().get(child.pid,0)';assert code.count(rss_old)==1
  code=code.replace(old,'cap=1<<30').replace(rss_old,'rss=group_rss().get(child.pid,0)+CURRENT_SUPERVISOR_RSS()')
  exec(compile(code,str(source)+':firstblock_total_topology_1GiB','exec'),vars(s))
  with(HERE/(action+'.RUN_TOPOLOGY.json')).open('x')as f:json.dump(dict(supervisor_pid=os.getpid(),native_topology='lightweight_supervisor_plus_one_phase_process_and_all_native_group_descendants',rss_budget_bytes=1<<30,accounting='native_process_group_RSS_plus_current_supervisor_RSS',nested_driver=False,threads=2,gc_enabled=False),f,indent=2)
  if action=='prepare':
   s.phase(TASK,'gate');return
  gate=json.loads((HERE/'native'/TASK/'gate.exit.json').read_bytes());assert gate['source']=='OWN_SUBPROCESS_WAIT'and gate['native_exit']==0 and gate['reason']is None,'PREPARE_NATIVE0_REQUIRED'
  s.phase(TASK,'compute')
  with(HERE/'TERMINAL.json').open('x')as f:json.dump(dict(status='FIRSTBLOCK_NATIVE0_ONLY_PENDING_ROOT_READBACK',firstblock=doc(HERE/'FIRSTBLOCK_RESULT.json'),year_complete=False,formal_credit=0),f,ensure_ascii=False,indent=2)
if __name__=='__main__':main()
