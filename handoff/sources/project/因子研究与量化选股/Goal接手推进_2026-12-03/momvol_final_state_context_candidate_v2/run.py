"""Original native supervisor, separate collection and ROOT-adopted final phases."""
from pathlib import Path
import ast,importlib.util,os,sys,json,hashlib,fcntl
H=Path(__file__).resolve().parent;TASK='momvol.final.state.full489677'
def preflight():
 for r in json.loads((H/'RELEASE.json').read_bytes())['pins']:
  b=Path(r['path']).read_bytes();assert len(b)==r['bytes']and hashlib.sha256(b).hexdigest()==r['sha256']
 for name in ['context.py','recover.py']:compile((H/name).read_text(),str(H/name),'exec')
 return dict(status='MOMVOL_FINAL_CONTEXT_CODE_PREFLIGHT_NOT_ACTUAL_FULL_COLLECTION_OR_STATE_PASS',keys=489677,old12_reused=12,source_own_recomputed=False,root_collection_adoption_present=(H/'ROOT_OWN_COLLECTION_ADOPTION.json').exists(),unknown0_requires_original_math_no_held_substitute=True,effects=False)
def main():
 result=preflight();args=sys.argv[1:]
 if args==['preflight']:print(json.dumps(result));return
 assert args in [['collect'],['run']],'EXPLICIT_COLLECT_OR_ROOT_ADOPTED_RUN'
 if args==['run']:assert(H/'COLLECTION.json').exists()and(H/'ROOT_OWN_COLLECTION_ADOPTION.json').exists(),'WAIT_ACTUAL_FULL_COLLECTION_AND_ROOT_ADOPTION'
 with(H/('collect.lock'if args==['collect']else'final.lock')).open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for n in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[n]='2'
  p=H.parent/'fiscal_partial_recovery/supervise.py';s=importlib.util.spec_from_file_location('_original_momvol_final_phase',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H;node=next(n for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(p.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1;exec(compile(code.replace(old,'cap=1<<30'),str(p)+':momvol_oneGiB','exec'),vars(m))
  for phase in(['collect']if args==['collect']else['expected','produce','check']):m.phase(TASK,phase)
  if args==['run']:
   with(H/'TERMINAL.json').open('x')as f:json.dump(dict(status='FULL489677_MOMVOL_CANONICAL_STATE_NATIVE0_WAIT_ROOT_NO_POST',formal_credit=0,effects=False),f,indent=2)
if __name__=='__main__':main()
