"""Only bounded source audit; never invokes factors or adopts a seed profile."""
from pathlib import Path
import sys,os,ast,fcntl,json,importlib.util
from recover import HERE,BASE,pin,checked,doc
TASK='technical.ns2.source.qa'
def main():
 assert sys.argv[1:]==['run']
 for ref in doc(HERE/'RELEASE.json')['pins'].values():checked(ref)
 with(HERE/'supervisor.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for key in['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  source=BASE/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_ns2_existing_native_supervisor',source);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);m.HERE=HERE
  node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(source.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1
  exec(compile(code.replace(old,'cap=1<<30'),str(source)+':ns2audit_oneGiB','exec'),vars(m));m.phase(TASK,'audit')
  e=doc(HERE/'native'/TASK/'audit.exit.json');l=doc(HERE/'native'/TASK/'audit.launch.json');a=doc(HERE/'AUDIT.json')
  assert e['pid']==l['pid']==a['pid']and e['identity']==l['identity']and e['native_exit']==0 and e['reason']is None and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30
  assert l['argv'][-2:]==['audit',TASK]and Path(l['argv'][-3])==HERE/'recover.py'
  with(HERE/'TERMINAL.json').open('x')as f:json.dump(dict(status='NATIVE_SOURCE_AUDIT0_PENDING_ROOT_PROFILE_REVIEW',audit=pin(HERE/'AUDIT.json'),row_roles=pin(HERE/'ROW_ROLE_AUDIT.json'),native_exit=pin(HERE/'native'/TASK/'audit.exit.json'),new_seed_profile_adopted=False,formula_calls=0,formal_credit=0),f,ensure_ascii=False,indent=2)
if __name__=='__main__':main()
