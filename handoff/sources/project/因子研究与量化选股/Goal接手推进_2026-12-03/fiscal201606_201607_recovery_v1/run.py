"""Original supervised compute→strict native0/gone→check; no state restoration or posting."""
from pathlib import Path
import importlib.util,fcntl,json,sys,os
H=Path(__file__).resolve().parent;SOURCE=H.parent/'fiscal_partial_recovery/supervise.py'
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
v=b.load_file(H/'verify.py','_fiscal606607_verify_v1');preflight=v.preflight;phase_evidence=v.phase_evidence;pin=v.pin;PIPE=v.PIPE
sys.path.insert(0,str(PIPE/'scheduler_v2'));b.guard_original_imports();scheduler_state=b.load_file(PIPE/'scheduler_v2/state.py','_fiscal606607_scheduler_state_v1')
TASK='fiscal162.201606.201607'
def main():
 assert sys.argv[1:]in [['preflight'],['run']];preflight()
 if sys.argv[1]=='preflight':print('FISCAL_RECOVERY_METADATA_PREFLIGHT_PASS_NO_FORMULA');return
 selection=json.loads((H/'ROOT_SELECTION.json').read_text());assert selection['status']=='ROOT_SELECTED_FISCAL_201606_201607_MIXED_RECOVERY'and selection['plan']==pin(H/'RECOVERY_PLAN.json')and selection['code_release']==pin(H/'CODE_RELEASE.json')
 with scheduler_state.owner(PIPE/'runtime/state'),(H/'RUN.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
  spec=importlib.util.spec_from_file_location('_fiscal_original_recovery_phase',SOURCE);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);m.HERE=H
  for kind in ['compute','check']:
   if not(H/'native'/TASK/(kind+'.launch.json')).exists():m.phase(TASK,kind)
   phase_evidence(kind)
  assert not(H/'TERMINAL.json').exists(),'ALREADY_FINISHED_NO_OVERWRITE'
  (H/'TERMINAL.json').write_text(json.dumps(dict(status='RECOVERY_COMPUTE_CHECK_NATIVE0_WAIT_ROOT_NOT_POSTED',compute=phase_evidence('compute'),check=phase_evidence('check'),original_failed_unchanged=True,states_not_restored=True),indent=2)+'\n')
if __name__=='__main__':main()
