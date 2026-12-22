"""One original2GiB/2thread independent phase, after exact writer gone/full product; no compute."""
from pathlib import Path
import importlib.util,json,sys,os
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_fiscal606607_orphan_api_v1',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a)
if __name__=='__main__':
 assert sys.argv[1:]in [['preflight'],['check'],['inventory']];a.preflight()
 if sys.argv[1]=='preflight':print('ORPHAN_READBACK_SOURCE_PREFLIGHT_NOT_PRODUCT_ADMISSION');raise SystemExit(0)
 if sys.argv[1]=='inventory':
  a.disappeared()
  assert not(H/'native'/a.CHECK_TASK/'inventory.launch.json').exists(),'NO_INVENTORY_OVERWRITE'
  for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
  source=H.parent/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_original_orphan_inventory_phase',source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H;m.phase(a.CHECK_TASK,'inventory');raise SystemExit(0)
 admitted=a.produced_complete();selection=a.doc(H/'ROOT_CHECK_SELECTION.json');assert selection['status']=='ROOT_SELECTED_STRICT_ORPHAN_FISCAL_POSTHOC_CHECK'and selection['plan']==a.pin(H/'PLAN.json')and selection['code_release']==a.pin(H/'CODE_RELEASE.json')
 assert not(H/'native'/a.CHECK_TASK/'check.launch.json').exists(),'NO_AUTOMATIC_RETRY'
 for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
 source=H.parent/'fiscal_partial_recovery/supervise.py';sp=importlib.util.spec_from_file_location('_original_orphan_independent_phase',source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H;m.phase(a.CHECK_TASK,'check');a.save(H/'CHECK_COMPLETE.json',a.check_evidence())
