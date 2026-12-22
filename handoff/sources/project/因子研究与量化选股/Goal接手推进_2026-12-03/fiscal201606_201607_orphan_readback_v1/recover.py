"""Posthoc independent check only, never producer or fake original wait."""
from pathlib import Path
import importlib.util,json,sys,os
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_fiscal606607_orphan_api_v1',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a)
if __name__=='__main__':
 assert len(sys.argv)==3 and sys.argv[1]in ['check','inventory']and sys.argv[2]==a.CHECK_TASK
 for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 if sys.argv[1]=='inventory':a.partial_inventory();raise SystemExit(0)
 a.produced_complete();selection=a.doc(H/'ROOT_CHECK_SELECTION.json');assert selection['status']=='ROOT_SELECTED_STRICT_ORPHAN_FISCAL_POSTHOC_CHECK'and selection['plan']==a.pin(H/'PLAN.json')and selection['code_release']==a.pin(H/'CODE_RELEASE.json')
 a.independent_function()(a.TASK)
