"""Only cold full-scope original comparison, no segment production."""
from pathlib import Path
import importlib.util,json,sys
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_cross2012_mixed_api',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a)
if __name__=='__main__':
 if sys.argv[1:]==['fixture',a.NATIVE_TASK+'.fixture']:
  f=a.load(H/'fixture.py','_cross2012_mixed_entry_fixture');f.run(a);raise SystemExit(0)
 assert sys.argv[1:]==['check',a.NATIVE_TASK];a.preflight();made=a.doc(a.pin(H/'COLLECT_ADMISSION.json'));ready=a.build_plan();assert ready['status']=='COMPLETE16_MIXED_SOURCE_METADATA_READY_NOT_FULLCHECK'and ready['plan']==made['plan']
 select=a.doc(a.pin(H/'ROOT_SELECTION.json'));assert select['status']=='ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK'and select['code_release']==a.pin(H/'CODE_RELEASE.json')and select['source_plan']==a.pin(H/'PLAN.json')
 summary=a.collector()(made['plan'],H/'collection');assert summary['composite']['keys']==279162 and summary['full_check']['independent_samples']==312 and summary['full_check']['differences']==0
 a.save(H/'RESULT.json',dict(status='MIXED16_FULL_SCOPE_ORIGINAL_CHECK_PENDING_ROOT_ADOPTION',pid=__import__('os').getpid(),collection=a.pin(H/'collection/COMPOSITE_COLLECTION.json'),admission=a.pin(H/'COLLECT_ADMISSION.json'),single_native_compute_success_claimed=False,orphan_compute_exit=None,original_failures_preserved=True,formal_posted=False))
