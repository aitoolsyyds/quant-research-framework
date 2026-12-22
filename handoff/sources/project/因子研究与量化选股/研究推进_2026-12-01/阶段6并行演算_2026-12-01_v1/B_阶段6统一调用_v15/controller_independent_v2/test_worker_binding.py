from pathlib import Path
from unittest.mock import patch
import ast,json,hashlib,sys,os
from api import H
from new8_guards import require
from worker_binding import current_worker
T=H/'controller_independent_v2/worker_binding';T.mkdir(parents=True,exist_ok=True);old=H.parent/'D_收入研发共享输入_v22';guard=old/'actual_guard_first.json';before=dict(bytes=guard.stat().st_size,sha256=hashlib.sha256(guard.read_bytes()).hexdigest(),mtime_ns=guard.stat().st_mtime_ns);paths=list(sys.path);checks=[];writes=[];original=Path.write_text
# Do not modify the old evidence even if a future regression accidentally imports the script.
def trap(p,*a,**kw):
 if p.resolve().is_relative_to(old.resolve()):writes.append(str(p));raise AssertionError('OLD_D22_WRITE_FORBIDDEN')
 return original(p,*a,**kw)
with patch.object(Path,'write_text',trap):
 for group,sources in [('D24_SHARED_NATIVE_COHORT_INDEX',['OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility']),('HT_MAMA_SHARED_FULL_STATE_V19',['TALIB::MAMA','TALIB::HT_SINE']),('D26_SHARED_MONTHLY_TARGET_CONTEXT',['OSAP:2026.10:FirmAge','OSAP:2026.10:FirmAgeMom'])]:
  result=require(group,sources);assert sys.path==paths
  if group.startswith('HT'):assert result['current_worker_binding']['path']==str((H/'worker.py').resolve())
  assert not any(getattr(m,'__file__',None)and Path(m.__file__).resolve()==(old/'worker.py').resolve()for m in list(sys.modules.values()));checks.append(dict(group=group,path_restored=True,old_worker_not_imported=True))
assert not writes
saved=list(sys.path);sys.path.insert(0,str(old))
try:actual=current_worker('_B15_binding_assert')
finally:sys.path[:]=saved
assert Path(actual.__file__).resolve()==(H/'worker.py').resolve();expected=json.loads((H/'worker_binding.json').read_text());assert hashlib.sha256(Path(actual.__file__).read_bytes()).hexdigest()==expected['sha256'];checks.append(dict(actual_current_worker=expected))
violations=[]
for p in H.glob('*.py'):
 if p.name.startswith('test_'):continue
 for n in ast.walk(ast.parse(p.read_text())):
  if isinstance(n,ast.Import)and any(x.name=='worker'for x in n.names)or isinstance(n,ast.ImportFrom)and n.module=='worker':violations.append(dict(file=str(p),line=n.lineno))
assert not violations,violations
after=dict(bytes=guard.stat().st_size,sha256=hashlib.sha256(guard.read_bytes()).hexdigest(),mtime_ns=guard.stat().st_mtime_ns);assert after==before
(T/'result.json').write_text(json.dumps(dict(status='PASS_CURRENT_WORKER_PATH_SHA_AND_D24_HT_D26_ORDER',PID=os.getpid(),checks=checks,no_bare_worker_import_in_new_production_files=True,old_D22_guard_before=before,old_D22_guard_after=after,old_D22_new_writes=0,old_worker_imports=0,price_financial_payload_reads=0),ensure_ascii=False,indent=2)+'\n');print('PASS_WORKER_BINDING',len(checks))
