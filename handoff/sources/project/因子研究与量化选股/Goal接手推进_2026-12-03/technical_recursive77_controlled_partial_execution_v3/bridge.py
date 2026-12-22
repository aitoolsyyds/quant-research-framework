"""Only frozen-budget callback and prior debit/root additions over immutable v2."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,sys
H=Path(__file__).resolve().parent;G=H.parent;V2=G/'technical_recursive77_controlled_partial_execution_v2'
s=importlib.util.spec_from_file_location('_frozen_controlled_v2_bridge',V2/'bridge.py');O=importlib.util.module_from_spec(s);sys.modules[s.name]=O;s.loader.exec_module(O)
ns=vars(O).copy();ns.update(H=H,G=G)
for name,fn in vars(O).items():
 if isinstance(fn,FunctionType)and fn.__globals__ is vars(O):
  clone=FunctionType(fn.__code__,ns,fn.__name__,fn.__defaults__,fn.__closure__);clone.__kwdefaults__=fn.__kwdefaults__;ns[name]=clone
BASE_CONFIG=ns['config'];BASE_BOUND=ns['bound'];BASE_REMAINING=ns['remaining'];A=O.B.A.A

def config():
 cfg,p=BASE_CONFIG()
 for key in ['prior_version_release','prior_compute_exit','prior_compute_charge','prior_failed_pair']:O.checked(cfg[key])
 e=O.doc(cfg['prior_compute_exit']['path']);assert e['pid']==28059 and e['native_exit']==1 and e['source']=='OWN_SUBPROCESS_WAIT'and e['seconds']==5.216391958994791
 return cfg,p

def snapshot(p):
 cfg,_=config();old=O.B.budget(p)
 # Both failedv2 artifacts and the entire new output/metadata tree remain counted.
 return A.BudgetMetadata(old.scope_id,old.master_pin,old.roots+(V2,H),old.adopted_payloads,old.output_cap,old.disk_reserve)

def guard(p):return A.stat_budget(snapshot(p))
def total_bytes(p):return guard(p)

def remaining(scope,p,kind):
 assert Path(scope).parent==H/'attempts','EXACT_NEW_VERSION_ATTEMPT_OWNER'
 def inherited(original_scope,original_plan,oldkind,api):
  assert api.H==O.Q and original_scope==Path(config()[0]['original_day'])
  # v2 reads original Q history plus its own real failed debit, exactly once.
  return O.remaining(V2/'attempts'/Path(scope).name,p,kind)
 facade=SimpleNamespace(original_remaining=inherited,add_charges=O.C.add_charges)
 fn=FunctionType(BASE_REMAINING.__code__,BASE_REMAINING.__globals__|dict(C=facade),BASE_REMAINING.__name__,BASE_REMAINING.__defaults__,BASE_REMAINING.__closure__)
 result=fn(Path(scope),p,kind)
 if kind=='compute':assert result['already_used_seconds']+1e-9>=5.216391958994791,'PRIOR_FAILURE_DEBIT_REQUIRED'
 refs=list(result['charged_sources'])
 if result['lane']=='compute':refs.append(config()[0]['prior_compute_charge'])
 for f in(H/'attempts').glob('*/native/*/*.time_charge.json'):
  c=O.doc(f)
  if c['lane']==result['lane']:refs.append(O.pin(f))
 unique={r['path']:r for r in refs};result['charged_sources']=list(unique.values());return result

def bound(stage):
 cfg,p=config();budget=snapshot(p) # Explicitly before entering any numerical/public session.
 actual,view,holder,proof=BASE_BOUND(stage)
 actual['guard']=A.frozen_guard(budget)
 proof['frozen_budget_fix']=dict(pre_public_metadata_frozen=True,public_readlist_unchanged=True,is_local_unchanged=True,inside_scope_content_reads=0,failed_v2_root_counted=True,new_root_counted=True,prior_failed_seconds=5.216391958994791)
 return actual,view,holder,proof

ns.update(config=config,guard=guard,total_bytes=total_bytes,remaining=remaining,bound=bound)
for name,value in ns.items():
 if not name.startswith('__'):globals()[name]=value
