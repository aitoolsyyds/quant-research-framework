"""Metadata and exact source/protocol checks only; never invoke annual.independent."""
import ast,builtins,dis,inspect,types,json
from common import *
from collect import check_proof

def main():
 p,node=metadata();e=retained_compute();assert e['native_exit']==0 and node['attempt']==2 and node['mode']=='fresh'and node['logical_task_identity']==doc(p['gc_node']['path'])['logical_task_identity'];assert doc(p['failed_check_exit']['path'])['native_exit']==-15
 code=assembled();assert 'settled_compute' in repr(code.co_consts)
 sys.path.insert(0,str(GC));original=load(GC/'collect.py','_static_original_gc_collector');text=(GC/'collect.py').read_text();fn=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='collect_scope');s=ast.get_source_segment(text,fn)
 changes={"control=H/'native_runs'/scope":"control=RECOVERY_CONTROL", "for phase in ['compute','check']:":"for phase in ['compute']:", "policy=doc(checked(old['execution_scope']))":"evidence.extend(NEW_CHECK_PROOF(scope))\n policy=doc(checked(old['execution_scope']))", "f'check-{a:03d}/receipt.json'":"'check-002/receipt.json'"}
 for old,new in changes.items():assert s.count(old)==1;s=s.replace(old,new)
 ns=vars(original)|dict(RECOVERY_CONTROL=H/'control',NEW_CHECK_PROOF=check_proof);exec(compile(s,'original_collect_with_separate_check2','exec'),ns)
 def globals_ok(c):
  for i in dis.get_instructions(c):
   if i.opname=='LOAD_GLOBAL':assert i.argval in ns or hasattr(builtins,i.argval),i.argval
  for sub in c.co_consts:
   if isinstance(sub,types.CodeType):globals_ok(sub)
 globals_ok(ns['collect_scope'].__code__)
 supervisor=load(PIPE/'tech265_capacity_native_run_v1/run_once.py','_real_native_check_interface');assert len(inspect.signature(supervisor.phase).parameters)==4 and callable(supervisor.stop)
 full=doc(GC/'NODE_MANIFEST.json')['jobs'];index=next(i for i,j in enumerate(full)if j['scope']==ID);assert p['future_scopes']==[j['scope']for j in full[index+1:]]and len(p['future_scopes'])==578 and ID not in p['future_scopes']and 'month61.24.2010'not in p['future_scopes']
 return dict(status='CHECK_ONLY_RETAINED_COMPUTE_SOURCE_BINDING_AND_COLLECTOR_COMPILE_PREFLIGHT_PASSED',retained_compute_native_pid=e['pid'],retained_compute_keys=31171,old_check_failed_preserved=True,new_check_attempt=2,settled_compute=1,original_supervisor_real_interface=True,collector_recursive_globals_resolved=True,future_original_scopes=578,original_tol=dict(abs=1e-12,rel=1e-10),actual_check_executed=False,actual_formula_calls=0)
if __name__=='__main__':print(json.dumps(main(),ensure_ascii=False))
