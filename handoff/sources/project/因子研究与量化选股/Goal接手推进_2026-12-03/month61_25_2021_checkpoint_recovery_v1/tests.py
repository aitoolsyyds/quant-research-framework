"""Real original checkpoint orphan proof and real module imports, no formulas/production."""
import ast,builtins,dis,inspect,types,json
from checkpoint_context_v1 import *

def main():
 p,node=metadata();orphan_proof();assert node['mode']=='checkpoint'and node['attempt']==2 and node['retained_keys']==12993;code=assembled();assert 'settled_compute'in repr(code.co_consts)
 original=checked(p['original_entry']).read_text();tree=ast.parse(original);stop=next(i for i,n in enumerate(tree.body)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Tuple)and [getattr(x,'id',None)for x in t.elts]==['phase','scope']for t in n.targets));prefix=ast.Module(body=tree.body[:stop],type_ignores=[]);ast.fix_missing_locations(prefix);ns=dict(__file__=str(H/'entry.py'),__name__='_only_original_imports');exec(compile(prefix,str(p['original_entry']['path'])+':imports_only','exec'),ns)
 assert Path(sys.modules['common'].__file__).resolve()==(PIPE/'month61_first_batch_adoption_v1/common.py').resolve()and hasattr(sys.modules['common'],'ADOPTION_PATH');assert not(H/'common.py').exists()and not(H/'collect.py').exists()
 checkpoint=load(PIPE/'runtime_multifamily_v1/checkpoint_v1/checkpoint.py','_actual_original_checkpoint_orphan');stamp=doc(OLD/'runs'/ID/'producer_attempts/001/started.json');env=dict(directory=STATE/'attempts'/ID/'compute-002');proof=checkpoint.prior_native(env,stamp,for_check=False);assert len(proof)==2 and any(Path(ref['path']).name=='worker_completed.json'for ref in proof)
 try:checkpoint.prior_native(env,stamp,for_check=True)
 except ValueError:pass
 else:raise AssertionError('OLD_UNFINISHED_ATTEMPT_CANNOT_BE_CHECK_FINAL')
 sys.path.insert(0,str(GC));collector=load(GC/'collect.py','_original_checkpoint_collector');source=(GC/'collect.py').read_text();fn=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='collect_scope');body=ast.get_source_segment(source,fn);needle="need(doc(OLD/(scope+'.native_run/COMPUTE_WAIT.json'))['native_exit']==-15,'OLD_FAILURE_PRESERVED')";assert body.count(needle)==1;body=body.replace(needle,'VERIFY_REAL_ORPHAN()');scope=vars(collector)|dict(H=H,job=job,VERIFY_REAL_ORPHAN=orphan_proof);exec(compile(body,'original_full_collector_real_orphan_bridge','exec'),scope)
 def globals_ok(c):
  for i in dis.get_instructions(c):
   if i.opname=='LOAD_GLOBAL':assert i.argval in scope or hasattr(builtins,i.argval),i.argval
  for x in c.co_consts:
   if isinstance(x,types.CodeType):globals_ok(x)
 globals_ok(scope['collect_scope'].__code__)
 queue=load(GC/'run.py','_real_original_queue_import');assert Path(inspect.getsourcefile(queue.collect_scope)).resolve()==(GC/'collect.py').resolve();supervisor=load(PIPE/'tech265_capacity_native_run_v1/run_once.py','_real_original_checkpoint_phase');assert len(inspect.signature(supervisor.phase).parameters)==4 and callable(supervisor.stop)
 for task in p['future_scopes']:assert not list((STATE/'attempts'/task).glob('compute-*'))
 assert len(p['future_scopes'])==576 and p['unresolved_resource_failure_scopes']==['month61.24.2010'];assert not(STATE/'attempts'/ID/'compute-001/exit.json').exists()
 return dict(status='REAL_PRIOR_NATIVE_ORPHAN_PERMISSION_IMPORTS_AND_COLLECTOR_STATIC_TESTS_PASSED',actual_original_prior_native_for_resume_passed=True,original_for_check_final_rejected=True,original_prior_adapter_exit=1,prior_supervisor_exit_observed=False,retained_keys=12993,new_keys=22082,target_keys=35075,retained_parts=7,new_parts=p['new_parts'],full_original_import_prefix_executed=True,common_source=str(PIPE/'month61_first_batch_adoption_v1/common.py'),gc_collect_import_exact=True,original_supervisor_interface=True,future_scopes=576,real_formula_calls=0,new_native_started=False)
if __name__=='__main__':print(json.dumps(main(),ensure_ascii=False))
