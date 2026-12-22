"""Single incremental16-scope lane over the unchanged shared execute_scope/CLI."""
from pathlib import Path
import ast,json,sys,importlib.util
import evidence as e
HERE=Path(__file__).resolve().parent;SHARED=HERE.parent/'technical_generic_execution_queue_v1'
sp=importlib.util.spec_from_file_location('_shared_bucket8_serial_queue',SHARED/'run.py');_m=importlib.util.module_from_spec(sp);sp.loader.exec_module(_m)

def lane_plan(number):
 e.need(number==0,'EXACT_INCREMENTAL_SINGLE_LANE');_m.verify_release();q=json.loads((HERE/'lane_0/QUEUE.json').read_bytes());plan=json.loads((e.GEN/'PLAN.json').read_bytes());expected=sorted(plan['scopes'],key=lambda x:x['year'])
 e.need(q['lane']==0 and q['scope_count']==len(q['scopes'])==16 and q['scopes']==expected and q['keys']==60588576,'EXACT_INCREMENTAL16_SCOPE_PLAN')
 e.need(all(x['bucket']==8 for x in q['scopes']) and len({x['write_path'] for x in q['scopes']})==16,'ONLY_OWNED_BUCKET8_TARGETS');return q

def preflight(number):
 q=lane_plan(number);other=json.loads((HERE.parent/'technical_generic_scope_execution_v2/PLAN.json').read_bytes());ourids={(x['bucket'],x['year']) for x in q['scopes']};otherids={(x['bucket'],x['year']) for x in other['scopes']};ourpaths={x['write_path'] for x in q['scopes']};otherpaths={x['write_path'] for x in other['scopes']};e.need(not ourids&otherids and not ourpaths&otherpaths,'DISJOINT_FROM960_WRITE_OWNERS')
 first=q['scopes'][0];context=e.verify_expected(first);record=e.verify_native(first,122760,context);root=json.loads((Path(first['write_path'])/'ROOT_FIRST_NATIVE_ACCEPTANCE.json').read_bytes());e.need(root['bucket']==8 and root['year']=='2010' and root['native']==122760 and root['check_receipt']==record['receipt'] and root['keys']==record['keys']==7268 and root['samples']==record['samples']==8,'EXACT_ROOT_FIRST8_NATIVE_REUSE');e.need(context[3]['sample_cases']==64,'REUSE64_INDEPENDENT_EXPECTATIONS')
 return dict(status='INCREMENTAL16_BUCKET8_QUEUE_PREFLIGHT_PASSED_NOT_STARTED',lane=0,scope_count=16,keys=60588576,first_expected_samples=64,first_native=122760,first_native_keys=7268,first_native_samples=8,first_native_will_be_reused=True,disjoint_from960=True,original_phase_rss_bytes=1<<30,threads=2,original_phase_timeout_seconds=7200,scope_execution_function_unchanged=True,production_runs_this_stage=0,official_write=False)

_m.lane_plan=lane_plan;_m.preflight=preflight
# Keep the exact existing lane loop and failure/stop policies; only this lane's aggregate count/status changes.
raw=(SHARED/'run.py').read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='main');code=ast.get_source_segment(raw,node)
for old,new in [('remaining=480-len(passed)-len(failures)','remaining=16-len(passed)-len(failures)'),('len(passed)==480','len(passed)==16'),('ALL480_LANE_SCOPES_CHECKED_NOT_POSTED','ALL16_INCREMENTAL_BUCKET8_SCOPES_CHECKED_NOT_POSTED')]:
 e.need(code.count(old)==1,'EXACT_LANE_AGGREGATE_SITE');code=code.replace(old,new)
exec(compile(code,str(SHARED/'run.py')+':only_incremental16_lane_aggregate','exec'),vars(_m))
# Expose the original functions for bounded behavior fixtures, without invoking the queue.
execute_scope=_m.execute_scope;frozen_pass=_m.frozen_pass;failure_kind=_m.failure_kind;failure_signature=_m.failure_signature
if __name__=='__main__':
 e.need(len(sys.argv)==3 and sys.argv[1] in ['preflight','run'],'EXPLICIT_SINGLE_LANE_ACTION');number=int(sys.argv[2])
 if sys.argv[1]=='preflight':
  result=preflight(number);_m.write(HERE/'lane_0/PREFLIGHT.json',result);print(json.dumps(result,ensure_ascii=False))
 else:_m.main(number)
