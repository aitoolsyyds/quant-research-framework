"""Original generic loop on artificial metadata; no real expected/native invocation."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,os,time
HERE=Path(__file__).resolve().parent;sp=importlib.util.spec_from_file_location('_lane_test',HERE/'run.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m)
def no_payload(event,args):
 if event=='open'and isinstance(args[0],(str,bytes,os.PathLike))and Path(os.fsdecode(args[0])).suffix in['.parquet','.npz','.npy']:raise PermissionError('TEST_NO_PAYLOAD')
sys.addaudithook(no_payload);checks=[];plan=m.doc(HERE/'PLAN.json');assert len(plan['scopes'])==32 and all(x['kind']=='split_ns1'for x in plan['scopes'][:4])and all(x['kind']=='old_ns1'for x in plan['scopes'][4:]);checks.append('four_frozen_split_first_then28old')
for item in plan['scopes'][:4]:
 b,y=item['bucket'],item['year'];ns1=m.doc(Path(item['write_path'])/'TARGETS.json')['targets'];ns2=m.doc(m.V3/'scopes'/f'bucket_{b}'/y/'ns2/TARGETS.json')['targets'];assert not(set(ns1)&set(ns2));checks.append(f'no_NS1_NS2_target_overlap:{b}/{y}')
 reject=False
 try:m.command(item,'expected')
 except ValueError:reject=True
 assert reject;assert m.command(item,'native',int(next(iter(ns1))))[4:] == ['native',str(b),y,'ns1',next(iter(ns1))];checks.append(f'NS1_expected_recompute_forbidden:{b}/{y}')
for item in plan['scopes'][4:]:
 assert item['year']in list(map(str,range(2010,2024)))and 'ns1'not in m.command(item,'expected')[4:];assert str(641563 if item['bucket']==27 else 641950)not in m.doc(Path(item['write_path'])/'TARGETS.json')['targets']
checks.append('old28_admission_excludes_actual_NS2_natives')
old=m.old_evidence();assert old['verify_scope'].__code__ is m.ev.verify_scope.__code__ and old['verify_native'].__code__ is m.ev.verify_native.__code__;checks.append('old_evidence_same_original_codeobjects_parameterized_g_only')

ROOT=HERE/('ARTIFICIAL_'+str(time.time_ns()));ROOT.mkdir()
def scenario(name,partial=False):
 root=ROOT/name;own=root/'source';receipt=root/'receipt';own.mkdir(parents=True);receipt.mkdir();(own/'CHECK_1.json').write_text('{}');actions=[];verified=[];item=dict(write_path=str(own),keys=948,bucket=27,year='ARTIFICIAL',natives=3,sample_cases=0)
 if partial:(own/'runs/2').mkdir(parents=True)
 def expected(item):return(None,None,dict(targets={'1':['x'],'2':['x'],'3':['x']}))
 def native(item,native,context=None):verified.append(native);return dict(native=native,keys=316,samples=0)
 def action(attempt,item,kind,native=None):assert kind=='native';actions.append(native);(own/f'CHECK_{native}.json').write_text('{}')
 result=dict(status='ARTIFICIAL_ONLY',keys=948,natives=3,samples=0,formal_credit=0)
 ns=dict(m.generic.execute_scope.__globals__,existing_state=lambda x:'EXPECTED_VERIFIED',verify_expected=expected,verify_native=native,verify_scope=lambda x:result,action=action,verify_release=lambda:None,scope_id=lambda x:'ARTIFICIAL_ONLY')
 f=FunctionType(m.generic.execute_scope.__code__,ns,m.generic.execute_scope.__name__,m.generic.execute_scope.__defaults__,m.generic.execute_scope.__closure__)
 if partial:
  try:f(root,item,receipt)
  except m.generic.ScopeFailure:assert not actions;checks.append('partial_native_without_CHECK_stops_no_retry')
  else:raise AssertionError()
 else:
  r=f(root,item,receipt);assert actions==[2,3]and r['reused_natives']==[1]and r['computed_this_attempt']==[2,3]and verified==[1,2,3];checks.append('original_loop_reuses_verified_native_and_only_runs_remaining')
scenario('ARTIFICIAL_COMPLETE');scenario('ARTIFICIAL_PARTIAL',True)
assert not(HERE/'attempts').exists();print(json.dumps(dict(status='THIN_LANE_PARAMETER_AND_ORIGINAL_LOOP_TESTS_PASSED',checks=checks,count=len(checks),real_formula_calls=0,real_queue_started=False)))
