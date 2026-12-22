"""Private2012 formal adapter, original strict contracts and shared transaction, no post CLI."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import ast,importlib.util,json,sys
H=Path(__file__).absolute().parent;G=H.parent;PREP=G/'cross26_2012_expected_segment_plan_candidate_v1';INPUT=G/'cross26_2012_input_execution_candidate_v1';PLAN_ADAPTER=G/'cross26_2012_segment_planner_candidate_v2';RUN=G/'cross26_2012_runner_candidate_v1';SCOPE='cross26.00.2012';EXPECTED_TASK='cross26.2012.bucket00.expected'

def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
F=load(G/'cross26_2011_formal63_candidate_v1/formal.py','_original_strict63_formal_contracts');A=load(PREP/'controller.py','_accepted2012_expected_source')
pin,checked,doc,need=F.pin,F.checked,F.doc,F.need
S,L,AXIS,EVENT,TOTAL=F.S,F.L,F.AXIS,F.EVENT,F.TOTAL
native_contract=F.native_contract
member_contract=F.member_contract
changes=F.changes
collect_receipt=F.collect_receipt
full_scope_output_budget=F.full_scope_output_budget


def source_native_contract(e,l,argv,pid):
 need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid']==pid and e['identity']==l['identity'] and l['argv']==argv and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'ACTUAL2012_NATIVE_PHASE_IDENTITY_ARGV_CAP')


def preparation_contract(binding,prepared,gold,qa,capsule):
 need(binding['input_binding']==pin(PREP/'INPUT_BINDING.json'),'EXACT_ORIGINAL_NATIVE_INPUT_BINDING')
 ib=doc(binding['input_binding']);A.verify_input()
 need('year_input_reuse'not in capsule and ib['capsule']==qa['capsule'] and qa['prepare_exit']==ib['native']['prepare']['exit'],'NATIVE_INPUT_NOT_FAKE_HARDLINK_REUSE')
 for phase,pid in [('prepare',47932),('input_qa',68730)]:
  d=INPUT/'native/cross26.2012.bucket00.input';e=doc(ib['native'][phase]['exit']);l=doc(ib['native'][phase]['launch']);argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(INPUT/'recover.py'),phase,'cross26.2012.bucket00.input'];source_native_contract(e,l,argv,pid)
 for phase,pid in [('expected',93061),('promotion',93172)]:
  d=PREP/'native'/EXPECTED_TASK;e=doc(pin(d/(phase+'.exit.json')));l=doc(pin(d/(phase+'.launch.json')));source_native_contract(e,l,A.phase_argv(EXPECTED_TASK,phase),pid);A.phase_outputs_original(EXPECTED_TASK,phase)
 need(gold['independent_launch']==pin(PREP/'native'/EXPECTED_TASK/'expected.launch.json') and gold['independent_exit']==pin(PREP/'native'/EXPECTED_TASK/'expected.exit.json'),'GOLD_REAL2012_EXPECTED_NATIVE')
 need(doc(pin(PREP/'TERMINAL.json'))['status']=='ORIGINAL2012_EXPECTED_PROMOTION_NATIVE0_NOT_FACTOR_PASS','ACTUAL_EXPECTED_TERMINAL')


def scope_contract(*args):
 # Original remainder unchanged: scope/keys/allactualGOLD/coordinates/state/fullcheck/usable boundaries.
 job,root,request,gold,samples,queue,plan,full,ready=args
 need(queue['input_provenance_kind']=='ORIGINAL_NATIVE_YEAR_INPUT' and queue['same_year_hardlink_reuse'] is False and 'year_input_reuse'not in queue and queue['input_source_binding']==pin(PLAN_ADAPTER/'INPUT_SOURCE_BINDING.json'),'2012_QUEUE_NATIVE_INPUT_PROVENANCE')
 raw=Path(F.__file__).read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='scope_contract');sites=0
 for n in fn.body:
  if isinstance(n,ast.Expr)and isinstance(n.value,ast.Call)and len(n.value.args)==2 and isinstance(n.value.args[1],ast.Constant)and n.value.args[1].value=='ORIGINAL63_TASK_ONLY':n.value.args[0]=ast.parse("job['bucket']==0 and job['year']=='2012' and job['scope']=='cross26.00.2012'",mode='eval').body;sites+=1
 need(sites==1,'EXACT_ORIGINAL_YEAR_BUCKET_GUARD');ast.fix_missing_locations(fn);ns=vars(F).copy();exec(compile(ast.Module(body=[fn],type_ignores=[]),str(F.__file__)+':2012_scope_domain_only','exec'),ns);return ns['scope_contract'](*args)


def group_owner_contract(proof,segment,item):
 native=RUN/'native'/(SCOPE+'.segment.'+segment['id'])
 need(Path(proof['launch']['path'])==native/'compute.launch.json' and Path(proof['exit']['path'])==native/'compute.exit.json','EXACT2012_SEGMENT_NATIVE_OWNER')
 need(doc(proof['segment_execution_binding'])['segment_plan']==segment['plan'] and Path(item['validation_plan']['path'])==Path(segment['directory'])/'VALIDATION_PLAN.json' and all(Path(r['path']).parent==Path(segment['directory'])/'output'for r in proof['pairs']),'EXACT2012_PLAN_MEMBER_PROVENANCE')


def formal_job(task):
 need(task==SCOPE,'FORMAL_ONLY2012_BUCKET00_SCOPE_TASK');return A.job(task)

def compiled_collect():
 """Only preparation-domain block changes; original strict fullscope/source/member contracts stay."""
 raw=Path(F.__file__).read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='collect')
 start=next(i for i,n in enumerate(fn.body)if isinstance(n,ast.For)and ast.unparse(n.iter)=='preparation.PHASES')
 following=fn.body[start+1];need(isinstance(following,ast.Expr)and 'GOLD_ACTUAL_NATIVE_EXPECTED_RECEIPTS'in ast.unparse(following),'EXACT_ORIGINAL_PREPARATION_BLOCK')
 fn.body[start:start+2]=ast.parse('preparation_contract(binding,prepared,gold,qa,capsule)').body
 chain=next(n for n in fn.body if isinstance(n,ast.For)and ast.unparse(n.iter)=="['collection', 'collect_plan', 'collect_launch', 'collect_exit', 'scope_queue', 'preparation', 'code_release']")
 chain.iter.elts.append(ast.Constant('input_binding'))
 groups=next(n for n in fn.body if isinstance(n,ast.For)and 'zip(plan['in ast.unparse(n.iter));index=next(i for i,n in enumerate(groups.body)if isinstance(n,ast.Expr)and 'SEGMENT_SCOPE_NATIVE_KEYS_CASES_NOT_FAILED_PREFIX'in ast.unparse(n));groups.body[index+1:index+1]=ast.parse('group_owner_contract(proof,segment,item)').body
 ast.fix_missing_locations(fn);facade=SimpleNamespace(original=SimpleNamespace(job=formal_job));ns=vars(F)|dict(H=H,PREP=PREP,preparation=facade,scope_contract=scope_contract,preparation_contract=preparation_contract,group_owner_contract=group_owner_contract)
 exec(compile(ast.Module(body=[fn],type_ignores=[]),str(F.__file__)+':2012_native_input_preparation_domain_only','exec'),ns);return ns['collect']
collect=compiled_collect()


def plan():
 r=collect(SCOPE);before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[r]if r else[])
 if added:need(changes(S.CTL,{'raw':after},[r])==([],{}),'ORIGINAL_IDEMPOTENT_REPLAY')
 return dict(status='READONLY2012_FORMAL_PLAN_NOT_FULLSCOPE_PASS',eligible=added,waiting_root_binding=r is None,official_write=False)


def post_for_controller():
 fn=FunctionType(F.base.single.post_for_controller.__code__,F.base.single.post_for_controller.__globals__|dict(collect=lambda:collect(SCOPE),changes=changes,AXIS=AXIS));return fn()
