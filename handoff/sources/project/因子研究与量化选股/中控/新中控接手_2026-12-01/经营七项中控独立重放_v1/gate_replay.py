from pathlib import Path
from fractions import Fraction as F
from unittest.mock import patch
import ast,copy,json,sys,importlib,hashlib
sys.dont_write_bytecode=True
OUT=Path(__file__).resolve().parent;H=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_V20经营七项独立复核_v1');D=H.parent/'D_经营七项角色修正实现_v20';RUN=H.parents[1];BOARD=RUN.parent
sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'));sys.path.append(str(D))
from reader import Stage5Reader
from signed_role_delta import SignedRoleDelta
import pyarrow.parquet as pq
C=json.loads((D/'batch_contract.json').read_text());a=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';approval=dict(path=str(a),sha256=hashlib.sha256(a.read_bytes()).hexdigest())
events=[];readbytes=Path.read_bytes;actual=Stage5Reader.read_for_use;checks=[]
def trip(p,*a,**kw):
 if p.suffix=='.parquet':events.append('CACHE_HASH_ATTEMPT');raise AssertionError('NO_PAYLOAD_BEFORE_GUARD')
 return readbytes(p,*a,**kw)
def decode(*a,**kw):events.append('CACHE_DECODE_ATTEMPT');raise AssertionError('NO_DECODE')
def trace(self,*a,**kw):
 out=actual(self,*a,**kw);events.append('ACTUAL_STAGE5_'+out.code);return out
with patch.object(Path,'read_bytes',trip),patch.object(pq,'read_table',decode),patch.object(Stage5Reader,'read_for_use',trace):
 reader=Stage5Reader();signed=SignedRoleDelta(C,reader,approval);result=signed.preflight();checks.append(dict(case='real_signed7_all_roles_allow',decisions=len(result['decisions']),pass_equal=True))
 source=C['sources'][0];role=source['role_bindings'][0];base=dict(source_id=source['source_id'],role=role['input'],fields=role['effective_fields'],identity=reader.guard_identity(),**C['role_delta_scope'])
 mutations={'purpose':('purpose','effect_research'),'clock':('decision_at','2021-01-03T21:00:00+00:00'),'native':('native_ids',[108939]),'units':('unit_scope','USDx1e6'),'dimension':('ar_dimensions',['ART']),'source':('source_id','NOT_REGISTERED'),'future_field':('fields',role['effective_fields']+['future_return']),'registry':('identity',dict(reader.guard_identity(),registry_sha256='bad')),'period':('period_id','202013'),'duplicate_field':('fields',role['effective_fields']+[role['effective_fields'][0]])}
 for case,(key,value)in mutations.items():
  request=copy.deepcopy(base);request[key]=value
  try:signed.check(**request)
  except (ValueError,AssertionError)as e:checks.append(dict(case=case,actual_rejection=str(e)))
  else:raise AssertionError(case)
 # Exact frozen entry prefix, through its guard-only exit. Only write root is redirected.
 tree=ast.parse((D/'run_formulas_guardfirst.py').read_text());nodes=[]
 for node in tree.body:
  if isinstance(node,ast.FunctionDef)and node.name=='write':
   node=ast.parse("def write(n,x): (C_OUTPUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\\n')").body[0]
  nodes.append(node)
  if isinstance(node,ast.If)and "'--guard-only'"in ast.unparse(node.test):break
 oldargv=sys.argv;sys.argv=[str(D/'run_formulas_guardfirst.py'),'--guard-only']
 try:
  try:exec(compile(ast.fix_missing_locations(ast.Module(body=nodes,type_ignores=[])),str(D/'run_formulas_guardfirst.py'),'exec'),dict(__file__=str(D/'run_formulas_guardfirst.py'),C_OUTPUT=OUT))
  except SystemExit as e:assert e.code==0;checks.append(dict(case='actual_frozen_entry_prefix_allow',guard_only_exit=0,only_delta='evidence output root redirected to C'))
 finally:sys.argv=oldargv
assert not any(e.startswith('CACHE_')for e in events)
# D numerical calls below are targets under synthetic fixtures, never independent answers.
from operators import calculate,InputIssue
from context import PurposeContext
cases=[]
def run(name,cells,count=60,expected=None,error=None):
 records={100:{k:dict(value=F(v)if state=='VALID'else None,state=state,refs=())for k,(v,state)in cells.items()}}
 ctx=PurposeContext(records,100,'ARY')
 try:got=calculate(name,ctx,count)
 except InputIssue as e:
  assert error is not None and error in e.code,(name,e.code,error);cases.append(dict(name=name,expected_error=error,actual=e.code));return
 assert error is None and got==expected,(name,got,expected);cases.append(dict(name=name,exact=str(got)))
normal=dict(assets=(100,'VALID'),ebitda=(20,'VALID'),rnd=(3,'VALID'),cor=(40,'VALID'),opex=(10,'VALID'),intexp=(2,'VALID'))
run('op_at',normal,expected=F(23,100))
for state,error in [('SOURCE_MISSING',None),('REJECTED_FIELD_QUALITY_4','REJECTED_FIELD_QUALITY_4'),('CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT','CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT'),('HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND','HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND')]:
 row=dict(normal,rnd=(0,state));run('op_at',row,expected=F(1,5)if error is None else None,error=error)
run('op_at',dict(normal,assets=(0,'VALID')),error='SOURCE_POSITIVE_ASSET_REQUIRED')
run('op_atl1',normal,count=12,error='CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
run('opex_at',normal,expected=F(1,2))
run('opex_at',dict(normal,cor=(0,'SOURCE_MISSING')),error='SOURCE_MISSING_RAW_ROLE')
run('opex_gr1',normal,count=12,error='CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
run('ope_gr3a',normal,count=36,error='CACHE_CALENDAR_HISTORY_NOT_ABOVE_36')
(OUT/'gate_and_boundary_result.json').write_text(json.dumps(dict(status='PASS',gate_checks=checks,events=events,cache_hash_attempts=0,cache_decode_attempts=0,actual_entry_prefix_executed=True,synthetic_production_target_checks=cases,D_math_used_as_independent_real_answer=False),ensure_ascii=False,indent=2)+'\n')
print('PASS',len(checks),'real gate/entry checks,',len(cases),'literal-answer artificial cases, cache hash/decode0',flush=True)
