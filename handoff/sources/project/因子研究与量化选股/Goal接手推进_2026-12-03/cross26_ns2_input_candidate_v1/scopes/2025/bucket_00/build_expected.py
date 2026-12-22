"""Existing independent Fraction/Decimal AST with explicit full-reference availability states."""
from pathlib import Path
from fractions import Fraction
from decimal import localcontext
import json,hashlib,importlib.util,collections
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03');NUM=BASE.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';SCOPE=HERE;MARKET=HERE/'shared_market'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(ref):assert pin(Path(ref['path']))==ref;return json.loads(Path(ref['path']).read_bytes())
p=NUM/'C_Formulaic历史价格变化率八项_v6/oracle.py';s=importlib.util.spec_from_file_location('_independent_fraction_decimal_ast',p);math=importlib.util.module_from_spec(s);s.loader.exec_module(math)
request=json.loads((SCOPE/'REQUEST.json').read_bytes());samples=json.loads((SCOPE/'PRESPECIFIED_SAMPLES.json').read_bytes());capsule=json.loads((MARKET/'INPUT_READY.json').read_bytes());assert capsule['request']==pin(SCOPE/'REQUEST.json') and capsule['origin']=='REAL';assert samples['sample_count']==len(samples['samples']) and not samples['production_factor_results_opened']
files={Path(r['path']).stem:r for r in capsule['files']}
for r in files.values():assert pin(Path(r['path']))==r
values=np.load(files['values']['path'],mmap_mode='r',allow_pickle=False);states=np.load(files['states']['path'],mmap_mode='r',allow_pickle=False);ordinals=np.load(files['source_ordinals']['path'],mmap_mode='r',allow_pickle=False)
with np.load(request['input']['reference_mask']['path'],allow_pickle=False) as z:axis=z['native'].copy();refstates=z['state'].copy();refdates=z['dates'].tolist()
calendar=doc(request['input']['calendar'])['calendar'];dateindex={r['period_id']:i for i,r in enumerate(calendar)};nativeindex={int(axis[c]):i for i,c in enumerate(capsule['native_columns'])};pools={dateindex[d]:[int(n) for n,s in zip(axis,row,strict=True) if int(s)==1] for d,row in zip(refdates,refstates,strict=True)};unknown={dateindex[d]:int((row==2).sum()) for d,row in zip(refdates,refstates,strict=True)};specs={r['source_id']:r for r in json.loads((NUM/'C_横截面34共享上下文_v36/exact34_specs.json').read_bytes())};fields={f:i for i,f in enumerate(['open','high','low','close','volume'])}
class Oracle(math.SourceASTOracle):
 def __init__(self):
  super().__init__({},[],pools);self.held=set();self.nulls=set();self.reference_reads={};self.leaf_reads={}
 def get(self,p,t,f):
  assert t<=dateindex[request["scope"]["last"]],"CALENDAR_ONLY_ORACLE_ACCESS_FORBIDDEN"
  if 0<=t<len(calendar) and p in {641563,641950} and calendar[t]["period_id"]<{641563:"2024-05-13",641950:"2024-07-17"}[p]:self.held.add("PRE_SNAPSHOT_HISTORY_NOT_VERIFIED");return None
  if t<0 or t>=len(calendar):self.nulls.add('STRUCTURAL_PREHISTORY');return None
  if f=='returns':
   if t==0:self.nulls.add('STRUCTURAL_PREHISTORY');return None
   a=self.get(p,t,'close');b=self.get(p,t-1,'close');return None if a is None or b is None else (a-b)/b
  assert f in fields and p in nativeindex;i=nativeindex[p];k=fields[f];status=int(states[i,t,k]);oid=int(ordinals[i,t]);self.leaf_reads[(p,t,f)]=dict(native=p,observation=calendar[t]['period_id'],field=f,shared_state=status,source_row_id=oid)
  if status==1:
   v=float(values[i,t,k]);assert np.isfinite(v) and (v>=0 if f=='volume' else v>0);return Fraction.from_float(v)
  if status in {0,2}:self.nulls.add('NO_OBSERVATION' if status==0 else 'SOURCE_NULL');return None
  self.held.add('FIELD_QUALITY_OR_CLOCK:'+str(status));return None
 def pool_ready(self,t):
  assert t<=dateindex[request["scope"]["last"]],"CALENDAR_ONLY_ORACLE_REFERENCE_FORBIDDEN"
  self.reference_reads[t]=dict(observation=calendar[t]['period_id'],eligible=len(pools.get(t,[])),unknown=unknown.get(t),bound=t in pools)
  if t not in pools:self.held.add('MISSING_BOUND_REFERENCE_POOL');return False
  if unknown[t]:self.held.add('UNRESOLVED_REFERENCE_POOL');return False
  return True
 def rank(self,arg,t):return super().rank(arg,t) if self.pool_ready(t) else {}
 def ev(self,node,p,t):
  if node['kind']=='call' and node['name']=='scale' and not self.pool_ready(t):return None
  if node['kind']=='call' and node['name']=='abs':
   v=self.ev(node['args'][0],p,t);return None if v is None else abs(v)
  if node['kind']=='binary' and node['op']=='^':
   a=self.ev(node['left'],p,t);b=self.ev(node['right'],p,t)
   if a is None or b is None:return None
   assert isinstance(b,Fraction) and b.denominator==1;return a**int(b)
  return super().ev(node,p,t)
rows=[]
with localcontext() as ctx:
 ctx.prec=160
 for sample in samples['samples']:
  d,n,sid,_=sample['key'];oracle=Oracle();v=oracle.ev(specs[sid]['exact_formula']['expression_tree'],n,dateindex[d]);state='HELD' if oracle.held else 'SOURCE_NULL' if v is None else 'FINITE';assert state!='HELD' or v is None
  if state=='FINITE':raise ValueError('FINITE_CASE_REQUIRES_EXACT_LITERAL_AND_RAW_FIELD_INDEPENDENT_READBACK_BEFORE_ADOPTION')
  rows.append(dict(key=sample['key'],state=state,exact=None,raw=None,held_reasons=sorted(oracle.held),null_reasons=sorted(oracle.nulls),reference_reads=list(oracle.reference_reads.values()),leaf_reads=list(oracle.leaf_reads.values()),independent_ast=pin(p)))
assert len(rows)==samples['sample_count'] and {tuple(x['key']) for x in rows}=={tuple(x['key']) for x in samples['samples']}
result=dict(status='CROSS26_DYNAMIC_YEAR_INDEPENDENT_STATE_EXPECTATION_CANDIDATE_NOT_ADOPTED',scope=request['scope'],values=rows,states=dict(collections.Counter(x['state'] for x in rows)),sample_count=len(rows),request=pin(SCOPE/'REQUEST.json'),sample_plan=pin(SCOPE/'PRESPECIFIED_SAMPLES.json'),input_capsule=pin(MARKET/'INPUT_READY.json'),independent_ast=pin(p),adapter=pin(Path(__file__).resolve()),production_operators_imported=False,production_factor_results_opened=False,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,limitations=['State cases are conditional on adopted C136 membership; unknown candidates remain HELD.','Shared input reused; any finite case requires independent raw field readback before adoption.'],efficacy_authorized=False,effects=False)
with (HERE/'EXPECTED_CANDIDATE.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
print(json.dumps(dict(samples=len(rows),states=result['states'],finite_arithmetic_cases=0)))
