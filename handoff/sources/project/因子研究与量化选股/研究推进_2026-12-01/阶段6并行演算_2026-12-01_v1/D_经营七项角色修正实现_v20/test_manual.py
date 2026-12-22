import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate,InputIssue
P=Path(__file__).resolve().parent;checks=[]
class FixtureContext:
 def __init__(self,records):self.records=records;self.branches=[]
 def read(self,f,lag=0,role='raw'):
  if lag not in self.records:raise InputIssue('CACHE_EXACT_REPORT_MONTH_ABSENT')
  v=self.records[lag][f]
  if isinstance(v,str):raise InputIssue(v)
  return F(v)
rows={0:{'assets':100,'ebitda':20,'rnd':5,'opinc':1,'cor':40,'opex':10,'intexp':3},12:{'assets':80,'ebitda':15,'rnd':3,'cor':30,'opex':10,'intexp':2},36:{'assets':70,'ebitda':10,'rnd':2,'cor':20,'opex':5,'intexp':1}}
answers={'op_at':F(1,4),'op_atl1':F(5,16),'opex_at':F(1,2),'opex_gr1':F(1,4),'opex_gr3':F(1),'ope_gr1a':F(1,25),'ope_gr3a':F(2,25)}
for name,w in answers.items():
 got=calculate(name,FixtureContext(rows),60);assert got==w;checks.append({'case':name,'expected':str(w),'actual':str(got),'pass':True})
for state,passcase in [('SOURCE_MISSING_RAW_ROLE:rnd',True),('REJECTED_FIELD_QUALITY_4',False),('HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND',False),('CACHE_WINDOW_MISSING',False)]:
 r={m:dict(x)for m,x in rows.items()};r[0]['rnd']=state
 try:value=calculate('op_at',FixtureContext(r),60);assert passcase and value==F(1,5)
 except InputIssue:assert not passcase
 checks.append({'case':'RDcoalesce_'+state,'pass':True})
r={m:dict(x)for m,x in rows.items()};r[0]['opex']='SOURCE_MISSING_RAW_ROLE:opex'
try:calculate('opex_at',FixtureContext(r),60);raise AssertionError('totalcostNAfilled')
except InputIssue:checks.append({'case':'totalcoststrictNULL_noresidual','pass':True})
for name,h in [('op_atl1',12),('opex_gr3',36),('ope_gr1a',12)]:
 try:calculate(name,FixtureContext(rows),h);raise AssertionError('countcompressed')
 except InputIssue as e:assert e.code.startswith('CACHE_');checks.append({'case':name+'_countboundary','pass':True})
assert calculate('op_at',FixtureContext(rows),60)!=F(rows[0]['opinc'],rows[0]['assets']);checks.append({'case':'OP_notnativeOPINCalone','pass':True})
assert calculate('opex_at',FixtureContext(rows),60)!=F(rows[0]['opex'],rows[0]['assets']);checks.append({'case':'TOTALCOST_notnativeOpExalone','pass':True})
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'actual_cache_decodes':0,'real_factor_values_computed':0},ensure_ascii=False,indent=2)+'\n');print('PASS_ARTIFICIAL_ONLY',len(checks))
