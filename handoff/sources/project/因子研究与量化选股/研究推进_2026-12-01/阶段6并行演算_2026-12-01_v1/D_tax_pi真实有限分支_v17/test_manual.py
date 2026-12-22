from pathlib import Path
from fractions import Fraction as F
import json,sys
sys.dont_write_bytecode=True
from operators import calculate
from flow_context import PurposeContext,InputIssue,merge
P=Path(__file__).resolve().parent;checks=[]
def cell(v,state='VALID'):return {'value':F(v)if v is not None else None,'state':state,'refs':()}
for pi,tax,w in [(10,2,F(1,5)),(10,0,F(0)),(10,-2,F(-1,5))]:
 ctx=PurposeContext({24000:{'ebt':cell(pi),'taxexp':cell(tax)}},24000,'ARY');got=calculate('tax_pi',ctx,1);assert got==w;checks.append({'case':'positivePI_tax'+str(tax),'expected':str(w),'pass':True})
for pi in [0,-1]:
 ctx=PurposeContext({24000:{'ebt':cell(pi),'taxexp':cell(None,'SOURCE_MISSING')}},24000,'ARY')
 try:calculate('tax_pi',ctx,1);raise AssertionError('guardescaped')
 except InputIssue as e:assert e.code=='SOURCE_NATIVE_EBT_NOT_POSITIVE';checks.append({'case':'nonpositivePI_guard_beforeunusedTAX'+str(pi),'pass':True})
a={'value':F(0),'reportperiod':'2019-09-28','dimension':'ARY'};q={'value':F(1),'reportperiod':'2019-09-28','dimension':'ARQ'};chosen,why=merge(a,q);assert chosen['dimension']=='ARY'and chosen['value']==0;checks.append({'case':'equaldate_annualzero_notlost','pass':True})
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'artificial_only':True},ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))
