import sys,json
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate,InputIssue
from context import PurposeContext
P=Path(__file__).resolve().parent
rows={0:dict(assets=100,ebitda=20,rnd=5,cor=40,opex=10,intexp=3),-12:dict(assets=80,ebitda=15,rnd=3,cor=30,opex=10,intexp=2),-36:dict(assets=70,ebitda=10,rnd=2,cor=20,opex=5,intexp=1)}
def records():return {m:{f:{'value':F(v),'state':'VALID','refs':()}for f,v in row.items()}for m,row in rows.items()}
checks=[]
def expect(name,mutate,code=None,want=None,count=60):
 r=records();mutate(r);ctx=PurposeContext(r,0,'ARY')
 try:v=calculate(name,ctx,count)
 except InputIssue as e:
  assert code and e.code.startswith(code),(name,e.code,code)
  checks.append({'name':name,'expected_code':code,'actual_code':e.code,'pass':True});return
 assert code is None and v==want,(name,v,want);checks.append({'name':name,'expected_value':str(want),'pass':True})
def setv(r,m,f,v):r[m][f]['value']=F(v)
def sets(r,m,f,s):r[m][f].update(value=None,state=s)
for name in ['op_at','op_atl1','opex_at','ope_gr1a','ope_gr3a']:
 lag=-12 if name=='op_atl1'else 0
 expect(name,lambda r:setv(r,lag,'assets',0),'SOURCE_')
 expect(name,lambda r:setv(r,lag,'assets',-1),'HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK')
 expect(name,lambda r:sets(r,lag,'assets','SOURCE_MISSING'),'HELD_UNBOUND_HELPER_FALLBACK_assets')
for name,h in [('opex_gr1',12),('opex_gr3',36)]:
 expect(name,lambda r:(setv(r,-h,'cor',0),setv(r,-h,'opex',0)),'SOURCE_OLD_TOTAL_COST_NOT_POSITIVE')
 expect(name,lambda r:(setv(r,-h,'cor',-2),setv(r,-h,'opex',1)),'SOURCE_OLD_TOTAL_COST_NOT_POSITIVE')
expect('op_at',lambda r:sets(r,0,'rnd','SOURCE_MISSING'),want=F(1,5))
for state in ['REJECTED_FIELD_QUALITY_4','HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND','CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT']:
 expect('op_at',lambda r:sets(r,0,'rnd',state),state)
(P/'context_boundary_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'scope':'human fixtures real PurposeContext; no factual cache decode'},ensure_ascii=False,indent=2)+'\n');print('PASS_CONTEXT_BOUNDARIES',len(checks))
