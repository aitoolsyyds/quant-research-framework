import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate,component
from flow_context import PurposeContext,InputIssue,strict_four_quarters
P=Path(__file__).resolve().parent;checks=[]
def cell(v,state='VALID'):return {'value':F(v)if v is not None else None,'state':state,'refs':()}
def row(common,debt,div,asset=100):return {k:cell(v)for k,v in {'ncfcommon':common,'ncfdebt':debt,'ncfdiv':div,'assets':asset}.items()}
records={24000:row(-10,20,-2),23988:row(-5,10,-1),23964:row(-2,4,0)}
answers={'eqnetis_at':F(-1,10),'dbnetis_at':F(1,5),'netis_at':F(1,10),'eqnpo_at':F(3,25),'eqnetis_gr1a':F(-1,20),'eqnetis_gr3a':F(-2,25),'dbnetis_gr1a':F(1,10),'dbnetis_gr3a':F(4,25),'netis_gr1a':F(1,20),'netis_gr3a':F(2,25),'eqnpo_gr1a':F(3,50),'eqnpo_gr3a':F(1,10)}
for name,w in answers.items():
 got=calculate(name,PurposeContext(records,24000,'ARY'),60);assert got==w;checks.append({'case':name,'expected':str(w),'actual':str(got),'pass':True})
for name,change,code in [('eqnetis_at',{'ncfcommon':cell(None,'SOURCE_MISSING')},'HELD_'),('netis_at',{'ncfdebt':cell(None,'SOURCE_MISSING')},'HELD_'),('eqnpo_at',{'ncfdiv':cell(2)},'HELD_POSITIVE_'),('eqnetis_at',{'assets':cell(0)},'SOURCE_'),('eqnetis_at',{'ncfcommon':cell(None,'REJECTED_FIELD_QUALITY_4')},'REJECTED_')]:
 r={m:dict(v)for m,v in records.items()};r[24000].update(change)
 try:calculate(name,PurposeContext(r,24000,'ARY'),60);raise AssertionError('invalidbranchescaped')
 except InputIssue as e:assert e.code.startswith(code);checks.append({'case':name+str(change),'reason':e.code,'pass':True})
r={24000:row(0,0,0)};assert calculate('eqnetis_at',PurposeContext(r,24000,'ARY'),1)==0;checks.append({'case':'true_providerzero_retained_notNULL_noeconomicabsenceclaim','pass':True})
for h in [12,36]:
 try:calculate('netis_gr'+('1a'if h==12 else'3a'),PurposeContext(records,24000,'ARY'),h);raise AssertionError('countescaped')
 except InputIssue as e:assert e.code.startswith('CACHE_');checks.append({'case':'calendarcount'+str(h),'pass':True})
months=[24002,24005,24008,24011];labels=dict(zip(months,['2000-Q1','2000-Q2','2000-Q3','2000-Q4']));quarters={m:row(a,b,c)for m,a,b,c in zip(months,[1,2,-1,0],[-1,3,0,1],[-1,0,-2,0])};out,_=strict_four_quarters(quarters,labels);ctx=PurposeContext(out,months[-1],'ARQ');assert component('netis',ctx)==5 and component('eqnpo',ctx)==1;checks.append({'case':'quarterly_signedflow_sum_anddividendminus_sign','pass':True})
try:component('eqpo',PurposeContext(records,24000,'ARY'));raise AssertionError('grossbuyback fabricated')
except ValueError:checks.append({'case':'grossrepurchase_not_fromnetcommon','pass':True})
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'artificial_only':True},ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))
