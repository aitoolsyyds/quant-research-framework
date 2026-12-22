import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate
from flow_context import PurposeContext,InputIssue,strict_four_quarters
P=Path(__file__).resolve().parent;checks=[]
def cell(v,s='VALID'):return {'value':F(v)if v is not None else None,'state':s,'refs':()}
def row(vals):return {k:cell(v)for k,v in vals.items()}
now=row({'assets':100,'assetsc':80,'liabilitiesc':20,'revenue':80,'cor':50,'gp':30,'inventory':20,'receivables':30,'sgna':20,'ncfo':20,'ncff':-8,'ebitda':14,'rnd':5,'workingcapital':999999});old12=row({'assets':80,'revenue':40,'cor':25,'gp':15,'inventory':10,'receivables':10,'sgna':10,'ncfo':10,'ncff':-4,'rnd':4});old24=row({'revenue':20,'cor':5,'gp':15,'inventory':10,'receivables':20,'sgna':10,'rnd':3});old36=row({'ncfo':5,'ncff':-2,'rnd':2});old48=row({'rnd':1});old60=row({'assets':50,'ncfo':4});records={24000:now,23988:old12,23976:old24,23964:old36,23952:old48,23940:old60}
answers={'dsale_dinv':F(2,3),'dsale_drec':F(2,3),'dgp_dsale':F(-2,3),'dsale_dsga':F(2,3),'sale_nwc':F(4,3),'profit_cl':F(7,10),'rd5_at':F(11,100),'ocf_at':F(1,5),'ocf_cl':F(1),'ocf_sale':F(1,4),'ocf_at_chg1':F(3,40),'cfoa_ch5':F(3,25),'ocf_gr1a':F(1,10),'ocf_gr3a':F(3,20),'fincf_at':F(-2,25),'fincf_gr1a':F(-1,25),'fincf_gr3a':F(-3,50)}
for name,want in answers.items():
 got=calculate(name,PurposeContext(records,24000,'ARY'),80);assert got==want,(name,got,want);checks.append({'case':name,'expected':str(want),'actual':str(got),'pass':True})
# StrictCE sum differs frommean_year fallback. Zerooneendpointallowed ifsumpositive.
for a,b,good in [(0,10,True),(-10,10,False),(None,10,False)]:
 rec={m:dict(r)for m,r in records.items()};rec[23988]['inventory']=cell(a,'SOURCE_MISSING'if a is None else'VALID');rec[23976]['inventory']=cell(b)
 try:calculate('dsale_dinv',PurposeContext(rec,24000,'ARY'),80);assert good
 except InputIssue:assert not good
 checks.append({'case':'strictCE_lags_'+str(a)+'_'+str(b),'pass':True})
for field,name,state in [('ncfo','ocf_at','SOURCE_MISSING'),('ncff','fincf_at','SOURCE_MISSING'),('ncfo','ocf_at','REJECTED_FIELD_QUALITY_4'),('rnd','rd5_at','SOURCE_MISSING')]:
 rec={m:dict(r)for m,r in records.items()};rec[24000][field]=cell(None,state)
 try:calculate(name,PurposeContext(rec,24000,'ARY'),80);raise AssertionError('badinputescaped')
 except InputIssue as e:
  if field in('ncfo','ncff')and state=='SOURCE_MISSING':assert e.code.startswith('HELD_')
  checks.append({'case':name+'_'+field+'_'+state,'reason':e.code,'pass':True})
for name,count in [('dsale_dinv',24),('rd5_at',48),('cfoa_ch5',60)]:
 try:calculate(name,PurposeContext(records,24000,'ARY'),count);raise AssertionError('badcountescaped')
 except InputIssue as e:assert e.code.startswith('CACHE_CALENDAR_');checks.append({'case':name+'_count'+str(count),'pass':True})
rec={m:dict(r)for m,r in records.items()};rec[24000]['ncfo']=cell(0);assert calculate('ocf_at',PurposeContext(rec,24000,'ARY'),80)==0;checks.append({'case':'trueCFOzero_validnotmissing','pass':True})
months=[24002,24005,24008,24011];labels=dict(zip(months,['2000-Q1','2000-Q2','2000-Q3','2000-Q4']));r={m:{'ncfo':cell(i),'ncff':cell(-i),'assets':cell(100)}for m,i in zip(months,[1,2,3,4])};out,_=strict_four_quarters(r,labels);assert out[months[-1]]['ncfo']['value']==10 and out[months[-1]]['ncff']['value']==-10 and out[months[-1]]['assets']['value']==100;checks.append({'case':'CFO_NCFF_quarters_sum_once_balanceunchanged','pass':True})
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'artificial_only':True},ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))
