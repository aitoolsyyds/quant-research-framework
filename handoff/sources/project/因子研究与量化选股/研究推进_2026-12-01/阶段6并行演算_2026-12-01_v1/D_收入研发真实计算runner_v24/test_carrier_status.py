"""Regression: declared sourceNULL carrier and untrustedheld differ observably."""
import json
from pathlib import Path
from fractions import Fraction
from predictors import rank_cohort,weighted_rank
P=Path(__file__).resolve().parent;sid='SHARADAR:900001';checks=[]
for label,now,old,want in [('nowNULL',(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'),(None,'VALID_CARRIER'),'SOURCE_NULL'),('lagNULL',(None,'VALID_CARRIER'),(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'),'SOURCE_NULL'),('nowHELD',(None,'HELD_UNRESOLVED_REPORT_KEY'),(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'),'HELD'),('lagHELD',(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'),(None,'HELD_INPUT_CONTEXT_badclock'),'HELD')]:
 r=rank_cohort({sid:now},{sid:old},{sid})[sid];assert r['state']==want,(label,r['state'],want);checks.append({'case':label,'expected':want,'actual':r['state'],'reason':r['reason']})
weighted=[{sid:{'rank':x,'state':'FINITE_RANK_INPUT','reason':None}}for x in [1,2,3,1,2]]
assert weighted_rank(weighted,sid,'VALID_CARRIER')==(Fraction(26,15),'FINITE',None);checks.append({'case':'currentRevenueNULL_validcarrier_doesnot_readcurrentRevenue','expected':'26/15','actual':'26/15'})
r=rank_cohort({sid:(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17')},{sid:(None,'VALID_CARRIER')},{sid})
assert weighted_rank([r]*5,sid,'VALID_CARRIER')[1]=='SOURCE_NULL';checks.append({'case':'sourceNULL_rank_not_upgraded_duringweight','actual':'SOURCE_NULL'})
(P/'carrier_status_checks.json').write_text(json.dumps({'status':'PASS_LITERAL_SOURCE_NULL_VS_HELD_REGRESSION','checks':checks,'realbodyreads':0},ensure_ascii=False,indent=2)+'\n');print('PASS_CARRIER_STATUS',len(checks))
