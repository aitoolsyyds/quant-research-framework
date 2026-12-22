"""Artificial histories and copied public analytical answers only; no V22payload."""
import collections,json,sys
from decimal import Decimal as D,localcontext
from fractions import Fraction as F
from pathlib import Path
import pandas as pd
from predictors import numerical_context,rank_cohort,weighted_rank,rd_cohort,month,wide,carrier,carried_notice_reason
from prepared_index import PreparedIndex,active_input
P=Path(__file__).resolve().parent;checks=[];numerical_context()
def check(n,a,e):assert a==e,(n,a,e);checks.append({'case':n,'actual':str(a),'expected':str(e),'pass':True})
def row(sid,year,value,rnd=None):
 cells={}
 for j,f in enumerate(['revenue','revenueusd','rnd']):
  v=D(value)if f!='rnd'else D(rnd if rnd is not None else 1);cells[f]={'security_id':sid,'ticker':'ARTIFICIAL','reportperiod':str(year)+'-12-31','fiscalperiod':str(year)+'-FY','field':f,'status':'valid_native_fact','value':str(v),'filing_date':str(year+1)+'-02-01','assumed_available_at':str(year+1)+'-02-02T21:00:00+00:00','source_ref':{'parquet_physical_ordinal':year*10+j,'cache_source_part_index':0},'quality_enum':0,'quality_domain':0}
 return {'security_id':sid,'reportperiod':str(year)+'-12-31','fiscalperiod':str(year)+'-FY','dimension':'ARY','cells':cells}
pool={'SHARADAR:'+str(i)for i in [2,10,20]};now={s:(row(s,2012,2),'VALID_CARRIER')for s in pool};old={s:(row(s,2011,1),'VALID_CARRIER')for s in pool};r=rank_cohort(now,old,pool);check('rank_numericID2before10',[r['SHARADAR:'+str(i)]['rank']for i in [2,10,20]],[1,2,3]);check('samefive_exactrank',weighted_rank([r]*5,'SHARADAR:2','VALID_CARRIER')[0],F(1));check('carrier_required',weighted_rank([r]*5,'SHARADAR:2','SOURCE_NULL_NO_ANNUAL_CARRIER_6_17')[0],None)
bad=row('SHARADAR:2',2012,2);bad['cells']['revenueusd'].update(status='missing_source',value=None);r2=rank_cohort({'SHARADAR:2':(bad,'VALID_CARRIER')},old,{'SHARADAR:2'});check('missingUSD_notranked',r2['SHARADAR:2']['rank'],None)
check('carrier_sourceNULLcurrentRevenue_exists',carrier([bad],month('2013-06-01'))[1],'VALID_CARRIER');check('carry_end_notextend',carrier([bad],month('2014-06-01'))[0],None)
# C powerof2 fixture: X=q*ln2, Y=(3+2*qprev)*ln2, so all5slopes=2 analytically.
sales=[1]
for t in range(1,13):sales.append(sales[-1]*2**(3+2*t))
hist={}
for sidnum in range(1,10):
 sid='SHARADAR:'+str(sidnum);rows=[row(sid,2000+t,sales[t],sales[t]*(2**(t+1)-1))for t in range(13)]
 # CurrentX is never a laggedregressor in currentfive windows: varyonlycurrentRDI for9memberqcut.
 rows[-1]['cells']['rnd']['value']=str(sales[-1]*sidnum);hist[sid]=rows
cases=rd_cohort(hist,set(hist),month('2013-06-01'));check('all9cohort_before_gamma',len(cases),9);check('qcut9_sourcebins',[r['bin']for r in cases],[1,1,1,2,2,2,3,3,3]);check('onlytop3finite',sum(r['value']is not None for r in cases),3)
for r in cases[-3:]:check('rawpower2RD_exact2_'+r['security_id'],abs(D(r['value'])-2)<D('1e-60'),True)
# Badqualityinrequiredhistory must notbeNULLdrop oralterqcutpopulation.
hist['SHARADAR:9'][-2]['cells']['revenueusd'].update(status='rejected_field_quality_4',value=None)
cases=rd_cohort(hist,set(hist),month('2013-06-01'));check('badquality_doesnotremoveqcutmember',cases[-1]['bin'],3);check('badquality_held_notNULLdrop',cases[-1]['state'],'HELD_REQUIRED_GAMMA_NOT_CERTIFIED');check('other_top3_notblocked',cases[-2]['state'],'FINITE_PROJECT')
# Optimized preprocessing must match directacceptedD22 selectors in artificialrawhistories atbothclocks.
master=pd.DataFrame([{'ticker':'ARTIFICIAL','security_id':'SHARADAR:1','currency':'USD'}]);sessions=pd.DataFrame({'session_date':['2021-02-01','2021-03-01','2021-04-01'],'close_at':['2021-02-01T21:00:00Z','2021-03-01T21:00:00Z','2021-04-01T20:00:00Z']});notes=pd.DataFrame(columns=['permaticker','filing_date']);cards={f:{'normalized_unit':'USD'if f=='revenueusd'else'currency','unit_role':'ARTIFICIAL'}for f in ['revenue','revenueusd','rnd']}
def rawrow(i,d,v):return {'ticker':'ARTIFICIAL','dimension':'ARY','date':d,'reportperiod':'2020-12-31','fiscalperiod':'2020-FY','revenue':v,'revenueusd':v,'rnd':1,'parquet_physical_ordinal':i,'resolved_security_id':'SHARADAR:1','identity_resolution':'DIRECT_UNIQUE_NATIVE_TICKER','source_part_index':0}
a=rawrow(0,'2021-01-29',10);b=rawrow(1,'2021-02-26',None);q={i:{x:0 for f in ['ticker','dimension','date','reportperiod','fiscalperiod','revenue','revenueusd','rnd']for x in [f,'domain__'+f]}for i in [0,1]};q[1]['revenue']=q[1]['revenueusd']=2
idx=PreparedIndex({'SHARADAR:1':[a,b]},q,master,sessions,notes,cards,'2021-03-02T21:00:00+00:00')
for clock in ['2021-02-02T21:00:00+00:00','2021-03-02T21:00:00+00:00']:
 direct=active_input.available_history(pd.DataFrame([a,b],dtype=object),q,master,sessions,pd.Timestamp(clock),notes,cards,list(cards))['selected'];cached=idx.select('SHARADAR:1',clock)
 fields=lambda rs:sorted((r['field'],r['filing_date'],r['status'],r['value'],r['assumed_available_at'])for r in rs)
 check('memoized_native_selection_parity_'+clock,fields(cached),fields(direct))
check('currentnotice_doesnotrewritecohort_butholdsconsume',carried_notice_reason([{'filing_date':'2019-02-01'}],[{'filing_date':'2020-02-01'}],'2020-12-31T21:00:00+00:00',lambda d:'2020-02-03T21:00:00+00:00'),'HELD_CURRENT_NONRELIANCE_SCOPE_OF_CARRIED_INPUT')
check('futurenotice_notknownnow',carried_notice_reason([{'filing_date':'2019-02-01'}],[{'filing_date':'2020-02-01'}],'2019-12-31T21:00:00+00:00',lambda d:'2020-02-03T21:00:00+00:00'),None)
import decimal,inspect
decimal.getcontext().rounding=decimal.ROUND_UP;decimal.getcontext().prec=28;numerical_context();check('ambientDecimal_isexplicitly_reset',(decimal.getcontext().prec,decimal.getcontext().rounding),(80,decimal.ROUND_HALF_EVEN))
from predictors import rd
check('adoptedQR_cannot_disable_argument','crosscheck'not in inspect.signature(rd.solve_window).parameters,True)
check('invalid_reportkey_localheld',carrier([dict(bad,reportperiod='')],month('2013-06-01'))[1],'HELD_UNRESOLVED_REPORT_KEY')
(P/'artificial_checks.json').write_text(json.dumps({'status':'PASS_ARTIFICIAL_RUNNER_CHECKS','checks':checks,'count':len(checks),'V22_payload_reads':0,'source_original_reads':0,'independent_answers':'C analyticalpowerof2 slope2 andliteralrank/quartiletargets; normalizerparitytestsverifyoptimizationonly, notindependentfactororacle'},ensure_ascii=False,indent=2)+'\n');print('PASS_ARTIFICIAL_RUNNER',len(checks))
