"""Explicit artificial rawfacts; no factors or real securities."""
import json,sys
from pathlib import Path
import pandas as pd
sys.dont_write_bytecode=True
from active_input import available_history
P=Path(__file__).resolve().parent
master=pd.DataFrame([{'ticker':'ARTIFICIAL','security_id':'SHARADAR:1','currency':'USD'}]);sessions=pd.DataFrame({'session_date':['2021-02-01','2021-03-01','2021-04-01'],'close_at':['2021-02-01T21:00:00Z','2021-03-01T21:00:00Z','2021-04-01T20:00:00Z']});notices=pd.DataFrame(columns=['permaticker','filing_date']);cards={f:{'normalized_unit':'USD'if f=='revenueusd'else'currency','unit_role':'synthetic fixture'}for f in ['revenue','revenueusd','rnd']};checks=[]
def row(i,d,v):return {'ticker':'ARTIFICIAL','dimension':'ARY','date':d,'reportperiod':'2020-12-31','fiscalperiod':'2020-FY','revenue':v,'revenueusd':v,'rnd':1,'parquet_physical_ordinal':i,'resolved_security_id':'SHARADAR:1','identity_resolution':'DIRECT_UNIQUE_NATIVE_TICKER','source_part_index':0}
def run(rows,clock,qchange=None):
 q={r['parquet_physical_ordinal']:{x:0 for f in ['ticker','dimension','date','reportperiod','fiscalperiod','revenue','revenueusd','rnd']for x in [f,'domain__'+f]}for r in rows}
 for r in rows:
  if r['revenue']is None:q[r['parquet_physical_ordinal']]['revenue']=2
 if qchange:qchange(q)
 return available_history(pd.DataFrame(rows,dtype=object),q,master,sessions,pd.Timestamp(clock),notices,cards,['revenue'])['selected'][0]
a=row(0,'2021-01-29',10);b=row(1,'2021-02-26',None)
r=run([a,b],'2021-03-02T21:00:00Z');assert r['value']is None and r['status']=='missing_source';checks.append({'case':'latest_sourceNULL_notfallback_old10','pass':True})
r=run([a,b],'2021-02-02T21:00:00Z');assert r['value']=='10';checks.append({'case':'future_bad_fact_notblock_old10','pass':True})
b=row(1,'2021-02-26',20);d=row(2,'2021-02-26',21)
r=run([a,b,d],'2021-03-02T21:00:00Z');assert r['value']is None and r['status']=='ambiguous_latest_vintage';checks.append({'case':'latest_conflict_no_oldfallback','pass':True})
r=run([a,b],'2021-03-02T21:00:00Z',lambda q:q[1].update(revenue=4));assert r['value']is None and r['status']=='rejected_field_quality_4';checks.append({'case':'latest_badquality_no_oldfallback','pass':True})
r=run([a],'2021-02-02T21:00:00Z');assert r['actual_available_at']is None and r['published_at']is None and r['assumed_available_at'];checks.append({'case':'assumed_clock_notactual','pass':True})
bad=dict(a,resolved_security_id='SHARADAR:2')
try:run([bad],'2021-02-02T21:00:00Z');raise AssertionError('identityaccepted')
except ValueError:checks.append({'case':'wrongclass_context_denied','pass':True})
unclocked=dict(a,date=None,parquet_physical_ordinal=3)
r=run([a,unclocked],'2021-02-02T21:00:00Z');assert r['value']is None and r['status']=='unresolved_source_timing_no_old_fallback';checks.append({'case':'unknown_source_clock_no_oldfallback','pass':True})
(P/'active_asof_fixture_checks.json').write_text(json.dumps({'status':'PASS_ARTIFICIAL_RAW_INPUT_SELECTION','checks':checks,'real_security_values':0,'source_body_reads':0,'factor_math':0},ensure_ascii=False,indent=2)+'\n');print('PASS_ASOF',len(checks))
