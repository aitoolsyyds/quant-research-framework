"""All ordinary D routes on one anonymous fiscal context, no paid data."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from dataclasses import asdict
from collections import Counter
import json,hashlib,os,time,resource,calendar
from api import H,Registry,calculate_batch
from prepared_finance import FIELDS
T=H/'tests/financial_shared';T.mkdir(parents=True,exist_ok=True)
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,separators=(',',':'),default=str,allow_nan=False)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
r=Registry();calls=[];fields=set()
for sid,rec in r.data['records'].items():
 for rt in rec['routes']:
  if rt['kind']!='finance'or rt.get('guard_kind'):continue
  calls.append(r.call(sid,source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key')));fields.update(rt['source_entry']['numeric_fields'])
assert len({x['source_id']for x in calls})==117
ids=['ARTIFICIAL:940001','ARTIFICIAL:940002'];scores=[dict(period_id='201804',observation_cutoff='2018-04-30',signal_at='2018-05-01T21:00:00+00:00'),dict(period_id='201807',observation_cutoff='2018-07-31',signal_at='2018-08-01T21:00:00+00:00')]
scope=dict(version='ARTIFICIAL_FINANCIAL_CONTEXT_V2',origin='ARTIFICIAL',security_ids=ids,observation_start='2010-03-31',observation_end='2018-03-31',signal_schedule=scores,input_frequency='fiscalreport',score_frequency='monthly',warmup=dict(mode='FISCAL_MONTHGRID',window_units='calendar_months',seed_start=None,missing_policy='LATEST_ASOF_THEN_QUALITY_STRICT4Q'),price_basis='NOT_PRICE',unit='USD_ISSUER_AMOUNTS_NO_FX',clock_model_id='ARTIFICIAL_AR_DATE_ONLY_PLUS4_MONTH_MODEL',pool_binding=None)
grid=[]
for y in range(2010,2019):
 for q in range(1,5):
  mo=q*3;end=date(y,mo,calendar.monthrange(y,mo)[1]);
  if end>date(2018,3,31):continue
  grid.append(dict(dimension='ARQ',reportperiod=str(end),fiscalperiod=f'{y}-Q{q}'))
 if y<2018:grid.append(dict(dimension='ARY',reportperiod=f'{y}-12-31',fiscalperiod=f'{y}-FY'))
flow=set('cor depamor ebit ebitda ebt gp intexp ncfcommon ncfdebt ncfdiv ncff ncfo revenue rnd sgna taxexp'.split());rows=[]
for k,sid in enumerate(ids):
 for g in grid:
  y=int(g['reportperiod'][:4]);q=(int(g['reportperiod'][5:7])+2)//3;end=date.fromisoformat(g['reportperiod']);pub=end+timedelta(days=45);at=pub+timedelta(days=1)
  while at.weekday()>4:at+=timedelta(days=1)
  values={}
  for j,f in enumerate(sorted(fields)):
   def quarter(qq):return 100+j*13+(y-2010)*7+qq*3+k*11
   n=sum(quarter(qq)for qq in range(1,5))if f in flow and g['dimension']=='ARY'else quarter(q)if f in flow else 5000+j*117+(y-2010)*80+q*10+k*90
   values[f]=str(-n if f in ['ncfcommon','ncfdiv']else n)
  rows.append(dict(security_id=sid,**g,public_date=str(pub),assumed_available_at=datetime(at.year,at.month,at.day,21,tzinfo=timezone.utc).isoformat(),actual_published_at=None,currency='USD',values=values,quality={f:'VALID'for f in fields},source_ordinal=len(rows),snapshot_id='ARTIFICIAL_SHARED_FISCAL_V2'))
p=T/'facts.json';put(p,rows);m=dict(schema='SUPPLIED_PREPARED_FINANCE_V2',origin='ARTIFICIAL',snapshot_id='ARTIFICIAL_SHARED_FISCAL_V2',scope=scope,columns=FIELDS,rows=len(rows),payload=pin(p),field_units={f:dict(unit='USD_NATIVE_ISSUER',scale_power10=0,currency='USD')for f in sorted(fields)},report_grid=grid,flow_basis=dict(ARY='ANNUAL_FLOW_AND_PERIOD_END_BALANCES',ARQ='DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCES'));mp=T/'input_manifest.json';put(mp,m);put(T/'calls.json',calls);groups=len({rt['group']for c in calls for rt in r.routes(c['source_id'])if rt['route_id']==c['route_id']});assert p.stat().st_size*groups<=1048576,(p.stat().st_size,groups)
start=time.monotonic();out,rc=calculate_batch(calls,scope=scope,input_manifest=pin(mp),execution=dict(artifact_root=str(T/'run'),resume=False),registry=r);put(T/'outputs.json',[asdict(x)for x in out]);put(T/'receipts.json',rc)
assert len(out)==len(calls)*4 and len({x.source_id for x in out})==117
result=dict(status='PASS_ARTIFICIAL117_FINANCIAL_CALLABILITY_COMPLETE_KEYS_NOT_ALL_NEW_ORACLES',PID=os.getpid(),source_ids=117,route_calls=len(calls),groups=groups,rows=len(out),input_rows=len(rows),payload_bytes=p.stat().st_size,aggregate_decoded_rows=len(rows)*groups,aggregate_payload_bytes=p.stat().st_size*groups,statuses=dict(Counter(x.value_status for x in out)),seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,paid_body_reads=0);put(T/'result.json',result);print(result)
