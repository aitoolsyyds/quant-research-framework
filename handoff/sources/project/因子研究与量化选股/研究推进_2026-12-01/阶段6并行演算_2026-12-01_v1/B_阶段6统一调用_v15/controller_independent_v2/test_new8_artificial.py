from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from dataclasses import asdict
from collections import Counter
import json,hashlib,calendar,time,os,resource
from api import H,Registry,calculate_batch
from new8_dispatch import month_clock
T=H/'controller_independent_v2/new8_smoke';T.mkdir(parents=True,exist_ok=True);r=Registry();results=[]
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,separators=(',',':'),default=str,allow_nan=False)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def run(group,ctx,rows,period='202012',at='2021-01-04T21:00:00+00:00'):
 d=T/group;d.mkdir(exist_ok=True);calls=[]
 for sid,rec in r.data['records'].items():
  for rt in rec['routes']:
   if rt['group']==group and rt.get('variant_key')is None:calls.append(r.call(sid,source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key')))
 scope=dict(clock_profile=PROFILE,version='ARTIFICIAL_EIGHT_COMPONENTS_V2',origin='ARTIFICIAL',component_group=group,period_id=period,signal_at=at);p=d/'packet.json';put(p,ctx);m=dict(schema='NEW8_PREPARED_ARTIFICIAL_CONTEXT_V1',origin='ARTIFICIAL',scope=scope,rows=rows,packet=pin(p));mp=d/'manifest.json';put(mp,m);put(d/'calls.json',calls);a,rc=calculate_batch(calls,scope=scope,input_manifest=pin(mp),execution=dict(artifact_root=str(d/'run'),resume=False),registry=r);put(d/'outputs.json',[asdict(x)for x in a]);put(d/'receipts.json',rc);results.append(dict(group=group,sources=sorted({x.source_id for x in a}),rows=len(a),statuses=dict(Counter(x.value_status for x in a)),receipt=rc[0]));return a
PROFILE=dict(version='ARTIFICIAL_NEXT_WEEKDAY_CLOSE21_WITH_DECLARED_CLOSURES_V1',closed_dates=[f'{y}-01-01'for y in range(2005,2022)])
start=time.monotonic();days=[];d=date(2018,1,2)
while d<=date(2018,4,30):
 if d.weekday()<5:days.append(d)
 d+=timedelta(days=1)
def next_day(d):
 d+=timedelta(days=1)
 while d.weekday()>4:d+=timedelta(days=1)
 return d
ht=dict(calendar_model='ARTIFICIAL_WEEKDAY_GRID_ONLY',origin='ARTIFICIAL',security_id='ARTIFICIAL:950001',seed_start='2018-01-02',dates=list(map(str,days)),close=[float(100+i*.15+(i%7)*.4)for i in range(len(days))],observed=[True]*len(days),field_masks=[0]*len(days),assumed_available_at=[str(next_day(d))+'T21:00:00+00:00'for d in days],actual_published_at=None,unit='USD_PER_FIXED_SNAPSHOT_SPLIT_SHARE');a=run('HT_MAMA_SHARED_FULL_STATE_V19',ht,len(days),'201804','2018-05-01T21:00:00+00:00');assert len(a)==6
rows=[];targets=list(range(960001,960009))
for k,sid in enumerate(targets):
 for mo in range(7,13):
  m=f'2020-{mo:02d}';at=month_clock(m.replace('-',''),PROFILE).isoformat();rows.append(dict(permaticker=sid,month=m,v16_bucket=0,v16_file_ordinal=len(rows),vendor_observed_month_count=12+k*5+(mo-12),vendor_history_origin='2010-01-04',vendor_left_censored=False,last_observed_closeunadj=10.,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=.01+(k+mo)*.0001,monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at=at,endpoint_source_row_id=len(rows)))
a=run('D26_SHARED_MONTHLY_TARGET_CONTEXT',dict(origin='ARTIFICIAL',rows=rows,targets=targets,month='2020-12'),len(rows));assert len(a)==16
vintages={};ordinal=0
for k,identifier in enumerate(range(970001,970009)):
 sid='ARTIFICIAL:'+str(identifier);records=[]
 for y in range(2005,2020):
  t=y-2005;filing=f'{y+1}-02-15';at=f'{y+1}-02-16T21:00:00+00:00';rev=10000+k*137+t*500+t*t*(k+1)*13;rnd=100+(k+1)*t*t*3+t*7
  for field,value in [('revenue',rev),('revenueusd',rev),('rnd',rnd)]:records.append(dict(security_id=sid,ticker='ARTIFICIAL'+str(identifier),dimension='ARY',reportperiod=f'{y}-12-31',fiscalperiod=f'{y}-FY',field=field,value=str(value),status='valid_native_fact',filing_date=filing,assumed_available_at=at,available_at=at,source_filing_clock=at,source_ref=dict(parquet_physical_ordinal=ordinal,cache_source_part_index=0),quality_enum=0,quality_domain=0))
  ordinal+=1
 vintages[sid]=records
pools={str(y)+'12':list(vintages)for y in range(2014,2020)};pools.update({f'2020{mo:02d}':list(vintages)for mo in range(1,13)});clocks={}
for y in range(2010,2021):
 for mo in range(1,13):
  mm=y*12+mo-1;end=date(y,mo,calendar.monthrange(y,mo)[1]);clocks[str(mm)]=str(next_day(end))+'T21:00:00+00:00'
labels=set(pools);clocks={str(int(label[:4])*12+int(label[4:])-1):month_clock(label,PROFILE).isoformat()for label in labels}
a=run('D24_SHARED_NATIVE_COHORT_INDEX',dict(origin='ARTIFICIAL',vintages=vintages,pools=pools,clock_by_month=clocks),sum(map(len,vintages.values())));assert len(a)==16
assert len({sid for x in results for sid in x['sources']})==8
put(T/'result.json',dict(status='PASS_EIGHT_ARTIFICIAL_COMPONENT_SMOKE_NOT_REAL_ADAPTER_ACCEPTANCE',PID=os.getpid(),groups=results,total_rows=sum(x['rows']for x in results),paid_body_reads=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));print('PASS_NEW8',sum(x['rows']for x in results))
