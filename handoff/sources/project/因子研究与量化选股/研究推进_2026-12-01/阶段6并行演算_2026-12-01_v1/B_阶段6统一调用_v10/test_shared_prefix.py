"""Broad finite family: one artificial OHLCV context, complete keys, no paid body."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from dataclasses import asdict
from collections import Counter
import hashlib,json,time,os,resource,math
import pyarrow as pa,pyarrow.parquet as pq
from api import H,Registry,calculate_batch
from prepared_technical import COLS,FIELDS
F=H/'tests/shared_prefix';F.mkdir(parents=True,exist_ok=True)
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
r=Registry();calls=[];routes=[];seeds={}
for sid,rec in r.data['records'].items():
 for rt in rec['routes']:
  g=r.data['groups'][rt['group']];d=rt.get('source_entry')or{}
  if g['kind']not in ['technical17','technical_bulk']:continue
  if d.get('category',d.get('kind'))=='STRICT_PREFIX_STATE':
   c=json.loads(Path(g['contract']['path']).read_text());v=rt['execution_version'];seed=('2018-01-02'if '20180102'in v else c['strict_prefix_start'])if g['technical_kind']=='v3'else next(x['start']for x in c['state_starts']if x['version']==v)
   if seed!='2018-01-02':continue
   seeds[rt['route_id']]=seed
  if not set(d.get('fields',['close']))<=set(FIELDS):continue
  calls.append(r.call(sid,source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key')));routes.append(dict(rt,_sid=sid))
assert len({x['source_id']for x in calls})==208 and len(calls)==213
ids=['ARTIFICIAL:930001','ARTIFICIAL:930002'];days=[];d=date(2018,1,2)
while len(days)<281:
 if d.weekday()<5:days.append(d)
 d+=timedelta(days=1)
clock=lambda d:datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
calendar=[dict(date=d.isoformat(),bar_close_at=clock(d).isoformat(),assumed_available_at=clock(days[i+1]).isoformat())for i,d in enumerate(days[:260])]
signals=[dict(period_id=days[i].isoformat()[:7].replace('-',''),observation_cutoff=days[i].isoformat(),signal_at=clock(days[i+1]).isoformat())for i in [199,229]]
scope=dict(seed_starts=seeds,gap_policy='REQUIRE_FULL_DECLARED_PREFIX_NO_RESET',version='ARTIFICIAL_TECHNICAL_BARS_V2',origin='ARTIFICIAL',security_ids=ids,observation_start=days[0].isoformat(),observation_end=days[259].isoformat(),signal_schedule=signals,input_frequency='daily',score_frequency='monthly',price_basis='SNAPSHOT_SPLIT_ADJUSTED_OHLC_USD_PER_SHARE',volume_basis='SNAPSHOT_SPLIT_ADJUSTED_SHARE_QUANTITY',clock_model_id='ARTIFICIAL_ONLY_NEXT_LOGICAL_SESSION_CLOSE')
rows=[]
for k,sid in enumerate(ids):
 for i,c in enumerate(calendar):
  op=100+k*15+i*.25+(i%7)*.5;cl=op+((i%5)-2)*.2;high=max(op,cl)+1+(i%3)*.1;low=min(op,cl)-1-(i%2)*.05;v=1000+(i%13)*100+k*50+i*3
  rows.append(dict(native_security_id=sid,session_date=days[i],open=op,high=high,low=low,close=cl,volume=float(v),source_observation_present=True,field_issue_mask=0,assumed_available_at=clock(days[i+1]),published_at=None,available_at=None,parquet_physical_ordinal=k*260+i,bar_close_at=clock(days[i]),origin='ARTIFICIAL',snapshot_id='ARTIFICIAL_FINITE142_V1'))
schema=pa.schema([('native_security_id',pa.string()),('session_date',pa.date32()),*[(f,pa.float64())for f in FIELDS],('source_observation_present',pa.bool_()),('field_issue_mask',pa.uint32()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('published_at',pa.timestamp('ns',tz='UTC')),('available_at',pa.timestamp('ns',tz='UTC')),('parquet_physical_ordinal',pa.int64()),('bar_close_at',pa.timestamp('ns',tz='UTC')),('origin',pa.string()),('snapshot_id',pa.string())]);table=pa.Table.from_pylist(rows,schema=schema);packet=F/'ARTIFICIAL_bars.parquet';pq.write_table(table,packet,compression='zstd');assert table.schema.names==COLS
manifest=dict(schema='ARTIFICIAL_TECHNICAL_BARS_INPUT_V1',origin='ARTIFICIAL',scope=scope,packet=pin(packet),rows=520,columns=COLS,calendar=calendar,snapshot_id='ARTIFICIAL_FINITE142_V1',logical_fields=sorted({f for rt in routes for f in rt['source_entry'].get('fields',['close'])}));mp=F/'input_manifest.json';put(mp,manifest);put(F/'calls.json',calls)
start=time.monotonic();outputs,receipts=calculate_batch(calls,scope=scope,input_manifest=pin(mp),execution=dict(artifact_root=str(F/'run'),resume=False),registry=r)
assert len({x.source_id for x in outputs})==208 and all(x.security_id in ids and x.period_id in{s['period_id']for s in signals}for x in outputs)
# Literal independent math checks, not all142 new numeric-oracle acceptance.
by={(x.source_id,x.security_id,x.period_id,x.component_id):x for x in outputs};oracle=[]
for sid in ids:
 for s in signals:
  local=[x for x in rows if x['native_security_id']==sid and x['session_date'].isoformat()<=s['observation_cutoff']]
  x=next(x for x in outputs if x.source_id=='TALIB::SMA'and x.security_id==sid and x.period_id==s['period_id']);mean=math.fsum(z['close']for z in local[-30:])/30;assert x.raw_value==mean;oracle.append(dict(source_id='TALIB::SMA',security_id=sid,period=s['period_id'],status='PASS_INDEPENDENT_LITERAL_MEAN'))
put(F/'outputs.json',[asdict(x)for x in outputs]);put(F/'receipts.json',receipts)
put(F/'result.json',dict(status='PASS_ARTIFICIAL_FINITE137_PLUS_RECURSIVE71_SOURCE_213_ROUTE_CALLABILITY_AND_KEYS_NOT_ALL_NUMERIC_ORACLES',origin='ARTIFICIAL',source_ids=208,route_calls=len(calls),output_rows=len(outputs),groups=len(receipts),source_statuses=dict(Counter(x.value_status for x in outputs)),complete_expected_keyset_verified_in_parent=True,independent_oracle=oracle,payload_bytes=packet.stat().st_size,decoded_rows=sum(x['decoded_rows']for x in receipts),aggregate_payload_file_bytes=sum(x['packet_file_bytes']for x in receipts),PID=os.getpid(),seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if __import__('sys').platform=='darwin'else 1024),paid_body_reads=0,new_source_definition_count=0,full524_generic=False));print('PASS_SHARED213',len(outputs))
