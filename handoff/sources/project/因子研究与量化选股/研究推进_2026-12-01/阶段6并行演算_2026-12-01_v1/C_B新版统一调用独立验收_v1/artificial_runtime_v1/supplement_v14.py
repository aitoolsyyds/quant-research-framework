from pathlib import Path
import sys,json,copy,hashlib,os,time,resource
from datetime import datetime
P=Path(__file__).resolve().parent;B=P.parents[1]/'B_阶段6统一调用_v14';sys.path.insert(0,str(B));start=time.monotonic()
import pyarrow as pa,pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(1)
from api import Registry,calculate_batch
from prepared_technical import preflight
from approved_roots import C_INDEPENDENT_PIN
r=Registry();scope=json.loads((P/'scope.json').read_text());calls=json.loads((P/'calls.json').read_text());m=json.loads((P/'valid/input.json').read_text());original=json.loads((P/'actual_rows.json').read_text());checks=[]
def put(n,v):(P/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(p):
 b=p.read_bytes();return dict(path=str(p.resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
for name,sc,err in [('clock_precise',dict(scope,signal_schedule=[dict(scope['signal_schedule'][0],signal_at=m['calendar'][40]['bar_close_at'])]),'SIGNAL_BEFORE_READY'),('seed_precise',dict(scope,seed_starts={k:'2017-01-01'for k in scope['seed_starts']}),'REGISTERED_RECURSIVE_SEED_START_REQUIRED')]:
 z=copy.deepcopy(m);z['scope']=sc;put(name+'.json',z)
 try:preflight(calls,sc,pin(P/(name+'.json')),dict(artifact_root=str(P/(name+'_run')),resume=False,root_authorization=C_INDEPENDENT_PIN),r)
 except ValueError as e:assert str(e)==err;checks.append(dict(case=name,error=str(e),layer='EXACT_METADATA_BEFORE_PACKET'))
 else:raise AssertionError(name)
table=pq.read_table(P/'valid/bars.parquet');data=table.to_pylist()
for name in ['translated','missing_endpoint']:
 d=copy.deepcopy(data)
 if name=='translated':
  for row in d:
   for field in ['open','high','low','close']:row[field]+=500
 else:
  for row in d:
   if row['native_security_id']==scope['security_ids'][0]and str(row['session_date'])==scope['signal_schedule'][1]['observation_cutoff']:row['source_observation_present']=False;row['close']=None
 out=P/name;out.mkdir();packet=out/'bars.parquet';pq.write_table(pa.Table.from_pylist(d,schema=table.schema),packet,compression='zstd');z=copy.deepcopy(m);z['packet']=pin(packet);put(name+'/input.json',z)
 rows,receipt=calculate_batch(calls,scope=scope,input_manifest=pin(out/'input.json'),execution=dict(artifact_root=str(out/'run'),resume=False,root_authorization=C_INDEPENDENT_PIN),registry=r)
 from dataclasses import asdict
 got=[asdict(x)for x in rows];put(name+'/actual_rows.json',got);put(name+'/worker_receipts.json',receipt);assert len(got)==24
 key=lambda a:(a['source_id'],a['security_id'],a['period_id'],a['component_id']);ref={key(a):a for a in original};nulls=0
 for a in got:
  b=ref[key(a)]
  assert a['signal_available_at']==b['signal_available_at'];assert a['latest_input_available_at']<=a['signal_available_at'];assert a['direction']is None
  if name=='translated':assert abs(a['raw_value']-b['raw_value']-500)<1e-9
  elif a['security_id']==scope['security_ids'][0]and a['period_id']==scope['signal_schedule'][1]['period_id']:
   assert a['raw_value'] is None and a['value_status']!='VALID';nulls+=1
  else:assert a['raw_value']==b['raw_value']
 if name=='missing_endpoint':assert nulls==6
 checks.append(dict(case=name,rows=len(got),retained_nulls=nulls,actual_worker_groups=len(receipt)))
result=dict(status='PASS_DIRECT_CLOCK_SEED_AND_DYNAMIC_DATA_DEPENDENCE',PID=os.getpid(),seconds=time.monotonic()-start,checks=checks,peak_self_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,peak_child_RSS_bytes=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,paid_body_reads=0)
assert max(result['peak_self_RSS_bytes'],result['peak_child_RSS_bytes'])<=512*1024**2;assert result['seconds']<=120;put('supplement_result.json',result);print(json.dumps(result),flush=True)
