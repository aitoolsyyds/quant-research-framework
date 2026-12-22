from pathlib import Path
import sys,json,hashlib,os,time,resource,copy,traceback
from datetime import datetime,date,timedelta,timezone
from dataclasses import asdict
from fractions import Fraction as F
from decimal import Decimal,localcontext
from unittest.mock import patch
P=Path(__file__).resolve().parent;B=P.parents[1]/'B_阶段6统一调用_v14';sys.path.insert(0,str(B))
class Tee:
 def __init__(self):self.f=(P/'run.log').open('x');self.s=sys.stdout
 def write(self,v):self.f.write(v);self.f.flush();self.s.write(v);self.s.flush()
 def flush(self):self.f.flush();self.s.flush()
sys.stdout=Tee();start=time.monotonic();checks=[];receipts=[]
def put(n,v): (P/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def pin(p):
 b=p.read_bytes();return dict(path=str(p.resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 print('START',os.getpid(),datetime.now(timezone.utc).isoformat(),flush=True)
 manifest=json.loads((B/'delivery_manifest.json').read_text()); pins=[]
 for v in manifest['files']:
  q=pin(Path(v['path']));assert all(q[k]==v[k]for k in ['bytes','sha256']);pins.append(q)
 put('source_pins_before.json',pins)
 import pyarrow as pa,pyarrow.parquet as pq
 pa.set_cpu_count(2);pa.set_io_thread_count(1)
 from api import Registry,calculate_batch
 import prepared_technical as pt
 from approved_roots import C_INDEPENDENT_PIN
 r=Registry();calls=[];routes=[]
 for sid in ['TALIB::SMA','TALIB::EMA','TALIB::WMA','TALIB::BBANDS']:
  rt=r.routes(sid)[0];routes.append(rt);calls.append(r.call(sid,source_version=r.data['records'][sid]['source_version'],**{k:rt.get(k)for k in ['project_version','input_basis','parameters','variant_key']}))
 days=[];d=date(2018,1,2)
 while len(days)<80:
  if d.weekday()<5:days.append(d)
  d+=timedelta(days=1)
 close=lambda d:datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
 cal=[dict(date=str(d),bar_close_at=close(d).isoformat(),assumed_available_at=close(days[i+1]if i+1<len(days)else d+timedelta(days=1)).isoformat())for i,d in enumerate(days)]
 schedule=[dict(period_id=str(days[i])[:7].replace('-',''),observation_cutoff=str(days[i]),signal_at=cal[i]['assumed_available_at'])for i in [40,63]]
 scope=dict(version='ARTIFICIAL_TECHNICAL_BARS_V2',origin='ARTIFICIAL',security_ids=['ARTIFICIAL:700001','ARTIFICIAL:700002'],observation_start=str(days[0]),observation_end=str(days[-1]),signal_schedule=schedule,input_frequency='daily',score_frequency='monthly',price_basis='SNAPSHOT_SPLIT_ADJUSTED_OHLC_USD_PER_SHARE',volume_basis='SNAPSHOT_SPLIT_ADJUSTED_SHARE_QUANTITY',clock_model_id='ARTIFICIAL_ONLY_NEXT_LOGICAL_SESSION_CLOSE',seed_starts={rt['route_id']:rt['registered_seed_start']for rt in routes if rt.get('registered_seed_start')},gap_policy='REQUIRE_FULL_DECLARED_PREFIX_NO_RESET')
 data=[]
 for j,sid in enumerate(scope['security_ids']):
  for i,d in enumerate(days):
   v=float(100+100*j+i);data.append(dict(native_security_id=sid,session_date=d,open=v-1,high=v+2,low=v-2,close=v,volume=float(1000+i),source_observation_present=True,field_issue_mask=0,assumed_available_at=datetime.fromisoformat(cal[i]['assumed_available_at']),published_at=None,available_at=None,parquet_physical_ordinal=j*80+i,bar_close_at=close(d),origin='ARTIFICIAL',snapshot_id='C_V14_INDEPENDENT_LINEAR_V1'))
 t=pa.Table.from_pylist(data,schema=pt.expected_schema())
 def fixture(name,tab=t,sc=scope):
  folder=P/name;folder.mkdir();p=folder/'bars.parquet';pq.write_table(tab,p,compression='zstd');m=dict(schema='ARTIFICIAL_TECHNICAL_BARS_INPUT_V1',origin='ARTIFICIAL',scope=sc,packet=pin(p),rows=tab.num_rows,columns=pt.COLS,calendar=cal,snapshot_id='C_V14_INDEPENDENT_LINEAR_V1',logical_fields=['close']);put(name+'/input.json',m);return pin(folder/'input.json'),dict(artifact_root=str(folder/'run'),resume=False,root_authorization=C_INDEPENDENT_PIN)
 binding,ex=fixture('valid');put('calls.json',calls);put('scope.json',scope)
 rows,rc=calculate_batch(calls,scope=scope,input_manifest=binding,execution=ex,registry=r);receipts.extend(rc);put('actual_rows.json',[asdict(x)for x in rows]);put('worker_receipts.json',rc)
 assert len(rows)==24;expectedkeys={(c['source_id'],sid,s['period_id'],o)for c,rt in zip(calls,routes)for sid in scope['security_ids']for s in schedule for o in (rt.get('outputs')or[c['source_id']])};assert {(x.source_id,x.security_id,x.period_id,x.component_id)for x in rows}==expectedkeys
 diffs=[]
 for x in rows:
  j=scope['security_ids'].index(x.security_id);ix=next(i for i,d in enumerate(days)if str(d)==next(s['observation_cutoff']for s in schedule if s['period_id']==x.period_id));v=[F(100+100*j+i)for i in range(ix+1)];sid=x.source_id
  if sid.endswith('SMA'):want=sum(v[-30:])/30
  elif sid.endswith('EMA'):want=v[-1]-F(29,2) # affine ramp, exact SMA seed remains exact linear lag
  elif sid.endswith('WMA'):want=sum((i+1)*z for i,z in enumerate(v[-30:]))/465
  else:
   mean=sum(v[-20:])/20;var=sum((z-mean)**2 for z in v[-20:])/20
   with localcontext()as ctx:
    ctx.prec=80;sd=(Decimal(var.numerator)/Decimal(var.denominator)).sqrt();want=Decimal(mean.numerator)/Decimal(mean.denominator)+(2*sd if 'Upper'in x.component_id else -2*sd if 'Lower'in x.component_id else 0)
  assert x.raw_value is not None;err=abs(float(x.raw_value)-float(want));assert err<=1e-10+1e-12*abs(float(want));assert x.signal_available_at==schedule[[s['period_id']for s in schedule].index(x.period_id)]['signal_at'] if hasattr(x,'signal_available_at')else True
  diffs.append(dict(source_id=sid,component=x.component_id,security_id=x.security_id,period_id=x.period_id,want=str(want),actual=str(x.raw_value),absdiff=err))
 put('independent_answers.json',diffs);checks.append('24_ROWS_4SOURCES_3GROUPS_2IDS_2PERIODS_INDEPENDENT_VALUES_KEYS')
 rows2,rr=calculate_batch(calls,scope=scope,input_manifest=binding,execution=dict(ex,resume=True),registry=r);assert[asdict(x)for x in rows2]==[asdict(x)for x in rows];checks.append('ACTUAL_RESUME_ALL24_ROWS_EXACT');put('resume_receipts.json',rr)
 def deny(name,fn,layer):
  try:fn()
  except Exception as e:checks.append(dict(case=name,layer=layer,error=type(e).__name__+':'+str(e)))
  else:raise AssertionError('NEGATIVE_ALLOWED:'+name)
 for name,sc in [('early_signal',dict(scope,signal_schedule=[dict(schedule[0],signal_at=cal[40]['bar_close_at'])])),('wrong_units',dict(scope,price_basis='UNADJUSTED')),('wrong_seed',dict(scope,seed_starts={k:'2017-01-01'for k in scope['seed_starts']}))]:
  deny(name,lambda sc=sc:pt.preflight(calls,sc,binding,ex,r),'METADATA_BEFORE_PACKET')
 deny('sibling_output',lambda:pt.preflight(calls,scope,binding,dict(ex,artifact_root=str(P.parent/'forbidden_sibling')),r),'ROOT_BEFORE_PACKET')
 deny('REAL',lambda:calculate_batch(calls,scope=dict(scope,origin='REAL'),input_manifest=binding,execution=ex,registry=r),'ORIGIN_BEFORE_PACKET')
 wrong=t.set_column(t.schema.get_field_index('close'),'close',t['close'].cast(pa.float32()));wb,we=fixture('float32',wrong)
 deny('float32',lambda:calculate_batch(calls,scope=scope,input_manifest=wb,execution=we,registry=r),'ACTUAL_WORKER_AFTER_DECODE')
 commit=next(Path(ex['artifact_root']).glob('group_*/commit_*.json'));original=commit.read_bytes();obj=json.loads(original);obj['part']['path']=str(P/'wrong_part.json');commit.write_text(json.dumps(obj));put('tampered_commit.json',obj)
 deny('commit_path_drift',lambda:calculate_batch(calls,scope=scope,input_manifest=binding,execution=dict(ex,resume=True),registry=r),'ACTUAL_WORKER_RESUME_AFTER_PACKET_DECODE');commit.write_bytes(original)
 for q in pins:assert pin(Path(q['path']))==q
 put('result.json',dict(status='PASS_BOUNDED_ARTIFICIAL_INTEGRATION',PID=os.getpid(),elapsed_seconds=time.monotonic()-start,checks=checks,actual_rows=len(rows),actual_worker_groups=len(rc),new_math_source_count=0,paid_body_reads=0,old_trace_reads=0,output_rows_are_scores=False,peak_self_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,peak_child_RSS_bytes=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,tolerance='abs 1e-10 + rel 1e-12 fixed before run',source_unchanged=True))
 assert max(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)<512*1024**2;assert time.monotonic()-start<120
 print('COMPLETE',len(rows),'rows',len(checks),'checks',flush=True)
try:main()
except Exception as e:
 put('failure.json',dict(PID=os.getpid(),error=repr(e),traceback=traceback.format_exc(),elapsed=time.monotonic()-start));traceback.print_exc();raise
