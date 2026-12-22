"""One CLI, public generated values, existing family implementations through calculate_real."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from copy import deepcopy
import os,sys,json,math,traceback,argparse,time,resource
sys.dont_write_bytecode=True
from support import BASE,H,module,digest,catalog,READS
import dispatcher as api
from family_adapters import InMemoryContextFactory
T='ARTIFICIAL_SYNTHETIC';SIGNAL='2021-01-04T21:00:00+00:00';clock=datetime.fromisoformat(SIGNAL)
def close(d):return datetime.combine(d,datetime.min.time(),timezone.utc)+timedelta(hours=21)
def weekdays(a,b):
 out=[]
 while a<=b:
  if a.weekday()<5:out.append(a)
  a+=timedelta(days=1)
 return out

def grid(ids):
 days=weekdays(date(2018,1,2),date(2021,1,4));rows=[]
 for j,pid in enumerate(ids):
  for i,d in enumerate(days[:-1]):
   v=float(100+i*.07+j*3+(i%17)**2/100);r=dict(origin='REAL',native_security_id=pid,security_id='SHARADAR:'+str(pid),session_date=datetime.combine(d,datetime.min.time()),calendar_bar_close_at=close(d),calendar_assumed_available_at=close(days[i+1]),source_snapshot_id='SYNTHETIC_PUBLIC_VALUES_NOT_REAL_PRICE_INPUT',source_file_id='SYNTHETIC',source_observation_present=True,native_key_state='EXACT_SNAPSHOT_JOIN',field_issue_mask=0,published_at=None,available_at=None,assumed_available_at=close(days[i+1]),parquet_physical_ordinal=j*10000+i,source_row_group=0,source_row_offset=i,open=v+.1,high=v+1,low=v-1,close=v,volume=float(1000+3*i+11*j),closeadj=v,closeunadj=v)
   for f in ['open','high','low','close','volume','closeadj','closeunadj']:r[f+'_purpose_quality_ready']=True
   rows.append(r)
 return rows

def price_fixture():
 bid='PRICE265';ids=catalog()['real_scope_bindings'][bid]['output_ids'];pids=[int(p.split(':')[1])for p in ids];payload=dict(data_origin=T,rows=grid(pids))
 def build(p):
  m=module('_D46_PUBLIC_PRICE',BASE/'C_REAL价格265共享接入_v44/bridge.py');rt=m.Runtime();ctx=rt.context(deepcopy(p['rows']),test_only=True)
  return dict(module=m,runtime=rt,context=ctx,_d46_prepared_payload=p)
 return ids,payload,build,['TALIB::SMA','TALIB::EMA','TALIB::CDLHAMMER']

def month_fixture():
 bid='MONTH56';ids=catalog()['real_scope_bindings'][bid]['output_ids'];payload=dict(data_origin=T,rows=grid([int(p.split(':')[1])for p in ids]))
 def build(p):
  m=module('_D46_PUBLIC_MONTH',BASE/'C_REAL月窗与市场56共享接入_v45/bridge.py');rt=m.Engine().prepare(deepcopy(p['rows']),[],test_only=True);return dict(module=m,runtime=rt,_d46_prepared_payload=p)
 return ids,payload,build,['OSAP:2026.10:Mom12m','OSAP:2026.10:High52','OSAP:2026.10:Price']

def age_fixture():
 ids=['SHARADAR:'+str(990100+j)for j in range(6)];rows=[]
 for j,sid in enumerate(ids):
  for lag in range(5,-1,-1):
   n=2020*12+11-lag;y,mo=divmod(n,12);ready=date(y+int(mo==11),1 if mo==11 else mo+2,1)
   while ready.weekday()>4:ready+=timedelta(days=1)
   rows.append(dict(permaticker=int(sid[9:]),month=f'{y:04d}-{mo+1:02d}',vendor_observed_month_count=24+j*12-lag,vendor_history_origin=date(2010,1,31),vendor_left_censored=False,assumed_available_at=close(ready),last_observed_closeunadj=10.+j,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=.01+j*.002,monthly_return_status=0,endpoint_field_issue_mask=0,endpoint_source_row_id=j*100+lag,v16_locator='SYNTHETIC:'+sid+':'+str(lag)))
 payload=dict(data_origin=T,rows=rows,targets=[int(s[9:])for s in ids])
 def build(p):
  m=module('_D46_PUBLIC_AGE',BASE/'A_REAL月龄FAMBeta三项接入_v46/real_context.py');return dict(module=m,rows=deepcopy(p['rows']),targets=p['targets'][:],month='2020-12',clock=clock,qualification_locator='SYNTHETIC_COMPLETE6_RANK_POOL',_d46_prepared_payload=p)
 return ids,payload,build,['OSAP:2026.10:FirmAge','OSAP:2026.10:FirmAgeMom']

BUILDERS={'PRICE265':price_fixture,'MONTH56':month_fixture,'AGEFAM2':age_fixture}
if __name__=='__main__':sys.modules['public_smoke']=sys.modules[__name__]
from more_public_fixtures import reference_fixture,financial_fixture,dynamic_fixture,history_fixture,beta_fixture
BUILDERS.update(REFERENCE5=reference_fixture,FISCAL162=financial_fixture,DYNAMIC34=dynamic_fixture,HISTORY2=history_fixture,BETA1=beta_fixture)
def run(bid):
 ids,payload,builder,sids=BUILDERS[bid]();hh=api.header(bid,ids,origin=T,input_hash=digest(payload),reference_manifest='SYNTHETIC_DECLARED_COMPLETE_'+bid);manifest=api.scope({bid:hh});factory=InMemoryContextFactory({bid:hh},{bid:builder},{bid:payload});requests=[api.request(s,manifest)for s in sids];rows,receipt=api.calculate_real(requests,factory,manifest)
 finite=[r for r in rows if r['state']=='FINITE'];assert finite,'NO_FINITE_PUBLIC_PATH:'+bid
 assert not any(x.get('state')=='HELD_COMPONENT_ERROR'for x in receipt['preflight']),receipt
 assert len(rows)==sum(len(q['security_ids'])*len(q['components'])for q in requests)
 assert all(r['origin']=='ARTIFICIAL'and r['synthetic']for r in rows)
 if bid=='PRICE265':
  assert all(r['state']=='FINITE'for r in rows),'PUBLIC_SELECTED_NATIVE_PATH_NOT_FINITE'
  sma=next(r for r in rows if r['source_id']=='TALIB::SMA');src=[r['close']for r in payload['rows']if r['security_id']==sma['security_id']];period=next(q['parameters']['optInTimePeriod']for q in requests if q['source_id']=='TALIB::SMA');assert abs(sma['raw_value']-sum(src[-period:])/period)<1e-10
  assert all(type(r['raw_value'])is int for r in rows if r['source_id']=='TALIB::CDLHAMMER'and r['state']=='FINITE')
 if bid=='AGEFAM2':assert next(r for r in rows if r['source_id'].endswith(':FirmAge'))['raw_value']==24
 return dict(status='PASS_ACTUAL_PUBLIC_COMPONENT_PATH',batch=bid,source_calls=sids,rows=rows,receipt=receipt,prepare_calls=factory.prepare_counts,finite_rows=len(finite))
if __name__=='__main__':
 ap=argparse.ArgumentParser();ap.add_argument('--families',nargs='+',default=list(BUILDERS));args=ap.parse_args();started=time.monotonic();summary=[]
 for bid in args.families:
  try:
   z=run(bid);(H/('public_'+bid+'.json')).write_text(json.dumps(z,ensure_ascii=False,indent=2,default=str)+'\n');print('PUBLIC_ACTUAL_PASS',bid,z['finite_rows'],flush=True);summary.append(dict(batch=bid,status=z['status'],finite=z['finite_rows']))
  except Exception as e:
   z=dict(status='FAILED_RETAINED_NOT_COMPLETE',batch=bid,error=repr(e),traceback=traceback.format_exc());(H/('public_'+bid+'_failure.json')).write_text(json.dumps(z,ensure_ascii=False,indent=2)+'\n');print('PUBLIC_ACTUAL_FAIL',bid,repr(e),flush=True);summary.append(z)
  (H/'public_stage_result.json').write_text(json.dumps(dict(PID=os.getpid(),stages=summary,seconds=time.monotonic()-started,RSS=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,public_metadata_reads=READS,REAL_body_reads=0),ensure_ascii=False,indent=2)+'\n')
 if any(z['status']!='PASS_ACTUAL_PUBLIC_COMPONENT_PATH'for z in summary):sys.exit(1)
