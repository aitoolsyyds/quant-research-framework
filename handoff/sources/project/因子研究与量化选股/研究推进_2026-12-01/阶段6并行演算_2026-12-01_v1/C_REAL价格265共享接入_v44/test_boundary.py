"""Synthetic values exercising REAL schema only; NOT REAL market results."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from copy import deepcopy
import json,os
import bridge
H=Path(__file__).resolve().parent;rt=bridge.Runtime();checks=[]
def ck(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
cal=[];d=date(2018,1,2)
while d<=date(2020,12,31):
 if d.weekday()<5:cal.append(d)
 d+=timedelta(days=1)
records=[]
for pid in bridge.PLAN['ids']:
 for i,d in enumerate(cal):
  close=datetime.combine(d,datetime.min.time(),timezone.utc)+timedelta(hours=21);nextd=cal[i+1] if i+1<len(cal) else date(2021,1,4);ready=datetime.combine(nextd,datetime.min.time(),timezone.utc)+timedelta(hours=21);v=100.+i/2
  r=dict(origin='REAL',native_security_id=pid,security_id='SHARADAR:'+str(pid),session_date=datetime.combine(d,datetime.min.time()),calendar_bar_close_at=close,calendar_assumed_available_at=ready,source_observation_present=True,source_snapshot_id='ARTIFICIAL_BOUNDARY_FIXTURE_NOT_MARKET_DATA',field_issue_mask=0,assumed_available_at=ready,published_at=None,available_at=None,native_key_state='EXACT_SNAPSHOT_JOIN')
  for f in bridge.FIELDS:r[f]=1000.+i if f=='volume' else v+1 if f=='high' else v-1 if f=='low' else v;r[f+'_purpose_quality_ready']=True
  records.append(r)
ctx=rt.context(records,test_only=True)
for sid in ['TALIB::SMA','TALIB::MOM','TALIB::CDLDOJI','TALIB::RSI']:
 z=rt.execute(sid,ctx);ck('three_keys_'+sid,len(z)==3);ck('REAL_typed_but_test_only_'+sid,all(r['origin']=='REAL' and r['test_only'] and r['source_snapshot_ids']==['ARTIFICIAL_BOUNDARY_FIXTURE_NOT_MARKET_DATA'] for r in z));ck('native_not_renamed_'+sid,{r['native_security_id'] for r in z}==set(bridge.PLAN['ids']))
 if sid=='TALIB::SMA':ck('literal_SMA',all(r['status']=='FINITE' and r['raw']==sum(100.+i/2 for i in range(len(cal)-30,len(cal)))/30 for r in z))
 if sid=='TALIB::MOM':ck('literal_MOM',all(r['status']=='FINITE' and r['raw']==5. for r in z))
 if sid=='TALIB::RSI':ck('literal_RSI_monotonic',all(r['status']=='FINITE' and r['raw']==100. and r['seed_identity']['seed_date']=='2018-01-02' for r in z))
 if sid=='TALIB::CDLDOJI':ck('declared_candle_integer',all(r['scalar_kind']=='integer' for r in z))
for name,modify,w in [('missing',lambda r:r.update(source_observation_present=False),'SOURCE_NULL'),('quality',lambda r:r.update(close_purpose_quality_ready=False,field_issue_mask=776),'SOURCE_NULL'),('unknownidentity',lambda r:r.update(native_key_state='UNKNOWN'),'HELD'),('future',lambda r:r.update(assumed_available_at=datetime(2099,1,1,tzinfo=timezone.utc)),'HELD')]:
 rr=deepcopy(records);modify(rr[len(cal)-1]);z=rt.execute('TALIB::SMA',rt.context(rr,test_only=True));ck(name+'_local',z[0]['status']==w and z[0]['raw'] is None and all(r['status']=='FINITE' for r in z[1:]))
rr=deepcopy(records);rr[0]['origin']='ARTIFICIAL'
try:rt.context(rr,test_only=True)
except ValueError:checks.append('relabel_rejected')
else:raise AssertionError('relabel_rejected')
(H/'boundary_test_result.json').write_text(json.dumps(dict(status='PASS_ARTIFICIAL_VALUES_REAL_SCHEMA_BOUNDARY_ONLY',PID=os.getpid(),checks=checks,actual_market_payload_opens=0,not_real_numeric_acceptance=True),indent=2)+'\n');print('BOUNDARY_PASS',os.getpid(),len(checks),flush=True)
