from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from copy import deepcopy
from fractions import Fraction as F
import math,json,os
import bridge
H=Path(__file__).resolve().parent;rows=[];cal=[];d=date(2018,1,2)
while d<=date(2020,12,31):
 if d.weekday()<5:cal.append(d)
 d+=timedelta(days=1)
for pid in bridge.PLAN['ids']:
 for i,d in enumerate(cal):
  rd=cal[i+1] if i+1<len(cal) else date(2021,1,4);at=datetime.combine(rd,datetime.min.time(),timezone.utc)+timedelta(hours=21);v=100.+i/4
  rows.append(dict(origin='REAL',source_snapshot_id='SYNTHETIC_BOUNDARY_TEST_NOT_MARKET_DATA',source_observation_present=True,native_security_id=pid,security_id='SHARADAR:'+str(pid),session_date=d,published_at=None,available_at=None,assumed_available_at=at,calendar_assumed_available_at=at,field_issue_mask=0,native_key_state='EXACT_SNAPSHOT_JOIN',open=v,high=v+2,low=v-2,close=v,closeadj=v,closeunadj=v*2,volume=1000.+i,**{f+'_purpose_quality_ready':True for f in bridge.PLAN['masks']}))
e=bridge.Engine().prepare(rows,[],test_only=True);pid=bridge.PLAN['ids'][0];sid='SHARADAR:'+str(pid);checks=[]
def ck(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
z=e.calculate('OSAP:2026.10:High52',pid);ck('High52_monotonic_literal',z['raw']==1. and z['test_only'])
z=e.calculate('OSAP:2026.10:Mom6m',pid);a=e.rowlookup[sid,e.ends['2020-11']]['closeadj'];b=e.rowlookup[sid,e.ends['2020-06']]['closeadj'];ck('Mom6m_fraction_endpoint',abs(z['raw']-float(F(a)/F(b)-1))<1e-12)
z=e.calculate('JKP153:prc',pid);ck('nominal_not_adjusted',z['raw']==rows[len(cal)-1]['closeunadj'])
z=e.calculate('OSAP:2026.10:Price',pid);ck('Price_log_nominal',z['raw']==math.log(rows[len(cal)-1]['closeunadj']))
rr=deepcopy(rows);r=rr[len(cal)-1];r['close']=None;r['close_purpose_quality_ready']=False;r['field_issue_mask']=8;e2=bridge.Engine().prepare(rr,[],test_only=True);z=e2.calculate('OSAP:2026.10:High52',pid);ck('High52_known_Arrow_NULL_skip_not_allmonth_hold',z['status']=='FINITE' and z['raw']==1.)
rr=deepcopy(rows);rr[len(cal)-1]['field_issue_mask']=776;rr[len(cal)-1]['close_purpose_quality_ready']=False;z=bridge.Engine().prepare(rr,[],test_only=True).calculate('OSAP:2026.10:High52',pid);ck('High52_bad_quality_not_sourceNULL',z['status']=='HELD' and z['raw'] is None)
rr=deepcopy(rows);k=next(i for i,r in enumerate(rr) if r['security_id']==sid and str(r['session_date'])==e.ends['2020-11']);rr[k]['source_observation_present']=False;z=bridge.Engine().prepare(rr,[],test_only=True).calculate('OSAP:2026.10:Mom6m',pid);ck('missing_month_not_fill0_or_lastobserved_fallback',z['status']=='HELD')
rr=deepcopy(rows);rr[-1]['origin']='ARTIFICIAL'
try:bridge.Engine().prepare(rr,[],test_only=True)
except ValueError:checks.append('origin_relabel_rejected')
else:raise AssertionError('origin_relabel_rejected')
try:e.calculate('OSAP:2026.10:Mom6m',bridge.PLAN['long_id'])
except ValueError:checks.append('ALXN_scope_not_extended_to_non_long11')
else:raise AssertionError('ALXN_scope')
(H/'boundary_result.json').write_text(json.dumps(dict(status='PASS_SYNTHETIC_ONLY_REAL_SCHEMA_BOUNDARY',PID=os.getpid(),checks=checks,real_packet_opens=0,values_are_not_market_observations=True),indent=2)+'\n');print('BOUNDARY_PASS',os.getpid(),len(checks),flush=True)
