"""New synthetic values/public dictionaries exercising REAL schema, no source body."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
import os,json,copy
import bridge
H=Path(__file__).resolve().parent;days=[];d=date(2019,12,31)
while d<=date(2021,1,4):
 if d.weekday()<5:days.append(d)
 d+=timedelta(days=1)
close=lambda d:datetime.combine(d,datetime.min.time(),timezone.utc)+timedelta(hours=21)
sessions=[(d,close(d)) for d in days];price=[]
for pid in bridge.PLAN['ids']:
 v=100.
 for i,d in enumerate(days):
  if i:v*=1+(i%9-4)/1024
  at=close(days[i+1] if i+1<len(days) else d+timedelta(days=1));price.append(dict(origin='REAL',native_security_id=pid,security_id='SHARADAR:'+str(pid),session_date=d,calendar_bar_close_at=close(d),calendar_assumed_available_at=at,source_snapshot_id='SYNTHETIC_SCHEMA_TEST_NOT_REAL_DATA',source_observation_present=True,native_key_state='EXACT_SNAPSHOT_JOIN',field_issue_mask=0,published_at=None,available_at=None,assumed_available_at=at,closeadj=v,close=80.+i%31,volume=1000.+i*3,closeadj_purpose_quality_ready=True,close_purpose_quality_ready=True,volume_purpose_quality_ready=True))
def parsed(frequency):
 keys=[d.strftime('%Y%m%d') for d in days] if frequency=='daily' else sorted({d.strftime('%Y%m') for d in days})
 return dict(source_family='FF3',frequency=frequency,columns=['Mkt-RF','SMB','HML','RF'],member='SYNTHETIC.csv',rows={k:dict(values={'Mkt-RF':Decimal('.01'),'SMB':Decimal('.02'),'HML':Decimal('.03'),'RF':Decimal('.001')},raw={'Mkt-RF':'1','SMB':'2','HML':'3','RF':'0.1'},source_line=i+5) for i,k in enumerate(keys)})
ff=parsed('daily');mo=parsed('monthly');r=bridge.Runtime().prepare(price,ff,mo,sessions,test_only=True);checks=[]
def ck(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
for sid in bridge.PLAN['source_ids']:
 z=r.calculate(sid);ck('three_testonly_keys:'+sid,len(z['rows'])==3 and all(v['origin']=='REAL' and v['test_only'] and v['market_role'].startswith('FF3_BOOL') for v in z['rows']))
 ck('time_diagnostics_not_publication:'+sid,all(v['economic_dependency_end'] is not None and v['research_use_not_before'] is not None and v['actual_historical_available_at'] is None for v in z['rows']))
r.ctx.reset(r.ctx.scores[0]);r.ctx.month_ready={'202012':bridge.clock('2021-01-01T21:00:00+00:00')};ck('monthly_RF_exact_div100_div21',r.ctx.rf_daily_proxy('2020-12-15')==.1/100/21)
try:r.calculate(bridge.PLAN['source_ids'][0],purpose='live')
except ValueError:checks.append('live_purpose_rejected')
else:raise AssertionError('live')
x=copy.deepcopy(mo);x['frequency']='daily'
try:bridge.Runtime().prepare(price,ff,x,sessions,test_only=True)
except ValueError:checks.append('daily_RF_cannot_substitute_monthly')
else:raise AssertionError('frequency')
x=copy.deepcopy(ff);x['source_family']='FF5'
try:bridge.Runtime().prepare(price,x,mo,sessions,test_only=True)
except ValueError:checks.append('wrong_family_rejected')
else:raise AssertionError('family')
r2=bridge.Runtime().prepare(price,ff,mo,sessions,test_only=True);r2.ctx.rf.pop('202012');z=r2.calculate('JKP153:rmax1_21d');ck('missingRF_HELD_not_zero',all(v['status']=='HELD' and v['raw'] is None for v in z['rows']))
r3=bridge.Runtime().prepare(price,ff,mo,sessions,test_only=True);r3.ctx.scores[0]['score_at']='2020-12-15T21:00:00+00:00';z=r3.calculate('JKP153:rmax1_21d');ck('uncompleted_month_HELD',all(v['status']=='HELD' and v['raw'] is None for v in z['rows']))
(H/'boundary_result.json').write_text(json.dumps(dict(status='PASS_SYNTHETIC_REAL_SCHEMA_ONLY',PID=os.getpid(),checks=checks,source_body_opens=0,AST_boundary_only=r.ast_changes),ensure_ascii=False,indent=2)+'\n');print('BOUNDARY_PASS',os.getpid(),len(checks),flush=True)
