from pathlib import Path
from unittest.mock import patch
import copy,json,hashlib,os
from api import H,Registry,calculate_batch
from new8_dispatch import preflight,month_clock
T=H/'controller_independent_v2/time_negative';T.mkdir(parents=True,exist_ok=True);BASE=H/'tests/new8_timebound_release';r=Registry();checks=[]
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,separators=(',',':'),default=str)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def fixture(group,name,scope_change=None,ctx_change=None):
 src=BASE/group;m=json.loads((src/'manifest.json').read_text());calls=json.loads((src/'calls.json').read_text());ctx=json.loads(Path(m['packet']['path']).read_text());d=T/name;d.mkdir(exist_ok=True)
 if scope_change:scope_change(m['scope'])
 if ctx_change:ctx_change(ctx)
 p=d/'packet.json';put(p,ctx);m['packet']=pin(p);mp=d/'manifest.json';put(mp,m);return calls,m['scope'],pin(mp),dict(artifact_root=str(d/'run'),resume=False),p
HT='HT_MAMA_SHARED_FULL_STATE_V19';D24='D24_SHARED_NATIVE_COHORT_INDEX';D26='D26_SHARED_MONTHLY_TARGET_CONTEXT'
def meta_reject(name,period=None,signal=None):
 def change(s):
  if period:s['period_id']=period
  if signal:s['signal_at']=signal
 cc,sc,mp,ex,p=fixture(D24,name,change);opened=[];original=Path.read_bytes
 def trap(q):
  if q.resolve()==p.resolve():opened.append(str(q));raise AssertionError('PACKET_OPEN')
  return original(q)
 with patch.object(Path,'read_bytes',trap):
  try:preflight(cc,sc,mp,ex,r)
  except ValueError as e:message=str(e)
  else:raise AssertionError(name)
 assert not opened;checks.append(dict(name=name,phase='METADATA_BEFORE_PACKET',packet_opens=0,error=message))
meta_reject('invalid202013',period='202013');meta_reject('invalid000000',period='000000');meta_reject('fixed_D24_wrong_period',period='201912',signal='2020-01-02T21:00:00+00:00');meta_reject('fixed_D24_wrong_signal',signal='2021-01-05T21:00:00+00:00')
def decoded_reject(group,name,change,expected,scope_change=None):
 cc,sc,mp,ex,p=fixture(group,name,scope_change,change)
 try:calculate_batch(cc,scope=sc,input_manifest=mp,execution=ex,registry=r)
 except RuntimeError as e:message=str(e)
 else:raise AssertionError(name)
 assert expected in message and'ARTIFICIAL_PACKET_SHA_DECODE_COMPLETED'in message,(name,message)
 checks.append(dict(name=name,phase='AFTER_SINGLE_BUFFER_PACKET_DECODE_BEFORE_COMPONENT_MATH',worker_exit=1,decode_marker_observed=True,error=message))
decoded_reject(D26,'D26_wrong_context_month',lambda c:c.update(month='2020-11'),'MONTHLY_PERIOD_CONTEXT_MATCH')
decoded_reject(D26,'D26_future_input',lambda c:c['rows'][-1].update(assumed_available_at='2022-01-01T21:00:00+00:00'),'MONTHLY_INPUT_MODEL_CLOCK_MISMATCH_OR_FUTURE')
decoded_reject(D24,'D24_future_model_clock',lambda c:c['clock_by_month'].update({str(2020*12+5):'2022-01-03T21:00:00+00:00'}),'D24_HISTORICAL_MODEL_CLOCK_MISMATCH_OR_FUTURE')
decoded_reject(HT,'HT_future_input',lambda c:c['assumed_available_at'].__setitem__(-1,'2022-01-03T21:00:00+00:00'),'HT_INPUT_MODEL_CLOCK_MISMATCH')
decoded_reject(HT,'HT_wrong_seed',lambda c:c.update(seed_start='1997-12-31'),'HT_REGISTERED_CALL_SEED_MISMATCH')
def wrong_HT_scope(s):s.update(period_id='201805',signal_at='2018-06-01T21:00:00+00:00')
decoded_reject(HT,'HT_wrong_endpoint_period',lambda c:None,'DECLARED_ARTIFICIAL_CALENDAR_ENDPOINT',wrong_HT_scope)
(T/'result.json').write_text(json.dumps(dict(status='PASS_NEW8_TEMPORAL_NEGATIVES',PID=os.getpid(),checks=checks,paid_body_reads=0,notes='metadata rejects0packet; decoded rejects actualchildexit1 with source decode marker; no component numeric output'),ensure_ascii=False,indent=2)+'\n');print('PASS_TEMPORAL',len(checks))
