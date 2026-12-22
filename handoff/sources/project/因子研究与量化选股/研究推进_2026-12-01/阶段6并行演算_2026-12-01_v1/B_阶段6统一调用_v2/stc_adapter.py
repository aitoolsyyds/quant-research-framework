"""Only root-accepted rational-unity STC. Uncertified ranges never yield a feature."""
from pathlib import Path
from datetime import datetime
from fractions import Fraction as F
import json,hashlib,math

def endpoint(z):
 if z['state']!='CERTIFIED':return None,'HOLD_UNCERTIFIED_RANGE',dict(certificate_status=z['state'],failed_output_ordinal=z.get('failed_output_ordinal'),unresolved_range=z.get('unresolved_range'))
 box=z['outputs'][-1]
 if box.bits!=256:raise ValueError('EXACT_ACCEPTED_256BIT_PROFILE_REQUIRED')
 lo,hi=box.fractions()
 if lo>hi:raise ValueError('INVALID_ENCLOSURE')
 mid=(lo+hi)/2;value=float(mid);error=max(abs(F(value)-lo),abs(F(value)-hi));tol=F(1,10**12)+F(1,10**10)*abs(mid)
 if not math.isfinite(value)or error>tol:return None,'HOLD_ENCLOSURE_FLOAT_EXPORT_BOUND',dict(certificate_status='FLOAT_EXPORT_BOUND_NOT_PROVED',enclosure=box.record(),max_abs_error_bound=str(error))
 proof=dict(certificate_status='CERTIFIED_RATIONAL_TARGET',enclosure=box.record(),max_abs_error_bound=str(error),original_tolerance_bound=str(tol),first_range_branches=z['first_branches'],second_range_certificates=z['certificates'],history_outputs=len(z['outputs']))
 return value,'CERTIFIED_RATIONAL_TARGET',proof

def calculate(g,c,routes,*,module,read_parquet,row,checked,NUM,PROOFS):
 k=module('_accepted_STC_rational_unity',checked(g['operator']));gate=module('_existing_STC_input_guard',NUM/'A_复合时序与Hilbert组件_v5/input_checks.py');rows=read_parquet(c['input'],columns=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']).to_pylist();assert len(rows)==17367;out=[];score=datetime.fromisoformat(c['score_at'])
 for pid in c['fixed_IDs']:
  seq=sorted([x for x in rows if x['native_security_id']==pid],key=lambda x:x['session_date'])
  for rt in routes:
   start=next(v['start']for v in c['state_starts']if v['version']==rt['execution_version']);w=[x for x in seq if str(x['session_date'])[:10]>=start];state=gate.status(c['source'],w,score);value=None;proof=dict(certificate_status='NOT_RUN_INPUT_HOLD',input_status=state)
   if state=='VALID':
    z=k.certified([x['close']for x in w],**c['parameters'],bits=256);value,state,proof=endpoint(z);assert z['lookback']==67
   full=dict(source_id=rt['_sid'],security_id='SHARADAR:'+str(pid),period_id='202012',route_id=rt['route_id'],execution_version=rt['execution_version'],project_version=c['project_version'],**proof);PROOFS.append(full)
   at=max((x['assumed_available_at']for x in w if x['assumed_available_at']is not None),default=None)
   out.append(row(rt,dict(version=c['project_version'],endpoint=c['endpoint'],score_at=c['score_at']),'SHARADAR:'+str(pid),value,state,('CERTIFICATE_STATUS='+proof['certificate_status'],),at,unit='dimensionless STC rational-unity oscillator; exact256bit enclosure and float-export bound in receipt.proofs'))
 return out
