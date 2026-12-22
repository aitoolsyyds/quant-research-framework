"""STC recurrence reused unchanged; endpoint export delegates to root-accepted A_v22."""
from pathlib import Path
from datetime import datetime
import json,importlib.util,sys,functools
from api import H,checked
ENGINEERING_VERSION='STC_EXPORT256_REFERENCE_RELATIVE_ENDPOINT_PATCH_V22'
def _load(name,path):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
@functools.lru_cache(maxsize=1)
def public_bindings():
 b=json.loads((H/'stc_export_bindings.json').read_text())
 if b['engineering_version']!=ENGINEERING_VERSION:raise ValueError('STC_EXPORT_ENGINEERING_VERSION')
 for key in ['core','wrapper','root_receipt']:checked(b[key])
 core=_load('_exact_A22_endpoint_relative',b['core']['path']);prior=sys.modules.get('interval_export')
 try:sys.modules['interval_export']=core;wrapper=_load('_exact_A22_STC_export_wrapper',b['wrapper']['path'])
 finally:
  if prior is None:sys.modules.pop('interval_export',None)
  else:sys.modules['interval_export']=prior
 if wrapper.ENGINEERING_VERSION!=ENGINEERING_VERSION:raise ValueError('STC_EXPORT_WRAPPER_VERSION')
 return wrapper,b
def endpoint(z):
 wrapper,b=public_bindings();value,state,proof=wrapper.endpoint(z);proof=dict(proof,execution_component_binding=b);return value,state,proof

def calculate(g,c,routes,*,module,read_parquet,row,checked,NUM,PROOFS):
 k=module('_accepted_STC_rational_unity',checked(g['operator']));gate=module('_existing_STC_input_guard',NUM/'A_复合时序与Hilbert组件_v5/input_checks.py');rows=read_parquet(c['input'],columns=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']).to_pylist();assert len(rows)==17367;out=[];score=datetime.fromisoformat(c['score_at'])
 for pid in c['fixed_IDs']:
  seq=sorted([x for x in rows if x['native_security_id']==pid],key=lambda x:x['session_date'])
  for rt in routes:
   assert rt['execution_export_version']==ENGINEERING_VERSION;start=next(v['start']for v in c['state_starts']if v['version']==rt['execution_version']);w=[x for x in seq if str(x['session_date'])[:10]>=start];state=gate.status(c['source'],w,score);value=None;proof=dict(certificate_status='NOT_RUN_INPUT_HOLD',input_status=state)
   if state=='VALID':
    z=k.certified([x['close']for x in w],**c['parameters'],bits=256);value,state,proof=endpoint(z);assert z['lookback']==67
   full=dict(source_id=rt['_sid'],security_id='SHARADAR:'+str(pid),period_id='202012',route_id=rt['route_id'],execution_version=rt['execution_version'],project_version=c['project_version'],**proof);PROOFS.append(full)
   at=max((x['assumed_available_at']for x in w if x['assumed_available_at']is not None),default=None)
   out.append(row(rt,dict(version=c['project_version']+':'+ENGINEERING_VERSION,endpoint=c['endpoint'],score_at=c['score_at']),'SHARADAR:'+str(pid),value,state,('CERTIFICATE_STATUS='+proof['certificate_status'],),at,unit='dimensionless STC rational-unity oscillator; exact256bit enclosure and float-export bound in receipt.proofs'))
 return out
