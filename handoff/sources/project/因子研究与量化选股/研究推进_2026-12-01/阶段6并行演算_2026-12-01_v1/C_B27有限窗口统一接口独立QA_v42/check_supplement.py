"""Small public boundary addendum; does not rerun full135."""
from pathlib import Path
import sys,json,importlib.util,hashlib,os,time,resource,traceback
from copy import deepcopy
from datetime import datetime
from dataclasses import asdict
from fixture import fixture,cell
H=Path(__file__).resolve().parent;B=H.parent/'B_有限窗口135统一接入_v27';checks=[];events=[];start=time.monotonic()
def audit(e,a):
 if e=='open' and isinstance(a[0],(str,bytes)):
  p=Path(os.fsdecode(a[0])).resolve()
  if p.is_relative_to(H.parent):events.append(dict(path=str(p),mode=str(a[1]),flags=a[2]))
sys.addaudithook(audit)
def check(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
s=importlib.util.spec_from_file_location('_C42_SUP_B27',B/'api.py');api=importlib.util.module_from_spec(s);s.loader.exec_module(api);R=api.Registry();header=dict(origin='ARTIFICIAL',input_frequency='daily',scoring_frequency='monthly_sampling_not_monthly_recompute');dto=fixture();sid='TALIB::SMA';req=R.request(sid)
def run(q,d):return api.calculate_supplied([q],lane='FINITE135',context_headers=header,load_payload=lambda:d)
def reject(n,f):
 try:f()
 except (ValueError,KeyError,TypeError) as e:checks.append(n);return dict(name=n,error=str(e))
 raise AssertionError('NOT_REJECTED:'+n)
try:
 # Source version encoding follows FeatureRow normalization, including dictionaries.
 rows=json.loads((H/'feature_rows.json').read_text());clock=[]
 for r in rows:
  q=R.data['records'][r['source_id']]['component_request'];v=q['source_version'];expected=v if isinstance(v,str) else json.dumps(v,sort_keys=True,separators=(',',':'))
  check('sourceversion:'+r['source_id']+r['security_id']+r['period_id']+r['component_id'],r['original_definition_version']==expected)
  check('clock:'+r['source_id']+r['security_id']+r['period_id']+r['component_id'],datetime.fromisoformat(r['latest_input_available_at'].replace('Z','+00:00'))<=datetime.fromisoformat(r['signal_available_at'].replace('Z','+00:00')))
 # Evidence of aliasing / actual rejection layer without numeric execution.
 q=R.request(sid);q['component_request']['parameters']['C42_probe']=1
 check('same_registry_nested_request_mutated','C42_probe' in R.request(sid)['component_request']['parameters']);count=[]
 rej=reject('fresh_calculator_registry_rejects_tampered_request_before_load',lambda:api.calculate_supplied([q],lane='FINITE135',context_headers=header,load_payload=lambda:count.append(1)))
 check('tamper_zero_payload_loader',count==[])
 # Fresh object for valid calls, separate from deliberately mutated Registry.
 req=api.Registry().request(sid)
 d=deepcopy(dto);cell(d,d['ids'][0],719,'open')['state']='UNKNOWN';rr,_=run(req,d)
 check('SMA_unneeded_open_unknown_does_not_hold',all(x.value_status=='FINITE' for x in rr))
 d=deepcopy(dto);d['rows'][719]['observed']=False;rr,_=run(req,d)
 target=next(x for x in rr if x.security_id==d['ids'][0] and x.period_id==d['schedules'][-1]['period_id']);check('unobserved_bar_not_compressed',target.raw_value is None and target.value_status=='SOURCE_NULL')
 put('supplement_result.json',dict(status='PASS',PID=os.getpid(),exit_code=0,checks=checks,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,tamper_rejection=rej,old_private_body_reads=0))
 put('supplement_open_audit.json',events);print('PASS',os.getpid(),len(checks),flush=True)
except BaseException:
 put('supplement_failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc(),checks_completed=checks));put('supplement_open_audit_failure.json',events);raise
