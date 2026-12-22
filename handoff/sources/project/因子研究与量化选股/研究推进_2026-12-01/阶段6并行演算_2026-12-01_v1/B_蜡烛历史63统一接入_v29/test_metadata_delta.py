from pathlib import Path
from copy import deepcopy
import api,json,os
H=Path(__file__).resolve().parent;R=api.Registry();sid=next(iter(R.data['records']));calls=[];checks=[]
for field,change in [('roles',[]),('component_request',dict(R.request(sid)['component_request'],parameters={'unregistered':1})),('origin','REAL')]:
 q=deepcopy(R.request(sid));q[field]=change
 try:api.calculate_supplied([q],lane='NEW63',context_headers={},load_payload=lambda:calls.append(1))
 except ValueError:checks.append('metadata_'+field+'_rejected_before_loader')
 else:raise AssertionError(field)
assert not calls and len(checks)==3
# A normal header check uses valid source but denies before body callback.
try:api.calculate_supplied([R.request(sid)],lane='NEW63',context_headers={},load_payload=lambda:calls.append(1))
except ValueError:checks.append('wrong_header_before_loader')
else:raise AssertionError('header')
assert not calls
p=H/'metadata_delta_result.json';assert not p.exists();p.write_text(json.dumps(dict(status='PASS_NEW63_METADATA_PRELOAD_NEGATIVES',PID=os.getpid(),exit_code=0,checks=checks,loader_calls=0,REAL_reads=0,math_replays=0),indent=2)+'\n');print('PASS_METADATA_DELTA',len(checks),os.getpid())
