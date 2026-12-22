from pathlib import Path
import json,os
from api import H,Registry
r=Registry();records=r.data['records'];pending=[];held=[];fixed=[]
for sid,rec in records.items():
 if rec.get('execution_state')=='NEW_MATH_ACCEPTED_ADAPTER_PENDING':
  try:r.call(sid)
  except NotImplementedError:pending.append(sid)
  else:raise AssertionError(sid)
 elif not rec['accepted_case']:
  try:r.call(sid,source_version=rec['source_version'],project_version='UNAPPROVED',input_basis='UNAPPROVED',parameters={})
  except ValueError as e:assert str(e)=='HELD_SOURCE_NOT_NUMERIC_ACCEPTED';held.append(sid)
  else:raise AssertionError(sid)
 else:
  assert rec['routes'];fixed.append(sid)
assert len(pending)==8 and len(held)==7 and len(fixed)==518 and len(records)==533
result=dict(status='PASS_EXACT533_V52_ROUTE_STATES_NOT_NUMERIC_REPLAY',PID=os.getpid(),math_accepted=526,held_no_math=held,math_accepted_adapter_pending=pending,fixed_callable_metadata_sources=len(fixed),real_factor_body_reads=0)
(H/'registry_scope_checks.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS533',len(fixed),len(pending),len(held))
