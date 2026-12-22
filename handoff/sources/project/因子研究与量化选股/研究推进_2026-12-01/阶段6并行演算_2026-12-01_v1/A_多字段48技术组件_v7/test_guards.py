import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
import json
from consumer import F,C,check_request,stage5_guards,status
H=Path(__file__).resolve().parent;receipts=stage5_guards();(H/'stage5_guard_actual.json').write_text(json.dumps(receipts,ensure_ascii=False,indent=2)+'\n');out=[]
for sid,d in F.items():
 roles={r:'stocks.'+f for r,f in zip(d['array_inputs'],d['fields'])};kw=dict(sid=sid,roles=roles,definition_version=d['source_version'],score_at=C['score_at']);assert check_request(**kw)
 for key,value in [('sid','TALIB::UNKNOWN'),('roles',{k:'stocks.closeadj'for k in roles}),('purpose','stage8_effects'),('unit_version','nominalUSD'),('definition_version','wrong'),('score_at','2020-12-31T21:00:00+00:00')]:
  try:check_request(**(kw|{key:value}));raise AssertionError('not rejected')
  except ValueError as e:out.append({'source_id':sid,'negative':key,'rejection':str(e),'cache_decodes':0})
 row={f:10. for f in ['open','high','low','close','volume']};row.update(source_observation_present=True,field_issue_mask=0,assumed_available_at=datetime.fromisoformat(C['score_at']),published_at=None,available_at=None);cfg=d|{'kind':'FINITE_WINDOW','container_bars':1};assert status(cfg,[row])=='VALID'
 for f in d['fields']:
  for value in [None,float('nan'),-1.]:
   assert status(cfg,[row|{f:value}])!='VALID';out.append({'source_id':sid,'negative':'bad_'+f,'value':str(value)})
  for bit in [1<<i for i in range(12)if C['field_masks'][f]&(1<<i)]:
   assert status(cfg,[row|{'field_issue_mask':bit}])!='VALID';out.append({'source_id':sid,'negative':'mask_'+f,'bit':bit})
 if 'volume'in d['fields']:assert status(cfg,[row|{'volume':0.}])=='VALID';out.append({'source_id':sid,'zero_volume':'VALID_NOT_FILL'})
 for key,val in [('assumed_available_at',datetime(2021,1,5,tzinfo=timezone.utc)),('assumed_available_at',datetime(2021,1,4)),('source_observation_present',False),('published_at',datetime.now(timezone.utc))]:
  assert status(cfg,[row|{key:val}])!='VALID';out.append({'source_id':sid,'negative':'time_or_missing_'+key})
 # Missing an earlier bar affects strict-state validation, not finite-window-only windows.
 s=d|{'kind':'STRICT_PREFIX_STATE','container_bars':1};assert status(s,[row|{'source_observation_present':False},row])=='MISSING_REQUIRED_PREFIX'
(H/'input_guard_tests.json').write_text(json.dumps({'checks':out,'check_count':len(out),'stage5_actual_roles':len(receipts['checks']),'cache_decodes':0},indent=2)+'\n');print('Stage5roles',len(receipts['checks']),'guardchecks',len(out),'packetdecode0')
