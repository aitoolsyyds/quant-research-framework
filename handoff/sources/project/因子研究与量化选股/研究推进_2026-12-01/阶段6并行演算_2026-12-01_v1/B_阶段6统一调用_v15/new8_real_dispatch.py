"""Fixed A25 real cache lane. No REAL body without an exact controller receipt."""
from pathlib import Path
from datetime import datetime
from decimal import Decimal
import json,hashlib,subprocess
from api import H,PROJECT,Registry,checked,canonical,types
from new8_guards import require
AUTHORITY_PATH=PROJECT/'因子研究与量化选股/中控/新中控接手_2026-12-01/八项统一调用真实缓存批次中控采用_v1.json'
def filepin(p):p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def aggregate_payload_bound(proposal,groups,budget):
 group_keys={'HT_MAMA_SHARED_FULL_STATE_V19':'HT_CLOSE_PACKET','D24_SHARED_NATIVE_COHORT_INDEX':'D24_COHORT_FACTS','D26_SHARED_MONTHLY_TARGET_CONTEXT':'AGE_FAM_MONTHLY_SPOOL'}
 pins=[]
 for group in groups:pins.extend(proposal['groups'][group_keys[group]]['payloads'])
 if 'D24_SHARED_NATIVE_COHORT_INDEX'in groups:pins.extend(proposal['D24_auxiliary_exact_pins'])
 if 'D26_SHARED_MONTHLY_TARGET_CONTEXT'in groups:pins.append(proposal['D26_target_pool_auxiliary'])
 paths=[p['path']for p in pins]
 if len(paths)!=len(set(paths)):raise ValueError('GROUP_INPUT_OVERLAP_REQUIRES_EXPLICIT_SHARED_READ')
 total=sum(p['bytes']for p in pins)
 if total>budget:raise ValueError('NEW8_THREE_GROUP_AGGREGATE_PAYLOAD_BUDGET')
 return dict(files=len(pins),bytes=total,scope='ALL_REQUESTED_GROUPS_COMBINED')

def preflight(calls,scope,execution,registry):
 identity=json.loads((H/'registry_identity.json').read_text());checked(identity)
 if registry.data!=json.loads(Path(identity['path']).read_text()):raise ValueError('EXACT_REAL_NEW8_REGISTRY_SNAPSHOT')
 if not calls:raise ValueError('REAL_NEW8_CALLS_REQUIRED')
 if scope!={'version':'REAL_NEW8_FIXED_A25_V1','origin':'REAL','period_id':'202012','signal_at':'2021-01-04T21:00:00+00:00'}:raise ValueError('EXACT_REAL_A25_SCOPE')
 if not execution or set(execution)!={'artifact_root','real_authorization','resume'}or execution['resume']is not False:raise ValueError('EXACT_REAL_NEW8_EXECUTION_NO_SILENT_REPLAY')
 pin=execution['real_authorization']
 if set(pin)!={'path','bytes','sha256'}or Path(pin['path']).resolve()!=AUTHORITY_PATH:raise ValueError('EXACT_NEW8_CONTROLLER_AUTHORITY_PATH')
 a=json.loads(checked(pin).read_text())
 if a['status']!='CONTROLLER_ADOPT_B15_NEW8_REAL_CACHE_BATCH_V1'or a['source_original_reads']!=0 or a['effects_allowed']is not False:raise ValueError('EXACT_NEW8_REAL_ADOPTION')
 if a['code_ready']!=filepin(H/'CODE_READY.json')or a['budget_proposal']!=filepin(H/'new8_exact_input_budget_proposal.json'):raise ValueError('REAL_NEW8_CODE_SCOPE_DRIFT')
 ready=json.loads((H/'CODE_READY.json').read_text());manifest=json.loads(checked(ready['code_manifest']).read_text())
 for ref in manifest['files']:checked(ref)
 for key,limit in [('total_payload_read_bytes',50331648),('RSS_bytes',1073741824),('output_bytes',67108864),('threads',2)]:
  if type(a['budgets'][key])is not int or not 0<a['budgets'][key]<=limit:raise ValueError('APPROVED_NEW8_RESOURCE_BOUND')
 if a['budgets']['threads']!=2:raise ValueError('DECLARED_PROFILE_CONFIGURED_TWO_THREADS')
 out=Path(execution['artifact_root']).resolve()
 roots=[Path(x)for x in a['allowed_output_roots']]
 if any(not p.is_absolute()or p.resolve()!=p or not p.is_relative_to(PROJECT)for p in roots)or not any(out.is_relative_to(p)for p in roots):raise ValueError('EXACT_APPROVED_NEW8_REAL_OUTPUT_ROOT')
 if out.exists()and any(out.iterdir()):raise ValueError('EXISTING_REAL_NEW8_RUN_PRESERVED')
 groups={};seen=set()
 for call in calls:
  clean=registry.call(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key','purpose']})
  if clean!=call or call['route_id']in seen:raise ValueError('EXACT_UNIQUE_REAL_NEW8_CALLS')
  seen.add(call['route_id']);rt=registry.resolve(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key']})
  if rt['kind']!='new8_shared'or rt['group']not in a['groups']:raise ValueError('ONLY_APPROVED_NEW8_COMPONENT_GROUPS')
  groups.setdefault(rt['group'],[]).append(call)
 aggregate_payload_bound(json.loads((H/'new8_exact_input_budget_proposal.json').read_text()),groups,a['budgets']['total_payload_read_bytes'])
 for group,items in groups.items():require(group,[c['source_id']for c in items])
 return a,groups,out

def calculate_real(calls,scope,execution,*,registry):
 a,groups,out=preflight(calls,scope,execution,registry);actual_payload_bytes=0;out.mkdir(parents=True,exist_ok=True);allrows=[];receipts=[]
 for group,items in groups.items():
  sub=out/('group_'+group);q=dict(calls=items,group=group,scope=scope,execution=dict(execution,artifact_root=str(sub)),registry=str(registry.path))
  # Parent has checked the new group directory does not exist; child repeats root/scope checks.
  p=subprocess.run([str(PROJECT/'.venv-qlib/bin/python'),'-B',str(H/'new8_real_worker.py')],input=json.dumps(q),capture_output=True,text=True,cwd=PROJECT)
  if p.returncode:(out/'failure.json').write_text(json.dumps(dict(group=group,exit_code=p.returncode,stderr=p.stderr,status='FAILED_NO_AUTOMATIC_SOURCE_REREAD'),indent=2)+'\n');raise RuntimeError('REAL_NEW8_GROUP_FAILED:'+p.stderr[-3000:])
  if sum(f.stat().st_size for f in out.rglob('*')if f.is_file())>a['budgets']['output_bytes']:raise ValueError('REAL_NEW8_GLOBAL_OUTPUT_BUDGET_PRESERVE_COMPLETED_GROUPS')
  z=json.loads(p.stdout);actual_payload_bytes+=z['receipt']['payload_file_bytes']
  if actual_payload_bytes>a['budgets']['total_payload_read_bytes']:raise ValueError('NEW8_ACTUAL_AGGREGATE_PAYLOAD_BUDGET')
  receipts.append(z['receipt'])
  for x in z['rows']:
   if x['value_kind']=='decimal'and x['raw_value']is not None:x['raw_value']=Decimal(x['raw_value'])
   x['reason_codes']=tuple(x['reason_codes']);allrows.append(types().FeatureRow(**x))
 body=json.dumps(dict(status='REAL_NEW8_GROUPS_EXECUTED_WAIT_INDEPENDENT_ACCEPTANCE',groups=receipts,actual_aggregate_payload_bytes=actual_payload_bytes,rows=len(allrows),not_all526_generic=True),ensure_ascii=False,separators=(',',':'))+'\n'
 if sum(f.stat().st_size for f in out.rglob('*')if f.is_file())+len(body.encode())>a['budgets']['output_bytes']:raise ValueError('REAL_NEW8_BATCH_RECEIPT_OUTPUT_BOUND')
 (out/'batch_receipt.json').write_text(body);return allrows,receipts
