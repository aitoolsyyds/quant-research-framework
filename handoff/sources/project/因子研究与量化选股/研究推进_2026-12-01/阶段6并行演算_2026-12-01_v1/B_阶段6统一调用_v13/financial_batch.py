"""One shared fiscal context, isolated component groups; never per-factor data cleaning."""
from pathlib import Path
from dataclasses import asdict
import json,hashlib,subprocess,time
from decimal import Decimal
from api import H,PROJECT,Registry,checked,types
from prepared_technical import load_exact,put_atomic

def calculate_financial_groups(calls,scope,input_manifest,execution,*,registry):
 from prepared_finance import validate
 groups={};seen=set()
 for c in calls:
  clean=registry.call(**{k:c[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key','purpose']})
  if clean!=c or c['route_id']in seen:raise ValueError('EXACT_UNIQUE_FINANCIAL_CALLS')
  seen.add(c['route_id']);rt=registry.resolve(**{k:c[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key']});groups.setdefault(rt['group'],[]).append(c)
 if not groups:raise ValueError('CALLS_REQUIRED')
 prepared={};allroutes=[]
 for name,cc in groups.items():
  rt,m,out,fields=validate(cc,scope,input_manifest,execution,registry);prepared[name]=(rt,m,out,fields);allroutes+=rt
 m=next(iter(prepared.values()))[1]
 if m['rows']*len(groups)>4096 or m['payload']['bytes']*len(groups)>1048576:raise ValueError('AGGREGATE_FINANCIAL_INPUT_REPLAY_BUDGET')
 union={f for t in allroutes for f in t['source_entry']['numeric_fields']}
 if set(m['field_units'])!=union:raise ValueError('EXACT_FINANCIAL_REQUESTED_FIELD_UNION')
 identity=json.loads((H/'registry_identity.json').read_text());checked(identity)
 if registry.data!=json.loads(Path(identity['path']).read_text()):raise ValueError('FINANCIAL_REGISTRY_SNAPSHOT')
 worker=load_exact('_financial_batch_actual_worker',H/'worker.py');entry=worker.RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py'
 import sys
 before=list(sys.path)
 try:
  sys.path.insert(0,str(entry.parent));rd=worker.module('_financial_all_roles',entry).Stage5Reader();worker.GUARDS.clear()
  for rt in allroutes:worker.guards(rt,rd)
 finally:sys.path[:]=before
 out=Path(execution['artifact_root']);out.mkdir(parents=True,exist_ok=True);put_atomic(out/'all_roles_preflight.json',dict(guards=worker.GUARDS,payload_opened=False));rows=[];receipts=[];expected=set()
 for name,cc in groups.items():
  sub=dict(execution,artifact_root=str(out/('group_'+hashlib.sha256(name.encode()).hexdigest()[:12])));q=dict(calls=cc,scope=scope,input_manifest=input_manifest,execution=sub,registry=str(registry.path),registry_identity=identity)
  p=subprocess.run([str(PROJECT/'.venv-qlib/bin/python'),'-B',str(H/'finance_worker.py')],input=json.dumps(q),capture_output=True,text=True,cwd=PROJECT)
  if p.returncode:put_atomic(out/'failed_group.json',dict(group=name,exit_code=p.returncode,stderr=p.stderr));raise RuntimeError('FINANCE_GROUP_FAILED:'+name+':'+p.stderr[-3000:])
  z=json.loads(p.stdout);receipts+=z['receipts']
  for x in z['rows']:
   x['reason_codes']=tuple(x['reason_codes'])
   if x['value_kind']=='decimal'and x['raw_value']is not None:x['raw_value']=Decimal(x['raw_value'])
   rows.append(types().FeatureRow(**x))
  for rt in prepared[name][0]:expected.update((rt['_sid'],rt['route_id'],sid,s['period_id'],rt['source_entry']['name'])for sid in scope['security_ids']for s in scope['signal_schedule'])
 actual=[(x.source_id,x.evidence_ref.removeprefix('unified:'),x.security_id,x.period_id,x.component_id)for x in rows]
 if len(actual)!=len(set(actual))or set(actual)!=expected:raise ValueError('COMPLETE_FINANCIAL_BATCH_EXPECTED_KEYS')
 put_atomic(out/'batch_receipt.json',dict(status='ARTIFICIAL_FINANCIAL_GROUP_CALLABILITY_NOT_ALL_NEW_NUMERIC_ORACLES',source_ids=len({c['source_id']for c in calls}),calls=len(calls),rows=len(rows),groups=len(groups),complete_keys=True,paid_body_reads=0))
 return rows,receipts
