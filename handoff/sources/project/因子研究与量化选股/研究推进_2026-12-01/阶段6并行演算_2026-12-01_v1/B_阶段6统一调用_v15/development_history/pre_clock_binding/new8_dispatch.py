"""New eight components inside the existing API; ARTIFICIAL lane only until real adoption."""
from pathlib import Path
from datetime import datetime
from decimal import Decimal
import json,subprocess,hashlib
from api import H,PROJECT,Registry,checked,canonical,types
from approved_roots import authorization,require_path

def preflight(calls,scope,binding,execution,registry):
 if set(scope)!={'version','origin','component_group','period_id','signal_at'}or scope['version']!='ARTIFICIAL_EIGHT_COMPONENTS_V1'or scope['origin']!='ARTIFICIAL':raise ValueError('ARTIFICIAL_NEW8_SCOPE_ONLY')
 identity=json.loads((H/'registry_identity.json').read_text());checked(identity)
 if registry.data!=json.loads(Path(identity['path']).read_text()):raise ValueError('EXACT_NEW8_REGISTRY_SNAPSHOT')
 at=datetime.fromisoformat(scope['signal_at'])
 if at.tzinfo is None or len(scope['period_id'])!=6 or not scope['period_id'].isascii()or not scope['period_id'].isdecimal():raise ValueError('NEW8_AWARE_MONTHLY_CLOCK')
 datetime(int(scope['period_id'][:4]),int(scope['period_id'][4:]),1)
 if scope['component_group']=='D24_SHARED_NATIVE_COHORT_INDEX'and scope['period_id']!='202012':raise ValueError('D24_FIXED_DECLARED_TARGET_ONLY')
 if set(execution)-{'artifact_root','resume','root_authorization'}:raise ValueError('NEW8_EXECUTION_OPTIONS')
 roots=authorization(execution);out=require_path(execution['artifact_root'],roots,'output');require_path(binding['path'],roots,'input');m=json.loads(checked(binding).read_text())
 if set(m)!={'schema','origin','scope','rows','packet'}or m['schema']!='NEW8_PREPARED_ARTIFICIAL_CONTEXT_V1'or m['origin']!='ARTIFICIAL'or m['scope']!=scope or type(m['rows'])is not int or not 0<m['rows']<=4096 or type(m['packet']['bytes'])is not int or not 0<m['packet']['bytes']<=1048576:raise ValueError('EXACT_NEW8_MANIFEST_BUDGET')
 require_path(m['packet']['path'],roots,'input');routes=[];seen=set()
 for call in calls:
  if set(call)!={'source_id','source_version','route_id','project_version','input_basis','parameters','variant_key','purpose'}:raise ValueError('EXACT_CALL_KEYS')
  clean=registry.call(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key','purpose']})
  if clean!=call or call['route_id']in seen:raise ValueError('EXACT_UNIQUE_NEW8_CALL')
  seen.add(call['route_id']);rt=registry.resolve(**{k:call[k]for k in ['source_id','source_version','project_version','input_basis','parameters','variant_key']})
  if rt['group']!=scope['component_group']or rt['kind']!='new8_shared':raise ValueError('ONE_SHARED_NEW8_GROUP')
  routes.append(dict(rt,_sid=call['source_id'],_source_version=call['source_version'],_input_manifest_sha256=binding['sha256']))
 if not routes:raise ValueError('NEW8_CALLS_REQUIRED')
 from new8_guards import require
 guard=require(scope['component_group'],[r['_sid']for r in routes]);return routes,m,out,guard

def calculate_artificial_components(calls,scope,input_manifest,execution,*,registry):
 routes,m,out,guard=preflight(calls,scope,input_manifest,execution,registry);q=dict(calls=calls,scope=scope,input_manifest=input_manifest,execution=execution,registry=str(registry.path));p=subprocess.run([str(PROJECT/'.venv-qlib/bin/python'),'-B',str(H/'new8_worker.py')],input=json.dumps(q),capture_output=True,text=True,cwd=PROJECT)
 if p.returncode:raise RuntimeError('NEW8_COMPONENT_WORKER_FAILED:'+p.stderr[-4000:])
 z=json.loads(p.stdout);out.mkdir(parents=True,exist_ok=True);(out/'component_receipt.json').write_text(json.dumps(z['receipt'],ensure_ascii=False,indent=2)+'\n');rows=[]
 for x in z['rows']:
  if x['value_kind']=='decimal'and x['raw_value']is not None:x['raw_value']=Decimal(x['raw_value'])
  x['reason_codes']=tuple(x['reason_codes']);rows.append(types().FeatureRow(**x))
 return rows,[z['receipt']]
