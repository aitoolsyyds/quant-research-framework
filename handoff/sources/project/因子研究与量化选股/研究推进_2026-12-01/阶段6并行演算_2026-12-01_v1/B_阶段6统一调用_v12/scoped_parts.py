"""Shared atomic period commits for existing scoped adapters, no data/model layer."""
from pathlib import Path
from decimal import Decimal
import hashlib,json,os
from api import canonical,checked,types
from prepared_technical import put_atomic,sha

def execute_parts(graph,scope,out,execution,evaluate,routes,*,components,evidence=None,output_ids_by_period=None):
 run_id=hashlib.sha256(canonical(graph).encode()).hexdigest()
 if execution.get('run_id',run_id)!=run_id:raise ValueError('RESUME_BINDING_MISMATCH')
 if(out/'run.json').exists():
  old=json.loads((out/'run.json').read_text())
  if old['run_id']!=run_id:raise ValueError('RESUME_BINDING_MISMATCH')
  if not execution.get('resume'):raise ValueError('EXPLICIT_RESUME_REQUIRED')
 else:
  if any(out.glob('commit_*.json')):raise ValueError('ORPHAN_COMMITS_WITHOUT_RUN_BINDING')
  out.mkdir(parents=True,exist_ok=True);put_atomic(out/'run.json',dict(run_id=run_id,graph=graph,status='INCOMPLETE'))
 key=lambda x:(x['source_id'],x['evidence_ref'].removeprefix('unified:'),x['security_id'],x['period_id'],x['component_id'])
 allrows=[];commits=[];new_commits=0
 for schedule in scope['signal_schedule']:
  period=schedule['period_id'];part=out/('part_'+period+'.json');commit=out/('commit_'+period+'.json')
  expected={(rt['_sid'],rt['route_id'],sid,period,component)for rt in routes for sid in(output_ids_by_period[period]if output_ids_by_period is not None else scope['security_ids'])for component in components[rt['route_id']]}
  if commit.exists():
   record=json.loads(commit.read_text())
   if record['run_id']!=run_id or record['period']!=period or record['keys']!=len(expected)or Path(record['part']['path']).resolve()!=part.resolve():raise ValueError('EXACT_COMMIT_PERIOD_PATH_KEYS_BINDING')
   rows=json.loads(checked(record['part']).read_text());commits.append(dict(period=period,resumed=True,part=record['part'],evidence=record.get('evidence',[])))
  else:
   rows=evaluate(schedule);keys=[key(x)for x in rows];assert len(keys)==len(set(keys))and set(keys)==expected,'COMPLETE_OUTPUT_KEYS'
   for row in rows:assert row['period_convention']==schedule.get('period_convention','YYYYMM')and row['signal_available_at']==schedule['signal_at']and row['input_manifest_hash']==graph['input_manifest']['sha256'],'PRECOMMIT_PERIOD_CLOCK_INPUT_IDENTITY'
   put_atomic(part,rows);pin=dict(path=str(part),bytes=part.stat().st_size,sha256=sha(part));proof=evidence(period)if evidence else[];put_atomic(commit,dict(run_id=run_id,period=period,part=pin,keys=len(keys),evidence=proof));commits.append(dict(period=period,resumed=False,part=pin,evidence=proof));new_commits+=1
   if execution.get('artificial_interrupt_after_commits')==new_commits:
    put_atomic(out/'interrupt.json',dict(origin='ARTIFICIAL',run_id=run_id,PID=os.getpid(),after_commits=new_commits,committed_periods=[x['period']for x in commits]));raise RuntimeError('ARTIFICIAL_INJECTED_INTERRUPT_AFTER_ATOMIC_COMMIT')
  keys=[key(x)for x in rows];assert len(keys)==len(set(keys))and set(keys)==expected,'COMMIT_COMPLETE_KEYS'
  for row in rows:assert row['period_convention']==schedule.get('period_convention','YYYYMM')and row['signal_available_at']==schedule['signal_at']and row['input_manifest_hash']==graph['input_manifest']['sha256'],'COMMIT_TIME_INPUT_IDENTITY'
  allrows.extend(rows)
 assert len({key(x)for x in allrows})==len(allrows)
 put_atomic(out/'run.json',dict(run_id=run_id,graph=graph,status='COMPLETE',rows=len(allrows)))
 receipt=dict(status='COMPLETE_SCOPED_PARTS',run_id=run_id,origin=graph.get('origin',scope.get('origin','ARTIFICIAL')),source_ids=sorted({rt['_sid']for rt in routes}),rows=len(allrows),commits=commits)
 output=[]
 for row in allrows:
  row['reason_codes']=tuple(row['reason_codes'])
  if row['value_kind']=='decimal'and row['raw_value']is not None:row['raw_value']=Decimal(row['raw_value'])
  output.append(types().FeatureRow(**row))
 return output,receipt

def binding_graph(graph,*,registry,routes,group,guard,H):
 """Bind real dispatch identities, not only stable caller labels. Metadata/code only."""
 from prepared_technical import identity_pin
 codefiles=[H/n for n in ['api.py','worker.py','prepared_technical.py','technical_rows_adapter.py','scoped_parts.py','technical_worker.py','legacy_worker.py']]
 codefiles +=[H.parent/'B_阶段6统一调用_v3/api.py',H.parent/'B_阶段6统一调用_v7/approved_roots.py']
 runtime=H/'technical_runtime_pins.json';runtime_obj=json.loads(runtime.read_text());pins=runtime_obj['groups'][group['group']]
 for pin in pins:checked(pin)
 return dict(graph,binding_version='RESOLVED_COMPONENT_GRAPH_V1',registry=identity_pin(registry.path),registry_identity=identity_pin(H/'registry_identity.json'),resolved_routes_sha256=hashlib.sha256(canonical(routes).encode()).hexdigest(),resolved_group_sha256=hashlib.sha256(canonical(group).encode()).hexdigest(),runtime_pins_file=identity_pin(runtime),runtime_dependencies=pins,loaded_source_modules=[identity_pin(p)for p in codefiles],root_authorization=guard['root_authorization'],stage5_identity=guard['stage5_identity'])
