"""Build parameter nodes from ROOT audit; no real formula/native/ledger action."""
from pathlib import Path
import json,copy
from gc_common import H,G,B,OLD,CAND,AUDIT,pin,digest

def main():
 assert not(H/'attempts').exists()and not(H/'native_runs').exists(),'DO_NOT_REBUILD_RUNTIME_BINDINGS_AFTER_DISPATCH'
 audit=json.loads(AUDIT.read_text());scope='month61.22.2019';out=OLD/'runs'/scope
 pins=[pin(OLD/(scope+'.native_run/COMPUTE_WAIT.json')),pin(out/'scope.json'),pin(out/'plan.json'),pin(out/'compute_binding.json')];commits=[]
 for p in sorted((out/'baseline').glob('*/commit.json')):
  value=json.loads(p.read_text());refs=[pin(p)]
  for ref in list(value['files'].values())+value['coordinate_pins']:
   assert pin(ref['path'])==ref;refs.append(ref)
  pins.extend(refs);commits.append(dict(part=value['part'],keys=value['keys'],commit=pin(p)))
 assert sum(r['keys']for r in commits)==3660
 pending=[dict(path=str(p),files=sorted((str(q),q.stat().st_size)for q in p.rglob('*')if q.is_file()),accepted=False)for p in out.glob('*pending*')]
 (H/'CHECKPOINT_RETAINED.json').write_text(json.dumps(dict(scope=scope,keys=3660,commits=commits,pins=pins,pending=pending,old_failure_preserved=True),indent=2))
 paths=list(H.glob('*.py'))+[CAND/'lifecycle.py',CAND/'RELEASE.json',CAND/'SOURCE_EVIDENCE.json',OLD/'entry.py',B/'本地自动流水线_2026-12-03/tech265_capacity_native_run_v1/run_once.py',B/'本地自动流水线_2026-12-03/scheduler_v2/processes.py',B/'本地自动流水线_2026-12-03/runtime_multifamily_v1/checkpoint_v1/checkpoint.py',G/'month61_22_2014_recovery_collection_v3/collect.py',G/'month61_22_2014_lifecycle_execution_v2/ROOT_ACCEPTANCE.json',G/'month61_22_2014_recovery_post_v1/POST_READBACK.json']
 (H/'CODE_RELEASE.json').write_text(json.dumps(dict(status='SHARED_VERIFIED_GC_RUNTIME_BRIDGE_PREPARATION',pins=[pin(p)for p in dict.fromkeys(paths)]),ensure_ascii=False,indent=2))
 (H/'nodes').mkdir(exist_ok=True);records=[]
 for record in audit['jobs']:
  sid=record['scope'];old=json.loads(Path(record['plan']['path']).read_text());checkpoint=sid==scope
  attempt=2 if checkpoint else 1;mode='checkpoint'if checkpoint else'fresh';task=copy.deepcopy(old['task'])
  task['command'][-3:]=[str(H/'entry.py'),'compute',sid];task['check_command'][-3:]=[str(H/'entry.py'),'check',sid];task['max_attempts']=attempt;task['inputs']+=[pin(H/'CODE_RELEASE.json'),pin(AUDIT)]
  binding=dict(version='MONTH61_GENERIC_GC_RUNTIME_LOGICAL_BRIDGE_V1',scope=sid,task=task,original_node=record['plan'],original_logical_scope=pin(OLD/'runs'/sid/'scope.json')if checkpoint else None,code_release=pin(H/'CODE_RELEASE.json'),mode=mode,attempt=attempt)
  node=dict(task=task,identity=digest(binding),logical_task_identity=old['identity'],runtime_binding=binding,execution_scope=old['execution_scope'],work_resource=old['work_resource'],check_resource=old['check_resource'],code_pins=old['code_pins']+[pin(H/'CODE_RELEASE.json')],attempt=attempt,mode=mode,retained_keys=3660 if checkpoint else 0)
  p=H/'nodes'/(sid+'.json');p.write_text(json.dumps(node,ensure_ascii=False,indent=2));records.append(dict(scope=sid,keys=record['keys'],mode=mode,attempt=attempt,node=pin(p)))
 (H/'NODE_MANIFEST.json').write_text(json.dumps(dict(scopes=627,keys=18272428,jobs=records),ensure_ascii=False,indent=2))
 refs=[H/'CODE_RELEASE.json',H/'NODE_MANIFEST.json',H/'CHECKPOINT_RETAINED.json',AUDIT,*[Path(r['path'])for r in audit['source_pins']]]
 (H/'RELEASE.json').write_text(json.dumps(dict(status='PREPARATION_NO_NATIVE_DISPATCH',old_entry=pin(OLD/'entry.py'),pins=[pin(p)for p in refs]),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
