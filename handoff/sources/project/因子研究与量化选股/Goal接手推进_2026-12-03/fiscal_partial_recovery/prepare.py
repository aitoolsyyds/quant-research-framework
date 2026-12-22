"""Bind unchanged calculation scope and old committed key axes to a versioned recovery plan."""
from pathlib import Path
import json,hashlib,sys
HERE=Path(__file__).resolve().parent;BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03';V2=PIPE/'adapters/author_rule_v2'
sys.path.insert(0,str(PIPE/'adapters'))
import entry
sys.path.insert(0,str(V2));import versioned

def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def read(ref):
 p=Path(ref['path']);assert pin(p)==ref;return json.loads(p.read_bytes())
source_policy=PIPE/'adapters/production_runtime_v1/queue_adoption_bundle_v2.json'
old_policy=read(pin(source_policy));new_policy=json.loads(json.dumps(old_policy));new_policy['adapter_controls']['author_rule_v2_expectations']=pin(V2/'expectation_map.json');new_policy['fiscal_pairs']=[['201204','201205'],['201208','201209']]
policy_path=V2/'partial_adoption.json'
with policy_path.open('x') as f:json.dump(new_policy,f,ensure_ascii=False,indent=2)
manifest=read(new_policy['adapter_controls']['author_rule_v2_expectations']);inventory=json.loads((HERE/'INVENTORY.json').read_bytes());tasks={}
for task,months in inventory['tasks'].items():
 periods=task.split('.')[1:];old=entry.fiscal_context(old_policy,periods);new=entry.fiscal_context(new_policy,periods);frozen=versioned.replace_ready(manifest,periods,new[-1],entry.read_ref)
 assert old[-1]['calculation_plan']==frozen['calculation_plan'],'calculation scope drift'
 batch,kernel,runtime,plans,*_=old
 source=PIPE/'adapters/runs'/task;attempt=json.loads((source/'attempt.json').read_bytes())
 assert attempt['origin']=='REAL' and attempt['plan']==pin(source_policy) and attempt['release']==pin(source_policy),'prior source policy identity'
 retained={};missing={}
 for period,m in months.items():
  p=plans[period];layout=runtime.provider.bucket.layout(p);assert set(layout)==set(range(64))
  retained[period]={};missing[period]=m['missing_buckets']
  for slot,ref in m['committed'].items():
   slot=int(slot);path=Path(ref['path']);raw=path.read_bytes();assert hashlib.sha256(raw).hexdigest()==ref['sha256']
   c=json.loads(raw);expected=runtime.provider.bucket.keys_for(p,layout[slot]);assert c['key_sha256']==runtime.provider.bucket.key_digest(expected) and len(expected)==c['keys']
   assert c['decision_at']==p['decision_at'] and c['period']==period
   retained[period][str(slot)]=dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
  assert set(map(int,retained[period]))|set(missing[period])==set(range(64)) and not set(map(int,retained[period]))&set(missing[period])
 tasks[task]=dict(periods=periods,source_attempt=pin(source/'attempt.json'),source_policy=pin(source_policy),calculation_plan=frozen['calculation_plan'],versioned_expectations=frozen['independent_ready'],retained=retained,missing=missing,new_output=str(HERE/'runs'/('recovery.'+task)),source_native_exit='Not asserted by this metadata plan; old status retained; future recovery must supply its own actual execution closure',numeric_body_opens=0)
with (HERE/'RECOVERY_PLAN.json').open('x') as f:json.dump(dict(status='METADATA_AND_KEY_AXES_BOUND_NOT_PRODUCTION_ADOPTED',policy=pin(policy_path),inventory=pin(HERE/'INVENTORY.json'),tasks=tasks,effects=False),f,ensure_ascii=False,indent=2)
print('two partial scopes match original calculation and every retained bucket key axis')
