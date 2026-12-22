from pathlib import Path
import json,hashlib,re,sys
HERE=Path(__file__).resolve().parent
BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03';V2=PIPE/'adapters/author_rule_v2';OLD=PIPE/'fiscal_201210_202512_queue_v1'
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from contracts import load_plan

def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def write(p,d):
 with p.open('x') as f:json.dump(d,f,ensure_ascii=False,indent=2)
config=json.loads((OLD/'queue_config.json').read_bytes());registry=json.loads((OLD/'queue_registry.json').read_bytes())
_,oldlimits,oldplan,_=load_plan(OLD/'queue_config.json',OLD/'queue_registry.json',verify_inputs=False)
readiness=json.loads((V2/'READY.json').read_bytes());policy=readiness['policy'];assert pin(V2/'queue_adoption.json')==policy
mapping=json.loads((V2/'expectation_map.json').read_bytes());wrapper=V2/'versioned.py';pins=[pin(wrapper),pin(PIPE/'adapters/entry.py'),pin(PIPE/'adapters/check_fiscal.py'),pin(PIPE/'adapters/inventory.py'),policy,pin(V2/'expectation_map.json')]
ids=[]
for task in config['tasks']:
 parts=task['id'].split('.')
 if not (parts[0]=='fiscal162' and parts[1]>='201210'):continue
 assert not Path(task['outputs'][0]).exists(),('new queue output exists',task['id'])
 old_command=task['command'];python=old_command[:3];periods=parts[1:];assert len(periods)==2 and all(p in mapping['months'] for p in periods)
 task['command']=python+[str(wrapper),'compute',task['id'],policy['path'],policy['sha256'],task['outputs'][0]]
 task['check_command']=python+[str(wrapper),'check',task['id'],policy['path'],policy['sha256']]
 oldpolicy=old_command[6];task['inputs']=[r for r in task['inputs'] if r['path']!=oldpolicy]+[policy,pin(V2/'expectation_map.json')]
 for period in periods:
  ref=mapping['months'][period]['ready']
  if ref not in task['inputs']:task['inputs'].append(ref)
 for role,command,resource in [('compute',task['command'],config['resource_limits']['classes'][task['resource_class']]),('check',task['check_command'],config['resource_limits']['classes'][task.get('check_resource_class','comparison')])]:
  entry=dict(role=role,argv_prefix=command[:4],tail_regex=[re.escape(s) for s in command[4:]],pins=[{'path':python[0],'sha256':'69e6adfac00978215c4e5f3eaf63d262a5fb646b6dca1897b29f78872c4c5a26'},*pins],cwd=task['cwd'],limits=resource|{'timeout_seconds':task['timeout_seconds']},checkpoint_safe=False,output_schema='declared_outputs_v1' if role=='compute' else 'validator_receipt_v1')
  if role=='compute':entry['output_args']=[4]
  registry['entries'].append(entry)
 ids.append(task['id'])
assert len(ids)==79 and len(config['tasks'])==89
write(HERE/'config.json',config);write(HERE/'registry.json',registry)
root,limits,plan,_=load_plan(HERE/'config.json',HERE/'registry.json',verify_inputs=True)
unchanged=[k for k in plan if k not in ids];assert len(unchanged)==10 and all(plan[k]==oldplan[k] for k in unchanged)
assert limits==oldlimits and all(plan[k]['identity']!=oldplan[k]['identity'] for k in ids)
write(HERE/'READY.json',dict(status='PLANNED79_NEW_EXPECTATION_VERSION_NO_PRODUCTION_STARTED',original_config=pin(OLD/'queue_config.json'),original_registry=pin(OLD/'queue_registry.json'),config=pin(HERE/'config.json'),registry=pin(HERE/'registry.json'),unchanged10={k:plan[k]['identity'] for k in unchanged},changed79={k:dict(old=oldplan[k]['identity'],new=plan[k]['identity']) for k in ids},resource_limits_unchanged=True,state=str(root),effects=False))
print('89-task plan verified; old10 unchanged; new79 versioned; limits unchanged')
