"""Explicit original checkpoint indices3..15, fixed fullscope logical identity; no helper name pollution."""
from pathlib import Path
import ast,hashlib,importlib.util,json,sys,os
H=Path(__file__).resolve().parent;G=H.parent;GC=G/'month61_gc_execution_v1';OLD=G/'month61_remaining_native';STATE=OLD/'native_state';PIPE=G.parent/'本地自动流水线_2026-12-03';CAND=G/'month61_22_2014_lifecycle_candidate_v1';ID='month61.27.2017';OUT=OLD/'runs'/ID

def pin(p):
 p=Path(p);assert p.resolve()==p,'NONCANONICAL_SOURCE';h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);n+=len(b)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def checked(r):assert pin(r['path'])==r,'PIN_DRIFT';return Path(r['path'])
def digest(x):return hashlib.sha256((json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()).hexdigest()
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m

def original():
 sys.path.insert(0,str(GC));m=load(GC/'gc_common.py','_original_monthly_logical_context');return m.job(ID)[1]
PRIOR=G/'month61_27_2017_microbatch_process_v1'
def code_ref(index):return pin((PRIOR if index<10 else H)/'CODE_RELEASE.json')
def node_file(index):return (PRIOR if index<10 else H)/'nodes'/f'{ID}.a{index:03d}.json'
def job(scope,index=None):
 assert scope==ID;index=int(os.environ['PIPELINE_ATTEMPT'])if index is None else index;p=doc(H/'PLAN.json');assert index in [x['index']for x in p['segments']];n=doc(node_file(index));old=original();assert n['identity']==digest(n['runtime_binding'])and n['runtime_binding']['code_release']==code_ref(index)and n['logical_task_identity']==old['identity']and(n['attempt'],n['mode'])==(index,'checkpoint');return n,old

def failures():
 keep=doc(H/'INITIAL_RETAINED.json')
 for r in keep['pins']:checked(r)
 sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity,group_rss
 for index in [1]:
  f=STATE/'attempts'/ID/f'compute-{index:03d}';e,l,ad,c=[doc(f/n)for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json']];assert e['native_exit']==c['native_exit']==-15 and e['reason']=='WORKER_GROUP_RSS_CAP'and e['pid']==e['adapter_pid']==ad['adapter_pid']and e['claim_token']==l['claim_token']==ad['claim_token']==c['claim_token']
  load(H/'identity_guard.py','_old_failure_identity_guard').gone(e,process_identity,group_rss());assert not(OUT/'producer_attempts'/f'{index:03d}'/'RESULT_READY.json').exists()
 assert keep['keys']==3843 and len(keep['commits'])==2

def metadata():
 p=doc(H/'PLAN.json')
 for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 if(H/'RELEASE.json').exists():
  for r in doc(H/'RELEASE.json')['pins']:checked(r)
 failures();return p

def assembled(index):
 p=doc(H/'PLAN.json');source=checked(p['original_entry']).read_text();changes={
 'HOME = Path(__file__).resolve().parent':f'HOME = Path({str(OLD)!r})',
 'f"{phase}-001"':f'f"{{phase}}-{index:03d}"',
 'os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"]':'os.environ["PIPELINE_TASK_IDENTITY"] == RUNTIME_NODE["identity"]',
 'os.environ["PIPELINE_ATTEMPT"] == "1"':f'os.environ["PIPELINE_ATTEMPT"] == "{index}"',
 'os.environ["PIPELINE_RUN_MODE"] == "fresh"':'os.environ["PIPELINE_RUN_MODE"] == "checkpoint"',
 'command = node["task"]["command" if phase == "compute" else "check_command"]':'command = RUNTIME_NODE["task"]["command" if phase == "compute" else "check_command"]',
 'mode="fresh", index=1,':f'mode="checkpoint", index={index},',
 'settled_compute=1':f'settled_compute={index}',
 'loaded = annual.binding(scope, adoption, policy, inventory, row)':'loaded = annual.binding(scope, adoption, policy, inventory, row)\nLIFECYCLE_EVENTS=[]\nLIFECYCLE_BINDING=lifecycle.install(loaded[0],LIFECYCLE_EVENTS) if phase=="compute" else None\nOBSERVATION_BINDING=observation.install(loaded[0],OBSERVATION_LOG) if phase=="compute" else None\nSEGMENT_BINDING=segment.install(annual,loaded[0],Path(RUNTIME_NODE["task"]["outputs"][0]),loaded[1]) if phase=="compute" else None'}
 for old,new in changes.items():assert source.count(old)==1,old;source=source.replace(old,new)
 source+=f'\nif phase=="compute":\n    loaded[0].save(out/"producer_attempts/{index:03d}/LIFECYCLE_BOUNDARY_EVENTS.json",dict(runtime_identity=RUNTIME_NODE["identity"],logical_identity=node["identity"],patch=LIFECYCLE_BINDING,events=LIFECYCLE_EVENTS,math_changed=False))\n    loaded[0].save(out/"producer_attempts/{index:03d}/SEGMENT_SOURCE_BINDING.json",dict(runtime_identity=RUNTIME_NODE["identity"],logical_identity=node["identity"],segment=SEGMENT_BINDING,observation=OBSERVATION_BINDING,code_release=PRIVATE_CODE_RELEASE))\n'
 return compile(source,str(p['original_entry']['path'])+f':original_microbatch_process_{index:03d}','exec')
