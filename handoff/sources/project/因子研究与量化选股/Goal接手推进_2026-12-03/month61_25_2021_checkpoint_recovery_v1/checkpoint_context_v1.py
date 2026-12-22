"""Own named context: preserve orphan adapter1 evidence; original checkpoint attempt2."""
from pathlib import Path
import ast,hashlib,importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;GC=G/'month61_gc_execution_v1';OLD=G/'month61_remaining_native';STATE=OLD/'native_state';PIPE=G.parent/'本地自动流水线_2026-12-03';CAND=G/'month61_22_2014_lifecycle_candidate_v1';ID='month61.25.2021'
def pin(p):
 p=Path(p);assert p.resolve()==p,'NONCANONICAL_PATH';h=hashlib.sha256();size=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);size+=len(b)
 return dict(path=str(p),bytes=size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def checked(r):assert pin(r['path'])==r,'PIN_DRIFT';return Path(r['path'])
def digest(x):return hashlib.sha256((json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()).hexdigest()
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def original_job():
 sys.path.insert(0,str(GC));m=load(GC/'gc_common.py','_original_gc_checkpoint_source');return m.job(ID)
def job(scope):
 assert scope==ID;_,old=original_job();n=doc(H/'nodes'/(ID+'.json'));assert n['identity']==digest(n['runtime_binding'])and n['runtime_binding']['code_release']==pin(H/'CODE_RELEASE.json')and(n['attempt'],n['mode'],n['retained_keys'])==(2,'checkpoint',12993)and n['logical_task_identity']==old['identity'];return n,old

def orphan_proof():
 p=doc(H/'PLAN.json');f=STATE/'attempts'/ID/'compute-001';assert not(f/'exit.json').exists(),'ORIGINAL_SUPERVISOR_EXIT_MUST_REMAIN_MISSING';assert not(OLD/'runs'/ID/'producer_attempts/001/RESULT_READY.json').exists(),'OLD_ATTEMPT_NOT_COMPLETE'
 l,ad,c=[doc(f/n)for n in['worker_launched.json','adapter_launched.json','worker_completed.json']]
 for key in['pid','pgid','start_identity','claim_token','argv_sha256']:assert l[key]==ad[key]==c[key]
 assert c['native_exit']==1 and ad['adapter_pid']==c['adapter_pid']==34627 and l['pid']==l['pgid']==34622
 sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity,group_rss
 assert process_identity(17520)is None and process_identity(34622)is None and process_identity(34627)is None and 34622 not in group_rss(),'OLD_GROUP_NOT_GONE'
 keep=doc(H/'CHECKPOINT_RETAINED.json')
 for ref in keep['pins']:checked(ref)
 assert keep['keys']==12993 and len(keep['commits'])==7 and keep['supervisor_exit_observed']is False and keep['adapter_exit']==1
 return c

def metadata():
 p=doc(H/'PLAN.json');original_job()
 for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 n,old=job(ID);assert n['work_resource']==doc(p['gc_node']['path'])['work_resource']and n['check_resource']==doc(p['gc_node']['path'])['check_resource'];assert not(STATE/'attempts'/ID/'compute-002').exists()and not(STATE/'attempts'/ID/'check-002').exists(),'NEW_ATTEMPTS_OCCUPIED';orphan_proof();return p,n

def assembled():
 p=doc(H/'PLAN.json');source=checked(p['original_entry']).read_text();changes={
 'HOME = Path(__file__).resolve().parent':f'HOME = Path({str(OLD)!r})',
 'f"{phase}-001"':'f"{phase}-002"',
 'os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"]':'os.environ["PIPELINE_TASK_IDENTITY"] == RUNTIME_NODE["identity"]',
 'os.environ["PIPELINE_ATTEMPT"] == "1"':'os.environ["PIPELINE_ATTEMPT"] == "2"',
 'os.environ["PIPELINE_RUN_MODE"] == "fresh"':'os.environ["PIPELINE_RUN_MODE"] == "checkpoint"',
 'command = node["task"]["command" if phase == "compute" else "check_command"]':'command = RUNTIME_NODE["task"]["command" if phase == "compute" else "check_command"]',
 'mode="fresh", index=1,':'mode="checkpoint", index=2,',
 'settled_compute=1':'settled_compute=2',
 'loaded = annual.binding(scope, adoption, policy, inventory, row)':'loaded = annual.binding(scope, adoption, policy, inventory, row)\nLIFECYCLE_EVENTS=[]\nLIFECYCLE_BINDING=lifecycle.install(loaded[0],LIFECYCLE_EVENTS) if phase=="compute" else None'}
 for old,new in changes.items():assert source.count(old)==1,old;source=source.replace(old,new)
 source+='\nif phase=="compute":\n    loaded[0].save(out/"producer_attempts/002/LIFECYCLE_BOUNDARY_EVENTS.json",dict(runtime_identity=RUNTIME_NODE["identity"],logical_identity=node["identity"],patch=LIFECYCLE_BINDING,events=LIFECYCLE_EVENTS,math_changed=False))\n'
 return compile(source,str(p['original_entry']['path'])+':checkpoint2_original_math_gc','exec')
