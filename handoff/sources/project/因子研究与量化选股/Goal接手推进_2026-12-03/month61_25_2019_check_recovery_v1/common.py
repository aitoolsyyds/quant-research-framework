"""Check-only attempt2 over retained compute1; immutable original source closure."""
from pathlib import Path
import ast,hashlib,importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;GC=G/'month61_gc_execution_v1';OLD=G/'month61_remaining_native';STATE=OLD/'native_state';PIPE=G.parent/'本地自动流水线_2026-12-03';ID='month61.25.2019'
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

def source_gc():
 sys.path.insert(0,str(GC));m=load(GC/'gc_common.py','_frozen_month_gc_source');return m.job(ID)

def metadata():
 p=doc(H/'PLAN.json');source_gc()
 for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 node=doc(H/'NODE.json');assert node['identity']==digest(node['runtime_binding'])and node['runtime_binding']['code_release']==pin(H/'CODE_RELEASE.json')
 assert not(STATE/'attempts'/ID/'check-002').exists(),'NEW_CHECK_ATTEMPT_OCCUPIED'
 assert node['check_resource']==doc(p['gc_node']['path'])['check_resource'],'ORIGINAL_CHECK_RESOURCES'
 return p,node

def assembled():
 p=doc(H/'PLAN.json');source=checked(p['original_entry']).read_text();changes={
 'HOME = Path(__file__).resolve().parent':f'HOME = Path({str(OLD)!r})',
 'f"{phase}-001"':'f"{phase}-002"',
 'os.environ["PIPELINE_TASK_IDENTITY"] == node["identity"]':'os.environ["PIPELINE_TASK_IDENTITY"] == RUNTIME_NODE["identity"]',
 'os.environ["PIPELINE_ATTEMPT"] == "1"':'os.environ["PIPELINE_ATTEMPT"] == "2"',
 'command = node["task"]["command" if phase == "compute" else "check_command"]':'command = RUNTIME_NODE["task"]["check_command"]',
 'mode="fresh", index=1,':'mode="fresh", index=2,'}
 for old,new in changes.items():assert source.count(old)==1,old;source=source.replace(old,new)
 assert source.count('settled_compute=1')==1 and 'lifecycle.install'not in source
 return compile(source,str(p['original_entry']['path'])+':check002_settled_compute001_only','exec')

def retained_compute():
 p=doc(H/'PLAN.json');f=STATE/'attempts'/ID/'compute-001';e,l,ad,c,b=[doc(f/n)for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json','RUNTIME_LOGICAL_BRIDGE.json']]
 assert e['native_exit']==e['supervisor_exit']==c['native_exit']==0 and e['reason']is None and e['adapter_pid']==e['pid']==ad['adapter_pid']==c['adapter_pid']==b['actual_adapter_pid']
 for k in ['pid','pgid','start_identity','claim_token','argv_sha256']:assert ad[k]==c[k]==l[k]
 assert e['supervisor_pgid']==l['pgid']and e['supervisor_start_identity']==l['start_identity']and e['adapter_start_identity']==ad['adapter_start_identity']and b['runtime_node']==p['gc_node']
 sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity,group_rss
 assert process_identity(e['pid'])is None and process_identity(e['supervisor_pid'])is None and e['supervisor_pgid']not in group_rss()
 ready=doc(checked(p['compute_ready']));assert ready['key_count']==31171 and ready['input_io']['pid']==e['pid']and len(ready['commits'])==18
 for r in p['pins']:checked(r)
 return e
