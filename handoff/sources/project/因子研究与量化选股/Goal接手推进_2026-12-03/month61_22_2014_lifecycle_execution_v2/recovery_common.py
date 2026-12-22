"""Pinned runtime/logical identity bridge; read-only preparation helpers."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent;PIPE=B/'本地自动流水线_2026-12-03';OLD=G/'month61_remaining_native';CAND=G/'month61_22_2014_lifecycle_candidate_v1';ID='month61.22.2014';STATE=OLD/'native_state';OUT=OLD/'runs'/ID

def need(v,m):
 if not v:raise ValueError(m)
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):
 # Registered interpreter is a supported symlink, source aliases are not.
 p=Path(r['path']);a=pin(p);need(a['bytes']==r['bytes']and a['sha256']==r['sha256'],'PIN_DRIFT:'+str(p));need(str(p)==a['path']or p==B.parent/'.venv-qlib/bin/python','NONCANONICAL_SOURCE');return p

def save(p,d):
 with Path(p).open('x')as f:json.dump(d,f,ensure_ascii=False,allow_nan=False,indent=2)
 return pin(p)
def digest(d):return hashlib.sha256((json.dumps(d,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)+'\n').encode()).hexdigest()
def verify():
 release=doc(H/'RELEASE.json')
 for r in release['pins']:checked(r)
 node=doc(H/'RECOVERY_NODE.json');old=doc(OLD/(ID+'.native_plan.json'))
 need(node['logical_task_identity']==old['identity']and node['task']['id']==ID and node['identity']==digest(node['runtime_binding']),'EXACT_RUNTIME_LOGICAL_MAPPING')
 need(node['runtime_binding']['task']==node['task']and node['runtime_binding']['original_node']==pin(OLD/(ID+'.native_plan.json')),'RUNTIME_COMMAND_AND_ORIGINAL_NODE')
 need(node['work_resource']==old['work_resource']and node['check_resource']==old['check_resource'],'ORIGINAL_RESOURCE_LIMITS')
 return node,old

def preflight():
 node,old=verify();failure=doc(OLD/(ID+'.native_run/COMPUTE_WAIT.json'))
 need(failure['native_exit']==-15 and failure['reason']=='WORKER_GROUP_RSS_CAP'and failure['attempt']==1,'OLD_FAILURE_PRESERVED')
 scope=doc(OUT/'scope.json');need(scope['task_id']==ID and scope['task_identity']==old['identity'],'ORIGINAL_OUTPUT_LOGICAL_SCOPE')
 evidence=doc(CAND/'SOURCE_EVIDENCE.json');keys=0
 for c in evidence['retained_commits']:
  for r in c['pins']:checked(r)
  keys+=c['keys']
 need(keys==3599 and sorted(p.name for p in (OUT/'baseline').iterdir())==['H1_01','H1_02'],'EXACT3599_ORIGINAL_COMMIT_PREFIX')
 need(not(STATE/'attempts'/ID/'compute-002').exists()and not(STATE/'attempts'/ID/'check-002').exists()and not(OUT/'producer_attempts/002').exists(),'ATTEMPT2_ALREADY_EXISTS_NO_OVERWRITE')
 pending=[str(p)for p in OUT.glob('H1_03_pending_*')];need(pending==[x['path']for x in evidence['pending_unaccepted']],'PENDING_SITE_CHANGED')
 return dict(status='PREPARED_REAL_CHECKPOINT_INDEX2_NO_NATIVE_STARTED',logical_scope=ID,runtime_identity=node['identity'],logical_identity=old['identity'],retained_committed_keys=keys,pending_unaccepted=pending,original_expected_ready=evidence['original_expected_ready'],original_failure=pin(OLD/(ID+'.native_run/COMPUTE_WAIT.json')),compute_rss_cap=node['work_resource']['rss_bytes'],check_rss_cap=node['check_resource']['rss_bytes'],official_write=False,native_started=False)
