"""One generic runtime/logical bridge for the ROOT-frozen627-scope manifest."""
from pathlib import Path
import hashlib,json
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent;PIPE=B/'本地自动流水线_2026-12-03';OLD=G/'month61_remaining_native';STATE=OLD/'native_state';CAND=G/'month61_22_2014_lifecycle_candidate_v1';AUDIT=G/'month61_gc_continuation_scope_audit_v1/SCOPE_AUDIT.json'
def need(v,m):
 if not v:raise ValueError(m)
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256()
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=p.stat().st_size,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):
 p=Path(r['path']);a=pin(p);need(a['bytes']==r['bytes']and a['sha256']==r['sha256'],'PIN_DRIFT:'+str(p));need(str(p)==a['path']or p==B.parent/'.venv-qlib/bin/python','CANONICAL_SOURCE');return p
def save(p,d):
 with Path(p).open('x')as f:json.dump(d,f,ensure_ascii=False,allow_nan=False,indent=2)
 return pin(p)
def digest(d):return hashlib.sha256((json.dumps(d,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)+'\n').encode()).hexdigest()
def verify_code():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 for r in doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 audit=doc(AUDIT);need(audit['status']=='EXACT_REMAINING_MONTH61_SCOPE_RECONCILES_TO_FULL_FORMAL_AXIS'and audit['scope_count']==627 and audit['keys']==18272428 and audit['fresh_scopes']==626 and not audit['already_posted_overlap'],'EXACT_ROOT627_SCOPE')
 return doc(H/'NODE_MANIFEST.json')
def job(scope):
 manifest=verify_code();record,=[r for r in manifest['jobs']if r['scope']==scope];node=doc(checked(record['node']));old=doc(checked(node['runtime_binding']['original_node']))
 need(node['identity']==digest(node['runtime_binding'])and node['runtime_binding']['task']==node['task']and node['logical_task_identity']==old['identity'],'EXPLICIT_RUNTIME_LOGICAL_BINDING')
 need(node['runtime_binding']['code_release']==pin(H/'CODE_RELEASE.json')and node['runtime_binding']['mode']==node['mode']and node['runtime_binding']['attempt']==node['attempt'],'CURRENT_CODE_AND_NATIVE_MODE_BINDING')
 need((node['mode'],node['attempt'],node['retained_keys'])==(('checkpoint',2,3660)if scope=='month61.22.2019'else('fresh',1,0)),'EXACT_SCOPE_RESUME_PROTOCOL')
 need(node['work_resource']==old['work_resource']and node['check_resource']==old['check_resource'],'UNCHANGED_RESOURCE_LIMITS');return node,old
def output(scope):return OLD/'runs'/scope
