"""Read current exact original launches and scope budgets; no lock, signal, prepare or numerical work."""
from pathlib import Path
from hashlib import sha256
import json,sys,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;PIPE=H.parents[1]/'本地自动流水线_2026-12-03'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
if __name__=='__main__':
 inventory=G/'ROOT_CROSS_ORPHAN_NATIVE_INVENTORY_20261204.json';rows=json.loads(inventory.read_text())['records'];plans=[]
 for row in rows:
  if row['pid']not in [33948,36859]:continue
  launch=Path(row['launch']['path']);assert pin(launch)==row['launch'];l=json.loads(launch.read_text());out=Path(l['argv'][-1]);wrapper=Path(l['argv'][-2]);pref=json.loads(wrapper.read_text());planpath=Path(pref['path']);assert pin(planpath)==pref;original=json.loads(planpath.read_text());controller=launch.parents[2];assert controller.name in ['cross26_2024_segmented_candidate_v1','cross26_2025_segmented_candidate_v1'];assert original['rss_bytes']==1<<30 and original['output_bytes']==256<<20 and original['threads']==2
  scope=H/'scopes'/str(row['pid']);scope.mkdir(parents=True);(scope/'lease').mkdir()
  paths=[inventory,launch,wrapper,planpath,controller/'runner.py',controller/'RELEASE.json',G/'fiscal29543_orphan_observer_v1/observe.py',G/'fiscal29543_orphan_observer_v1/RELEASE.json',PIPE/'scheduler_v2/state.py',PIPE/'scheduler_v2/processes.py',PIPE/'scheduler_v2/contracts.py']
  p=dict(status='PARAMETER_ONLY_CROSS_SCOPE_ORPHAN_OBSERVER_NOT_STARTED',pid=l['pid'],identity=l['identity'],launch=pin(launch),scheduler_root=str(scope/'lease'),scheduler_code=str(PIPE/'scheduler_v2'),run_lock=str(controller/'scope.lock'),rss_cap=1<<30,timeout_seconds=7200,log_cap=16<<20,output_cap=256<<20,disk_reserve=8<<30,log=str(launch.parent/'compute.log'),output=str(out.parent.parent),retained_bytes=0,output_accounting='CONSERVATIVE_ALL_SCOPE_SEGMENTS_SUBTREE_EXCLUDING_SHARED_INPUT_NPYS',pins=[pin(p)for p in paths],scope=row['scope'],no_fiscal_state_owner=True,parent_wait_available=False)
  with(scope/'PLAN.json').open('x')as f:json.dump(p,f,indent=2);f.write('\n')
  plans.append(dict(pid=p['pid'],scope=p['scope'],plan=pin(scope/'PLAN.json')))
 with(H/'PLAN.json').open('x')as f:json.dump(dict(status='TWO_CROSS_SCOPES_PARAMETERS_ONLY',scopes=plans,excluded_observation_only=[r for r in rows if r['pid']not in [33948,36859]],no_signal_to_excluded=True),f,indent=2);f.write('\n')
 print('TWO_CROSS_SCOPES_METADATA_ONLY')
