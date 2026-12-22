"""Read-only current orphan binding; writes only this new observer candidate metadata."""
from pathlib import Path
from hashlib import sha256
import importlib.util,json,sys,time
H=Path(__file__).resolve().parent;REC=H.parent/'fiscal201606_201607_recovery_v1';PIPE=H.parents[1]/'本地自动流水线_2026-12-03'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
if __name__=='__main__':
 launch=REC/'native/fiscal162.201606.201607/compute.launch.json';l=json.loads(launch.read_text());ctl=json.loads((REC/'RECOVERY_PLAN.json').read_text());record=ctl['tasks']['fiscal162.201606.201607'];retained=sum(r['bytes']+sum(f['bytes']for f in json.loads(Path(r['path']).read_text())['files'].values())for refs in record['retained'].values()for r in refs.values())
 paths=[launch,REC/'RELEASE.json',REC/'CODE_RELEASE.json',REC/'RECOVERY_PLAN.json',H.parent/'fiscal_partial_recovery/supervise.py',PIPE/'scheduler_v2/state.py',PIPE/'scheduler_v2/processes.py',PIPE/'scheduler_v2/contracts.py']
 plan=dict(status='EXACT_ORPHAN_OBSERVER_PREPARED_NOT_STARTED',pid=29543,identity=l['identity'],launch=pin(launch),scheduler_root=str(PIPE/'runtime/state'),run_lock=str(REC/'RUN.lock'),rss_cap=l['rss_cap'],timeout_seconds=7200,log_cap=16<<20,output_cap=256<<20,disk_reserve=8<<30,log=str(REC/'native/fiscal162.201606.201607/compute.log'),output=record['new_output'],retained_bytes=retained,pins=[pin(p)for p in paths],original_parent_wait_unavailable=True,no_recompute=True)
 with(H/'PLAN.json').open('x')as f:json.dump(plan,f,indent=2);f.write('\n')
 print(json.dumps(dict(status=plan['status'],pid=29543,retained_bytes=retained,no_lock_acquired=True)))
