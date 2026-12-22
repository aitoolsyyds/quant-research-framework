"""Source/code metadata revision only. Refuses after any actual dispatch."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;V=G/'momvol_own_filter_v2';FIRST=G/'momvol_own_filter_execution_v2'
def pin(p):
 h=hashlib.sha256()
 with Path(p).open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(p),bytes=Path(p).stat().st_size,sha256=h.hexdigest())
def main():
 assert not(H/'attempts').exists()and not(H/'native').exists()and not(H/'runs').exists(),'NO_BINDING_REBUILD_AFTER_DISPATCH'
 keys=[[r['native'],r['month']]for r in json.loads((V/'PRESPECIFIED_00.json').read_text())['coordinates']];records=[]
 for r in json.loads((V/'INPUT_PLAN.json').read_text())['records']:
  b=r['bucket'];reuse=keys if b==0 else[];new=r['targets']-len(reuse);records.append(dict(bucket=b,keys=r['targets'],new_keys=new,reused_keys=reuse,scope=r['scope'],batch_counts=[min(1000,new-i)for i in range(0,new,1000)]))
 (H/'PLAN.json').write_text(json.dumps(dict(status='PREPARED_FULL_SCOPE_EXACT12_REUSE_WAIT_ROOT_REVIEW',revision=2,keys=489677,new_keys=489665,reused_keys=12,buckets=records),indent=2))
 paths=list(H.glob('*.py'))+[H/'README.md',H/'PLAN.json',V/'RELEASE.json',V/'INPUT_PLAN.json',V/'UPPER_ORIGINS.json',FIRST/'work.py',FIRST/'domains.py',FIRST/'RELEASE.json',FIRST/'ROOT_ACCEPTANCE.json',FIRST/'PREPARED.json',FIRST/'EXPECTED_READY.json',FIRST/'PRODUCED.json',FIRST/'CHECK.json',G/'momrev_own_null_queue_v1/evidence.py',G/'fiscal_partial_recovery/supervise.py',G/'other4_monthly_preparation_v1/EXISTING_PREFIX_INTEGRITY.json']+[Path(r['path'])for r in json.loads((V/'RELEASE.json').read_text())['pins']]
 (H/'RELEASE.json').write_text(json.dumps(dict(status='FULL_OWN_BOUND_PREPARATION_REVIEW_NOT_STARTED',revision=2,pins=[pin(p)for p in dict.fromkeys(paths)]),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
