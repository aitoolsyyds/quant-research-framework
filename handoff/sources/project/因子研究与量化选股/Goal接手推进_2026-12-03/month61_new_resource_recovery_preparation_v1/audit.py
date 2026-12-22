"""Read-only current failed-lane checkpoints; no formula, retry or ledger writes."""
from pathlib import Path
import json,hashlib,datetime
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'month61_fresh571_parallel_v1';GC=G/'month61_gc_execution_v1';OLD=G/'month61_remaining_native'
def doc(p):return json.loads(p.read_bytes())
def pin(p):
 h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);n+=len(b)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def checked(r):assert pin(Path(r['path']))==r
rows=[]
for job in doc(Q/'PLAN.json')['jobs']:
 s=job['scope'];failed=GC/'native_runs'/s/'TERMINAL_FAILED.json'
 if s in {'month61.26.2010','month61.27.2017','month61.32.2013'}:continue
 if not failed.exists():continue
 out=OLD/'runs'/s;plan=doc(out/'plan.json');parts=[(f'{label}_{x["sequence"]:02d}',x)for label in ['H1','H2']for x in plan['phase_keys'][label]['microbatches']];got=[];refs=[pin(failed),pin(out/'plan.json')]
 for name,part in parts:
  cp=out/'baseline'/name/'commit.json'
  if not cp.exists():continue
  c=doc(cp);assert c['keys']==part['keys']and c['complete_wire_match']is True and c['key_sha256']==part['expected_canonical_key_sha256']
  refs.append(pin(cp))
  for r in c['files'].values()if isinstance(c['files'],dict)else c['files']:checked(r);refs.append(r)
  for r in c['coordinate_pins']:checked(r);refs.append(r)
  got.append(dict(part=name,keys=c['keys'],commit=pin(cp)))
 assert [x['part']for x in got]==[x[0]for x in parts[:len(got)]]
 ex=[]
 for ep in sorted((OLD/'native_state/attempts'/s).glob('*-*/exit.json')):
  e=doc(ep);ex.append({k:e.get(k)for k in ['phase','attempt','native_exit','reason','wall_seconds','peak_group_rss_sampled']});refs.append(pin(ep))
 total=sum(x[1]['keys']for x in parts);retained=sum(x['keys']for x in got);assert total==job['keys']
 rows.append(dict(scope=s,target_keys=total,retained_keys=retained,remaining_keys=total-retained,original_parts=len(parts),retained_parts=got,remaining_parts=len(parts)-len(got),next_original_part=parts[len(got)][0],exits=ex,pending_dirs=[str(p)for p in(out/'baseline').glob('*pending*')],budget=dict(total_compute_seconds=3600,prior_actual_compute_seconds=sum(e['wall_seconds']for e in ex if e['phase']=='compute'),check_separate_seconds=3600),candidate='Reuse proven one-original-part process boundary with explicit scope/node/old_failure+initial-prefix bindings; final original fullcheck. No blanket runtime reuse.',constraints=['scope lease must be unowned','old actual exits and process identities must be rechecked before launch','all retained payload/coordinate pins preserved','original math/window/cache lifecycle/caps unchanged','first part bounded before autonomous remaining parts','do not modify active four lanes or official ledger'],refs=refs))
result=dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),status='FAILED_SCOPES_READONLY_SNAPSHOT_NO_RETRY',jobs=rows,qualification='payload hash/key registration checked; retained results not final independently accepted yet',scope_plan=pin(Q/'PLAN.json'));(H/'AUDIT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps([{k:r[k]for k in ['scope','target_keys','retained_keys','remaining_keys','original_parts','remaining_parts','next_original_part']}for r in rows]))
