"""Accept only the exact25 newly executed legacy scopes through the shared transaction."""
from pathlib import Path
import ast,json,hashlib,importlib.util,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;HOME=GOAL/'month61_overlay_native_v1'
source=GOAL/'month61_native_posting_v3/post.py'
release=json.loads((HERE/'RELEASE.json').read_bytes())
for ref in release['pins']:
 p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],'COLLECTOR_RELEASE_DRIFT'
spec=importlib.util.spec_from_file_location('_original_native_month_collector',source);original=importlib.util.module_from_spec(spec);spec.loader.exec_module(original)
PIPE=original.PIPE;S=original.S;v=original.v
plans=json.loads((HOME/'PLANS_READY.json').read_bytes());jobs={j['scope']:j for j in plans['jobs']}
assert set(jobs)=={'month61.27.2024','month61.27.2025','month61.30.2024','month61.30.2025'} and sum(j['keys'] for j in jobs.values())==126331
raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='verify');function=ast.get_source_segment(raw,node)
old="assert row['route']=='WAIT_B101_EXPECTATION_AND_ADOPTION' and row['overlay_keys']==0 and not row['official_receipts']"
new="assert scope in ALLOWED and home==HOME and row['route']=='HELD_OVERLAY_ORDINARY_INPUT' and row['legacy_start_evidence'] is None and row['overlay_keys'] in {366,488,732} and not row['official_receipts']"
assert function.count(old)==1;function=function.replace(old,new)
namespace=vars(original)|dict(ALLOWED=set(jobs),HOME=HOME);exec(compile(function,str(source)+':exact_four_mixed_route_only','exec'),namespace)
verify=namespace['verify']

def records():
 inv,_=S.doc(S.INVENTORY,S.INV_SHA);axis={(r['bucket'],r['year']):r for r in inv['rows']};posted={s for line in S.snapshot(S.CTL)['raw'][v.L.EVENTS].splitlines() for s in json.loads(line).get('slots',[])};out=[]
 for scope,job in jobs.items():
  original.verify_pin(job['plan'])
  receipt=HOME/'native_state/attempts'/scope/'check-001/receipt.json'
  if scope not in posted and receipt.is_file() and (receipt.parent/'exit.json').is_file():out.append(verify(HOME,scope,axis))
 return out
if __name__=='__main__':
 r=records();print(json.dumps(dict(eligible=[x['scope'] for x in r],keys=sum(x['formal_keys'] for x in r),official_write=False),ensure_ascii=False))
