"""Preserve the failed first check and accept its real second attempt plus three fresh years."""
from pathlib import Path
import ast,json,hashlib,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;PIPE=GOAL.parent/'本地自动流水线_2026-12-03'
release=json.loads((HERE/'RELEASE.json').read_bytes())
for ref in release['pins']:
 path=Path(ref['path']);raw=path.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],'POSTING_RELEASE_DRIFT'
source=GOAL/'month61_native_posting_v3/post.py';spec=importlib.util.spec_from_file_location('_mixed_retry_original_collector',source);original=importlib.util.module_from_spec(spec);spec.loader.exec_module(original);v=original.v;S=original.S
old=GOAL/'month61_overlay_native_v1';new=GOAL/'month61_overlay_native_v2';first='month61.27.2024'
raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='verify');function=ast.get_source_segment(raw,node)
a="assert row['route']=='WAIT_B101_EXPECTATION_AND_ADOPTION' and row['overlay_keys']==0 and not row['official_receipts']";z="assert (bucket,year) in {(27,2024),(27,2025),(30,2024),(30,2025)} and row['route']=='HELD_OVERLAY_ORDINARY_INPUT' and row['overlay_keys'] in {366,488,732} and not row['official_receipts']";assert function.count(a)==1;function=function.replace(a,z)
namespace=vars(original).copy();exec(compile(function,str(source)+':four_mixed_routes','exec'),namespace);fresh=namespace['verify']
retry=function
changes={"node_path=home/(scope+'.native_plan.json')":"node_path=home/(scope+'.check_retry_plan.json')", "folder/'check-001/receipt.json'":"folder/'check-002/receipt.json'", "folder/(phase+'-001/exit.json')":"folder/(phase+('-002/exit.json' if phase=='check' else '-001/exit.json'))", "e['attempt']==1":"e['attempt']==(2 if phase=='check' else 1)"}
for a,z in changes.items():assert retry.count(a)==1,a;retry=retry.replace(a,z)
ns=vars(original).copy();exec(compile(retry,str(source)+':separate_actual_check002','exec'),ns);retried=ns['verify']

def one(scope,axis):
 if scope!=first:return fresh(new,scope,axis)
 node_path=old/(scope+'.check_retry_plan.json');node=json.loads(node_path.read_bytes());ref=node['check_retry']['original_node'];original.verify_pin(ref);assert ref['path']==str(old/(scope+'.native_plan.json')) and node['check_retry']['original_calculation_identity']==node['identity']
 failed_path=original.verify_pin(node['check_retry']['original_check_failed']);failed=json.loads(failed_path.read_bytes());assert failed['native_exit']==1 and failed['phase']=='check' and failed['attempt']==1
 record=retried(old,scope,axis);record['separate_check_retry']=dict(check_attempt=2,original_failed_check=node['check_retry']['original_check_failed'],original_calculation_node=ref,check_node=original.pin(node_path),compute_repeated=False,effects=False)
 return record

def records():
 inv,_=S.doc(S.INVENTORY,S.INV_SHA);axis={(r['bucket'],r['year']):r for r in inv['rows']};posted={s for line in S.snapshot(S.CTL)['raw'][v.L.EVENTS].splitlines() for s in json.loads(line).get('slots',[])};out=[]
 jobs=json.loads((new/'PLANS_READY.json').read_bytes())['jobs'];scopes={first}|{j['scope'] for j in jobs};assert len(scopes)==4
 for scope in sorted(scopes):
  home=old if scope==first else new;attempt='check-002' if scope==first else 'check-001';folder=home/'native_state/attempts'/scope/attempt
  if scope not in posted and (folder/'receipt.json').is_file() and (folder/'exit.json').is_file():out.append(one(scope,axis))
 return out
if __name__=='__main__':
 found=records();print(json.dumps(dict(eligible=[r['scope'] for r in found],keys=sum(r['formal_keys'] for r in found),official_write=False),ensure_ascii=False))
