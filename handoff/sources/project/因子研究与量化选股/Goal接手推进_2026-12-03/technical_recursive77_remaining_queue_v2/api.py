"""Freeze control metadata before numeric scope; callbacks stat immutable paths only."""
from pathlib import Path
from types import FunctionType
from dataclasses import dataclass
import importlib.util,json,hashlib,shutil
H=Path(__file__).resolve().parent;G=H.parent;V1=G/'technical_recursive77_remaining_queue_v1'
s=importlib.util.spec_from_file_location('_frozen_recursive77_v1_api',V1/'api.py');BASE=importlib.util.module_from_spec(s);__import__('sys').modules[s.name]=BASE;s.loader.exec_module(BASE)
for n,v in vars(BASE).items():
 if not n.startswith('__')and n not in ['H','G','HERE','GOAL','control','annual_guard','preflight','bound']:globals()[n]=v
H=Path(__file__).resolve().parent;G=H.parent;HERE=H;GOAL=G

def clone(fn,extra):return FunctionType(fn.__code__,fn.__globals__|extra,fn.__name__,fn.__defaults__,fn.__closure__)
control=clone(BASE.control,dict(H=H))
selection=clone(BASE.selection,dict(H=H))

@dataclass(frozen=True)
class BudgetMetadata:
 scope_id:str
 master_pin:tuple
 roots:tuple
 adopted_payloads:tuple
 output_cap:int
 disk_reserve:int

def freeze_budget(p):
 # This function must run before original C131 public.session; no readlist expansion.
 release=doc(H/'RELEASE.json');ref=next(r for r in release['pins']if r['path']==str(H/'PLAN.json'));raw=(H/'PLAN.json').read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256'],'PRE_SCOPE_MASTER_PIN';master=json.loads(raw);assert next(b for b in master['blocks']if b['id']==p['id'])==p,'EXACT_SCOPE_CONTROL_SNAPSHOT'
 payloads=[]
 for r in master['adopted_payloads']:
  checked(r);payloads.append((Path(r['path']),r['bytes'],r['sha256']))
 roots=(H,V1,FINITE,OLD,G/'technical_block248_composite_assembly_v1',G/'technical_recursive_20240102_preparation_v1',G/'technical_finite_remaining_queue_v1',G/'technical_finite188_20240103_candidate_v1',G/'technical_finite_date_queue_v1',G/'technical_finite_first8_preparation_v1')
 return BudgetMetadata(p['id'],(ref['path'],ref['bytes'],ref['sha256']),roots,tuple(payloads),256<<20,int(p['disk_reserve']))

def stat_budget(snapshot):
 # No doc/read_bytes/read_text/import/hash or control-file content inside numeric scope.
 files={str(f.resolve()):f.stat().st_size for root in snapshot.roots for f in root.rglob('*')if f.is_file()and'__pycache__'not in f.parts}
 for path,expected_bytes,sha in snapshot.adopted_payloads:
  size=path.stat().st_size;assert size==expected_bytes,'ADOPTED_PAYLOAD_STAT_DRIFT';files[str(path)]=size
 total=sum(files.values());assert total<=snapshot.output_cap and shutil.disk_usage(snapshot.roots[0]).free>=snapshot.disk_reserve,'ONE_SHARED_ANNUAL256_OR_DISK_RESERVE';return total

def frozen_guard(snapshot):
 def guard(p):
  assert p['id']==snapshot.scope_id,'EXACT_FROZEN_BUDGET_SCOPE';return stat_budget(snapshot)
 guard.budget_metadata=snapshot
 return guard

def annual_guard(p):return stat_budget(freeze_budget(p))
preflight=clone(BASE.preflight,dict(H=H,control=control,annual_guard=annual_guard))

def bound(scope):
 p=doc(Path(scope)/'PLAN.json');snapshot=freeze_budget(p);ns,proof=BASE.bound(scope);ns['guard']=frozen_guard(snapshot);ns['selection']=selection
 # Original compute/storage code objects are retained; only their preloaded callback differs.
 proof['budget_callback']=dict(pre_scope_pinned_immutable_metadata=True,numeric_scope_content_reads=0,public_readlist_unchanged=True,failed_v1_outputs_in_same_budget=True)
 return ns,proof
