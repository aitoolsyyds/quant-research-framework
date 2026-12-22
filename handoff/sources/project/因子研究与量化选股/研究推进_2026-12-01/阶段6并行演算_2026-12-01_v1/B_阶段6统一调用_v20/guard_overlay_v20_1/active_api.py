"""Additive CODE_READY->code_manifest checksum guard; frozen V20 baseline unchanged."""
from pathlib import Path
from contextlib import contextmanager
import importlib.util,json,hashlib,sys
H=Path(__file__).resolve().parent;BASE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v20');AUTH=BASE.parents[2]/'中控/新中控接手_2026-12-01/固定接口V20已签结果消费中控采用_v1.json'
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def load(name,path):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
base=load('_B20_overlay_exact_base_api',BASE/'api.py');Registry=base.Registry;metadata_preflight=base.metadata_preflight;SCOPE=base.SCOPE

def bound_manifest(ready,expected_path):
 ref=ready['code_manifest'];path=Path(expected_path).resolve()
 if Path(ref['path']).resolve()!=path or pin(path)!=ref:raise ValueError('CODE_READY_TO_CODE_MANIFEST_EXACT_PIN')
 return json.loads(path.read_text())
@contextmanager
def exact_internal_modules():
 names=['api','dependencies','beta_adapter','fixed_reader'];old={x:sys.modules.get(x)for x in names};paths=list(sys.path)
 try:
  sys.modules['api']=base
  for name in names[1:]:sys.modules[name]=load('_B20_overlay_exact_'+name,BASE/(name+'.py'))
  yield sys.modules['fixed_reader']
 finally:
  sys.path[:]=paths
  for name,previous in old.items():
   if previous is None:sys.modules.pop(name,None)
   else:sys.modules[name]=previous

def consume_fixed(calls,*,scope,execution,beta_binding=None):
 # Purpose/source/version/role/field/unit/clock rejection precedes any data hash.
 metadata_preflight(calls,scope,beta_binding=beta_binding)
 if not execution or set(execution)!={'authorization','output_root','resume'}or execution['resume']is not False:raise ValueError('EXACT_EXECUTION_NO_REPLAY')
 ap=execution['authorization']
 if set(ap)!={'path','bytes','sha256'}or Path(ap['path']).resolve()!=AUTH or pin(AUTH)!=ap:raise ValueError('EXACT_V20_CONTROLLER_ADOPTION')
 authority=json.loads(AUTH.read_text());ready=json.loads((BASE/'CODE_READY.json').read_text())
 if authority.get('guard_addendum')!=pin(H/'CODE_READY.json')or authority.get('CODE_READY')!=pin(BASE/'CODE_READY.json'):raise ValueError('ACTIVE_OVERLAY_AND_BASE_READY_REQUIRED')
 overlay=json.loads((H/'CODE_READY.json').read_text())
 for ref in overlay['patch_code']:
  if pin(ref['path'])!=ref:raise ValueError('EXACT_OVERLAY_CODE_PIN')
 bound_manifest(ready,BASE/'code_manifest.json')
 with exact_internal_modules()as reader:return reader.consume(calls,scope,execution,beta_binding=beta_binding)
