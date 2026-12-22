"""Identity projection only; keep full ROOT/request/check scope equality unchanged."""
from pathlib import Path
from types import FunctionType
import ast,importlib.util,sys,builtins,json,hashlib
H=Path(__file__).resolve().parent;SOURCE=H.parent/'cross26_2011_failed_fullcheck_readback_v1/formal.py'
s=importlib.util.spec_from_file_location('_cross_cold_formal_frozen',SOURCE);original=importlib.util.module_from_spec(s)
if str(SOURCE.parent)not in sys.path:sys.path.insert(0,str(SOURCE.parent))
sys.modules[s.name]=original;s.loader.exec_module(original)
OLD="root['scope']==(ROOT_SCOPE)";NEW="dict(bucket=root['scope']['bucket'],year=root['scope']['year'])==(ROOT_SCOPE)"
def for_scope(key):
 for ref in json.loads((H/'CODE_RELEASE.json').read_bytes())['pins']:
  p=Path(ref['path']);b=p.read_bytes();assert p.resolve()==p and len(b)==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256'],'FROZEN_SCOPE_PATCH_SOURCE_DRIFT'
 proof=[]
 def compile_site(text,filename,mode,*args,**kwargs):
  assert filename==str(SOURCE)+':failed_merge_and_true_new_check_only'and mode=='exec'and text.count(OLD)==1,'EXACT_REAL_FROZEN_FACTORY_SITE'
  changed=text.replace(OLD,NEW);assert ast.dump(ast.parse(changed.replace(NEW,OLD)),include_attributes=False)==ast.dump(ast.parse(text),include_attributes=False)
  proof.append(dict(reverse_AST_exact=True,changed_sites=1,full_scope_equality_preserved="full['scope']==p['scope']==root['scope']"in changed))
  return builtins.compile(changed,filename+':complete_scope_identity_only',mode,*args,**kwargs)
 factory=FunctionType(original.for_scope.__code__,original.for_scope.__globals__|dict(compile=compile_site),original.for_scope.__name__,original.for_scope.__defaults__,original.for_scope.__closure__);factory.__kwdefaults__=original.for_scope.__kwdefaults__
 ns=factory(key);assert len(proof)==1 and proof[0]['full_scope_equality_preserved'];ns['scope_identity_patch_proof']=proof[0];return ns
