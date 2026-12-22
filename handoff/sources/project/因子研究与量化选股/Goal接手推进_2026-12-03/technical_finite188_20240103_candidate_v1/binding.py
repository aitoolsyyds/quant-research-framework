"""Private first8-template parameter binding to original full finite188 on Jan3."""
from pathlib import Path
import ast,inspect,importlib.util,sys,time,hashlib
H=Path(__file__).resolve().parent;SOURCE=H.parent/'technical_finite_first8_preparation_v1/recover.py'

def bound():
 spec=importlib.util.spec_from_file_location('_frozen_finite188_template',SOURCE);old=importlib.util.module_from_spec(spec);sys.modules[spec.name]=old;spec.loader.exec_module(old);ns=dict(vars(old),HERE=H,time=time);proof={}
 # Clone every helper into a shared private namespace, then replace only two exact context lines.
 from types import FunctionType
 for name,value in vars(old).items():
  if isinstance(value,FunctionType)and value.__globals__ is vars(old):
   f=FunctionType(value.__code__,ns,value.__name__,value.__defaults__,value.__closure__);f.__kwdefaults__=value.__kwdefaults__;ns[name]=f
 for name in ['context','prepare','compute']:
  source=inspect.getsource(getattr(old,name));changed=source
  edits=[]
  def replace(a,b,count=1):
   nonlocal changed
   assert changed.count(a)==count,'EXACT_PARAMETER_SITE:'+a;changed=changed.replace(a,b);edits.append((a,b))
  if name=='context':
   replace("assert shared[:8]==plan['sources'] and not set(plan['sources']).intersection(rec),'EXACT_FIRST8_ORIGINAL_EFFECTIVE_ORDER'", "finite=[s for s in allids if s not in rec]\n assert finite==plan['sources'] and len(finite)==len(set(finite))==188 and not set(finite).intersection(rec),'EXACT_FULL_FINITE188_ORIGINAL_ORDER'")
  if name=='prepare':
   replace('FIRST8_ORIGINAL_API_SUBSET_PREPARE0_NO_FACTOR','FINITE188_ORIGINAL_API_PREPARE0_NO_FACTOR')
  if name=='compute':
   replace('finite8.109467.20240102','finite188.109467.20240103')
   replace("def record(stage,sid,count=None,error=None):","def record(stage,sid,count=None,error=None,elapsed=None):")
   replace("dict(stage=stage,source_id=sid,returned_rows=count,error=error,pid=os.getpid(),rss=observe.current_rss())","dict(stage=stage,source_id=sid,returned_rows=count,error=error,pid=os.getpid(),rss=observe.current_rss(),at_monotonic=time.monotonic(),elapsed_seconds=elapsed)")
   replace("record('source_enter',sid)","started=time.monotonic();record('source_enter',sid)")
   replace("record('source_error',sid,error=type(exc).__name__)","record('source_error',sid,error=type(exc).__name__,elapsed=time.monotonic()-started)")
   replace("record('source_return',sid,count=len(answer))","record('source_return',sid,count=len(answer),elapsed=time.monotonic()-started)")
   replace('FINITE_FIRST8_NATIVE_API_EXACT_GROUP_AND_ORIGINAL1_SMA_SAMPLE0_PARTIAL_ONLY','FINITE188_NATIVE_API209_AND_ORIGINAL1_SMA_PARTIAL265_ONLY')
   replace('other7_sources_not_independently_arithmetic_recomputed','other187_sources_not_independently_arithmetic_recomputed')
   replace('before_original_finite8','before_original_finite188');replace('after_original_finite8','after_original_finite188')
  restored=changed
  for a,b in reversed(edits):assert restored.count(b)==1;restored=restored.replace(b,a)
  assert ast.dump(ast.parse(restored),include_attributes=False)==ast.dump(ast.parse(source),include_attributes=False),'EXACT_REVERSE_PRIVATE_PARAMETER_AST'
  def mathcalls(text):
   return [ast.dump(n,include_attributes=False)for n in ast.walk(ast.parse(text))if isinstance(n,ast.Call)and(ast.unparse(n.func)in ['batch.NativePrefix','original_evaluate','core.validate_rows','qa.original_visit','visitor']or isinstance(n.func,ast.Attribute)and n.func.attr=='rows')]
  assert mathcalls(changed)==mathcalls(source),'ORIGINAL_MATH_VALIDATOR_SAMPLE_CALLS_UNCHANGED';exec(compile(changed,str(SOURCE)+':PRIVATE_FINITE188_JAN3_PARAMETERS','exec'),ns);proof[name]=dict(reverse_ast_exact=True,original_math_calls_equal=True,sites=len(edits))
 return ns,dict(source_sha256=hashlib.sha256(SOURCE.read_bytes()).hexdigest(),functions=proof,original_NativePrefix_QLIB_and_core_code_not_modified=True)
