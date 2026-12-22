"""Only end-of-native cyclic garbage collection. No formula/plan/codec changes.
Candidate only: no invocation of real factory/engine during preparation.
"""
from pathlib import Path
from functools import wraps
from types import CodeType
import gc,hashlib,json
H=Path(__file__).resolve().parent

def collected_generator(original,events):
 @wraps(original)
 def wrapper(*args,**kwargs):
  source=original(*args,**kwargs);completed=False
  try:
   # Yield the same objects, in the same order, without copying or inspection.
   yield from source
   completed=True
  finally:
   source.close()
   del source
   # All native generator frames are now closed. Only unreachable previous
   # Prepared/MonthView cycles are eligible; live encoder rows remain rooted.
   collected=gc.collect(2)
   events.append(dict(boundary='ORIGINAL_NATIVE_GENERATOR_CLOSED',completed=completed,collected_unreachable=collected,garbage_objects=len(gc.garbage)))
 return wrapper

def install(runner,events):
 """Wrap original calculation_engine factory only after its frozen code check.
 events must be a caller-owned list. Original modules and files remain unchanged.
 """
 ref=json.loads((H/'SOURCE_EVIDENCE.json').read_text())['original_runner']
 raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256']
 original=runner.calculation_engine
 expected,=[c for c in compile(raw,ref['path'],'exec').co_consts if isinstance(c,CodeType)and c.co_name=='calculation_engine']
 assert original.__code__==expected,'ORIGINAL_FACTORY_CODE_OBJECT_DRIFT'
 assert Path(original.__code__.co_filename).resolve()==Path(ref['path'])and runner.LAUNCHER_SHA==ref['sha256']
 assert not getattr(original,'_lifecycle_wrapped',False),'LIFECYCLE_DOUBLE_INSTALL'
 @wraps(original)
 def factory(*args,**kwargs):
  engine=original(*args,**kwargs)
  engine.calculate=collected_generator(engine.calculate,events)
  return engine
 factory._lifecycle_wrapped=True
 runner.calculation_engine=factory
 return dict(original_runner=ref,lifecycle_patch_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),change='GENERATOR_CLOSE_THEN_GC_ONLY_NO_NUMERICAL_ROW_TRANSFORM',new_formula=False,proof_required='INDEPENDENT_ORIGINAL_EXPECTED_AND_FULL_STRUCTURE_AFTER_REAL_EXECUTION')
