"""Exact small public modules, scoped aliases; no data payload import."""
from pathlib import Path
from contextlib import contextmanager
from functools import lru_cache
import importlib.util,sys,json,hashlib
H=Path(__file__).resolve().parent;N=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')

def load(name,path):
 p=Path(path);spec=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m)
 if Path(m.__file__).resolve()!=p.resolve():raise ValueError('EXACT_MODULE_PATH')
 return m
@contextmanager
def scoped_imports(folder,aliases=()):
 saved=list(sys.path);old={k:sys.modules.get(k)for k in aliases};sys.path.insert(0,str(folder))
 try:yield
 finally:
  sys.path[:]=saved
  for k,v in old.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v
@lru_cache(maxsize=1)
def d24_codec():
 folder=N/'B_阶段6统一调用_v19'
 with scoped_imports(folder,['frozen_dependencies','declared_numeric']):
  sys.modules['frozen_dependencies']=load('_B20_exact_B19_dependencies',folder/'frozen_dependencies.py');sys.modules['declared_numeric']=load('_B20_exact_B19_decimal',folder/'declared_numeric.py');return load('_B20_exact_B19_typed_api',folder/'typed_api.py')
@lru_cache(maxsize=1)
def feature_types():
 dep=load('_B20_exact_types_provider',N/'B_阶段6统一调用_v19/frozen_dependencies.py');return dep.get_api().types()
@lru_cache(maxsize=1)
def output_writer():return load('_B20_exact_v18_output_writer',N/'B_阶段6统一调用_v18/output_handling.py')

def stage5_beta_guard():
 from dataclasses import asdict
 contract=json.loads((N/'A_市场历史共享输入_v16/contract.json').read_text());path=Path(contract['stage5_reader'])
 with scoped_imports(path.parent):
  module=load('_B20_exact_current_Stage5',path);reader=module.Stage5Reader();identity=reader.guard_identity();decision=reader.read_for_use('OSAP:2026.10:BetaTailRisk','daily_ret',purpose='stage6_numeric_validation',**identity,binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=contract['stage5_approval'])
 if not decision.allowed:raise ValueError('ORIGINAL_STAGE5_BETA_ROLE_REJECT')
 return asdict(decision)

def stage5_other_guard(case,sources):
 folder=N/'B_阶段6统一调用_v15'
 with scoped_imports(folder,['api','new8_guards']):
  dep=load('_B20_exact_B19_guard_deps',N/'B_阶段6统一调用_v19/frozen_dependencies.py');sys.modules['api']=dep.get_api();module=load('_B20_exact_B15_guards',folder/'new8_guards.py')
  return module.require({'D24_TYPED_V19':'D24_SHARED_NATIVE_COHORT_INDEX','HT_V17':'HT_MAMA_SHARED_FULL_STATE_V19','D26_FIXED':'D26_SHARED_MONTHLY_TARGET_CONTEXT'}[case],sources)
