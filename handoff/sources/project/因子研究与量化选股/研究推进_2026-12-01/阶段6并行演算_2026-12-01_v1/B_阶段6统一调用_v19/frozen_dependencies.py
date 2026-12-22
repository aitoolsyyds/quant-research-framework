"""Exact existing B15 modules; restore import path and api alias even on failure."""
from pathlib import Path
from contextlib import contextmanager
from functools import lru_cache
import json,hashlib,sys,importlib.util
H=Path(__file__).resolve().parent

def load(name,key):
 ref=json.loads((H/'frozen_dependencies.json').read_text())[key];p=Path(ref['path']);b=p.read_bytes()
 if len(b)!=ref['bytes']or hashlib.sha256(b).hexdigest()!=ref['sha256']:raise ValueError('EXACT_FROZEN_DEPENDENCY_PIN')
 spec=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m)
 if Path(m.__file__).resolve()!=p.resolve():raise ValueError('EXACT_DEPENDENCY_MODULE_PATH')
 return m
@lru_cache(maxsize=1)
def get_api():return load('_B19_exact_B15_api','api.py')
@contextmanager
def scoped_api_alias():
 paths=list(sys.path);previous=sys.modules.get('api');sys.modules['api']=get_api()
 try:yield
 finally:
  sys.path[:]=paths
  if previous is None:sys.modules.pop('api',None)
  else:sys.modules['api']=previous
@lru_cache(maxsize=1)
def get_row_builder():
 with scoped_api_alias():
  binding=load('_B19_exact_B15_worker_binding','worker_binding.py')
  return binding.current_worker('_B19_exact_frozen_row_builder')
