"""The only worker resolver for new B shared helpers: exact local file and SHA.
Never use Python search-path resolution for executable worker modules.
"""
from pathlib import Path
import importlib.util,json,sys
from api import H,checked

def current_worker(name):
 ref=json.loads((H/'worker_binding.json').read_text());expected=(H/'worker.py').resolve()
 if Path(ref['path']).resolve()!=expected:raise ValueError('CURRENT_WORKER_EXACT_PATH_REQUIRED')
 checked(ref);spec=importlib.util.spec_from_file_location(name,expected);module=importlib.util.module_from_spec(spec);sys.modules[name]=module;spec.loader.exec_module(module)
 if Path(module.__file__).resolve()!=expected:raise ValueError('CURRENT_WORKER_ACTUAL_MODULE_ORIGIN')
 module.__B_WORKER_BINDING__=ref
 return module
