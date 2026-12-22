"""Explicit single-family module binding; no numeric I/O or formula copy."""
from pathlib import Path
import hashlib,types,sys
def bind(api,pin):
 raw=Path(pin['path']).read_bytes()
 if len(raw)!=pin['bytes']or hashlib.sha256(raw).hexdigest()!=pin['sha256']:raise ValueError('EXACT_ADOPTED_HISTORY_CLOCK_CODE')
 beta=api.family_adapters.beta_facade
 module=types.ModuleType('_D47_ADOPTED_HISTORY_CLOCK_COMPAT_V6');module.__file__=pin['path']
 exec(compile(raw,pin['path'],'exec'),module.__dict__)
 sys.modules[module.__name__]=module
 api.family_adapters.history_facade=module
 assert api.family_adapters.history_facade is module and api.family_adapters.beta_facade is beta
 return dict(binding_version='D47_HISTORY_CLOCK_COMPAT_EXPLICIT_V6',history_module_name=module.__name__,history_module_path=module.__file__,history_sha256=pin['sha256'],history_context_version=module.VERSION,beta_module_name=beta.__name__,beta_module_path=beta.__file__,beta_unchanged_identity=True)
