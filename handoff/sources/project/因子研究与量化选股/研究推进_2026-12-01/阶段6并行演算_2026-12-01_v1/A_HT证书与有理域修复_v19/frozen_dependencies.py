"""Explicit immutable v17 arithmetic dependency; no changes to its source."""
from pathlib import Path
import json,hashlib,importlib.util,sys
H=Path(__file__).resolve().parent
binding=json.loads((H/'input_bindings.json').read_text())
ref=next(x for x in binding['v17_public']if Path(x['path']).name=='arithmetic.py')
p=Path(ref['path']);raw=p.read_bytes()
if len(raw)!=ref['bytes']or hashlib.sha256(raw).hexdigest()!=ref['sha256']:raise ValueError('FROZEN_ARITHMETIC_PIN_REJECT')
spec=importlib.util.spec_from_file_location('ht19_frozen_arithmetic',p);module=importlib.util.module_from_spec(spec);sys.modules[spec.name]=module;spec.loader.exec_module(module)
I,S,pi_interval,atan_interval,trig_weight=(getattr(module,n)for n in ['I','S','pi_interval','atan_interval','trig_weight'])
