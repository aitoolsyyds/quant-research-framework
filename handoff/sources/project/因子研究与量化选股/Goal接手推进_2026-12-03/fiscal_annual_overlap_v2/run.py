from pathlib import Path
import importlib.util,json,hashlib,sys
HERE=Path(__file__).resolve().parent
pin=json.loads((HERE/'source_pin.json').read_text());src=Path(pin['path'])
assert hashlib.sha256(src.read_bytes()).hexdigest()==pin['sha256']
spec=importlib.util.spec_from_file_location('_isolated_annual_overlap_candidate',src)
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
m.HERE=HERE
m.run()
