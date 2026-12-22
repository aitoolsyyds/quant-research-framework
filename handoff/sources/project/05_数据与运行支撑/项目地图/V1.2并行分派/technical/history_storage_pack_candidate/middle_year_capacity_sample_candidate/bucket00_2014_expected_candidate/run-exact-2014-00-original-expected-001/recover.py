from pathlib import Path
import sys,importlib.util,hashlib,json
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_generic_scope_execution_v2')
REF={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_generic_scope_execution_v2/recover.py', 'bytes': 1362, 'sha256': '2149fe6b039a6c01cef92b683784e47120d2887dd2b834237abfffd91af90f51'}
source=Path(REF['path']);raw=source.read_bytes()
assert source==ROOT/'recover.py' and source!=Path(__file__).resolve()
assert len(raw)==REF['bytes'] and hashlib.sha256(raw).hexdigest()==REF['sha256'],'EXACT_ENTRY_PIN'
sys.path.insert(0,str(ROOT))
spec=importlib.util.spec_from_file_location('_exact_pinned_generic_recover_entry',source)
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
module.main(Path(__file__).resolve().parent)
