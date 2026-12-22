from pathlib import Path
import sys,importlib.util,hashlib,json
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_bucket08_scope_binding_v1')
REF={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_bucket08_scope_binding_v1/recover.py', 'bytes': 1325, 'sha256': 'eb79687457a52c79a5930ecf76985ca2a4f7cf47cbad244bc9d0a7a4920e1af1'}
source=Path(REF['path']);raw=source.read_bytes()
assert source==ROOT/'recover.py' and source!=Path(__file__).resolve()
assert len(raw)==REF['bytes'] and hashlib.sha256(raw).hexdigest()==REF['sha256'],'EXACT_ENTRY_PIN'
sys.path.insert(0,str(ROOT))
spec=importlib.util.spec_from_file_location('_exact_pinned_generic_recover_entry',source)
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
module.main(Path(__file__).resolve().parent)
