from pathlib import Path
import sys,importlib.util,hashlib,json
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_bucket27_30_oldyear_execution_v1')
REF={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_bucket27_30_oldyear_execution_v1/recover.py', 'bytes': 1330, 'sha256': '8d266b69ca5aea466d34f5557083c6f058dec71d2e5c997d67ec42491b11bfa0'}
source=Path(REF['path']);raw=source.read_bytes()
assert source==ROOT/'recover.py' and source!=Path(__file__).resolve()
assert len(raw)==REF['bytes'] and hashlib.sha256(raw).hexdigest()==REF['sha256'],'EXACT_ENTRY_PIN'
sys.path.insert(0,str(ROOT))
spec=importlib.util.spec_from_file_location('_exact_pinned_generic_recover_entry',source)
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
module.main(Path(__file__).resolve().parent)
