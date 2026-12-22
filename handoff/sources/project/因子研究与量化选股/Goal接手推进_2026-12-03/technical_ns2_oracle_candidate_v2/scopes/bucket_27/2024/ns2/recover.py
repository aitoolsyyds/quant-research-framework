from pathlib import Path
import sys,importlib.util,hashlib
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_ns2_oracle_candidate_v2')
REF={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_ns2_oracle_candidate_v2/recover.py', 'bytes': 615, 'sha256': 'ee8f063611958024d0fb0b3804d45f8be3551c6946bd3ec844fadb7520b1adf0'}
p=Path(REF['path']);raw=p.read_bytes()
assert p==ROOT/'recover.py' and p!=Path(__file__).resolve() and len(raw)==REF['bytes'] and hashlib.sha256(raw).hexdigest()==REF['sha256']
sys.path.insert(0,str(ROOT))
s=importlib.util.spec_from_file_location('_independent_exact_ns2_expected_entry_v2',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
m.main(Path(__file__).resolve().parent)
