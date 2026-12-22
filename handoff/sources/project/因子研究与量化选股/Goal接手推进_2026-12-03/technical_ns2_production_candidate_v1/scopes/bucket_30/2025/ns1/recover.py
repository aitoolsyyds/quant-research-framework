from pathlib import Path
import sys,hashlib,importlib.util
r={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_ns2_production_candidate_v1/recover.py', 'bytes': 665, 'sha256': '51ece2b942a80b0755db4a59718f4c940a0bd10b2feaef98301a7dcf15e5d4e7'}
p=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']
sys.path.insert(0,str(p.parent))
import recover
recover.main(Path(__file__).resolve().parent)
