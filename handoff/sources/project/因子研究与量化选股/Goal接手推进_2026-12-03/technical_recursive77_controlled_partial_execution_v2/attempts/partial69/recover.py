from pathlib import Path
import sys,hashlib,importlib.util
r={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_recursive77_controlled_partial_execution_v2/recover.py', 'bytes': 815, 'sha256': '7929c486a24d166681a74c3478876a51b1ae491319db8975b79a82036ebac63f'}
p=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']
sys.path.insert(0,str(p.parent))
s=importlib.util.spec_from_file_location('_exact_controlled_recover',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.main(Path(__file__).resolve().parent)
