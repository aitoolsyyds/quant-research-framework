from pathlib import Path
import sys,hashlib,importlib.util
r={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_recursive77_full_profile2g_v1/recover.py', 'bytes': 700, 'sha256': 'e02ac1a5b48d34f29a84bc0c38342df36e45db69237c0ac6e11522d75dcba366'}
p=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']
sys.path.insert(0,str(p.parent))
s=importlib.util.spec_from_file_location('_profile_exact_native_recover',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.main(Path(__file__).resolve().parent)
