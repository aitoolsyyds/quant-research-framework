from pathlib import Path
import sys,hashlib,importlib.util
r={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/technical_recursive77_block236_remaining_profile2g_v1/recover.py', 'bytes': 767, 'sha256': '1976b52509fff273de94cac24fdb2e5de1b01e86266fe363a2f902dca3514fa2'}
p=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']
sys.path.insert(0,str(p.parent))
s=importlib.util.spec_from_file_location('_block236_exact_native',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.main(Path(__file__).resolve().parent)
