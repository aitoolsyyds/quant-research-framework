from pathlib import Path
import sys,json,runpy
HERE=Path(__file__).resolve().parent;PIPE=HERE.parent.parent/'本地自动流水线_2026-12-03';p=PIPE/'other39_cross26/reference_input.py';assert sys.argv[1:]==['prepare','reference_seed'];r=json.loads((HERE/'REQUEST.json').read_bytes());sys.path.insert(0,str(p.parent));sys.argv=[str(p),r['plan'],r['adoption'],r['adoption_sha256'],r['out']];runpy.run_path(str(p),run_name='__main__')
