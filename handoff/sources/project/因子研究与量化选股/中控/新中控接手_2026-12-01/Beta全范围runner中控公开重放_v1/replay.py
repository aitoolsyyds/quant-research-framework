from pathlib import Path
import sys,hashlib,json,contextlib
P=Path(__file__).resolve().parent;D=P.parents[2]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_Beta全范围实际runner_v27'
sys.path.insert(0,str(D))
b=(D/'test_public.py').read_bytes();h=hashlib.sha256(b).hexdigest();code=b.decode().replace('dir=HERE','dir=Path('+repr(str(P))+')').replace("(HERE/'public_test_result.json')","(Path("+repr(str(P))+")/'public_test_result.json')")
with (P/'run.log').open('w') as f,contextlib.redirect_stdout(f):exec(compile(code,str(D/'test_public.py'),'exec'),{'__name__':'__main__','__file__':str(D/'test_public.py')})
assert hashlib.sha256((D/'test_public.py').read_bytes()).hexdigest()==h
r=json.loads((P/'public_test_result.json').read_text());assert r['passed']==40
(P/'receipt.json').write_text(json.dumps({'status':'PASS_ROOT_PUBLIC_WHOLE_RUNNER40','source_test_sha256':h,'output_relocation_only':True,'paid_source_reads':0,'real_Beta':0,'passed':r['passed']},indent=2)+'\n');print(json.dumps({'status':'PASS_ROOT_PUBLIC_WHOLE_RUNNER40','passed':r['passed'],'real_Beta':0}))
