from pathlib import Path
import ast,importlib.util,sys,os
H=Path(__file__).resolve().parent;G=H.parent
p=G/'fiscal_partial_recovery/supervise.py';s=importlib.util.spec_from_file_location('_existing_supervisor',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H
sys.path.insert(0,str(G/'technical_27_2024_memory_candidate_v1'));import observe
m.PARENT_RSS=observe.current_rss
source=ast.get_source_segment(p.read_text(),next(x for x in ast.parse(p.read_text()).body if isinstance(x,ast.FunctionDef)and x.name=='phase'))
a="cap=(3 if kind=='compute' else 2)*(1<<30)";b='rss=group_rss().get(child.pid,0)';assert source.count(a)==source.count(b)==1
exec(compile(source.replace(a,'cap=1<<30').replace(b,b+'+PARENT_RSS()'),str(p)+':snapshot_only_complete_tree_1GiB','exec'),vars(m))
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
assert sys.argv[1:]in[['fixtures'],['fixtures2'],['baseline'],['candidate']];m.phase('037-existing-snapshot-replay-only',sys.argv[1])
