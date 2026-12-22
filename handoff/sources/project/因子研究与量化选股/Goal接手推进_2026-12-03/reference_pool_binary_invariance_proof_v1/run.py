from pathlib import Path
import os,ast,importlib.util
H=Path(__file__).resolve().parent;source=H.parent/'fiscal_partial_recovery/supervise.py'
s=importlib.util.spec_from_file_location('_binary_proof_original_supervisor',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);text=source.read_text();node=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='phase');original=ast.get_source_segment(text,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert original.count(old)==1;changed=original.replace(old,'cap=1<<30');assert ast.dump(ast.parse(changed.replace('cap=1<<30',old)))==ast.dump(ast.parse(original));ns=vars(m)|dict(HERE=H)
for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
exec(compile(changed,str(source)+':oneGiB_metadata_proof_only','exec'),ns);ns['phase']('reference_pool.binary_invariance.proof_v1','check')
