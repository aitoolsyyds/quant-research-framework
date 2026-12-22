from pathlib import Path
import ast,os,sys,importlib.util
H=Path(__file__).resolve().parent;source=H.parent/'fiscal_partial_recovery/supervise.py'
assert sys.argv[1:]in [['expected'],['check']]
s=importlib.util.spec_from_file_location('_extra_sma_original_supervisor',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert text.count(old)==1;changed=text.replace(old,'cap=1<<30');assert ast.dump(ast.parse(changed.replace('cap=1<<30',old)))==ast.dump(ast.parse(text));ns=vars(m)|dict(HERE=H)
for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
exec(compile(changed,str(source)+':extra_root_sma_oneGiB_only','exec'),ns);phase=sys.argv[1];ns['phase']('extra_sma.'+phase,phase)
