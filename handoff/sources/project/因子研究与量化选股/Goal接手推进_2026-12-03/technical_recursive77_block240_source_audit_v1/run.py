from pathlib import Path
import json,sys,os,ast,importlib.util
H=Path(__file__).resolve().parent;G=H.parent
for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
def main():
 source=G/'fiscal_partial_recovery/supervise.py';s=importlib.util.spec_from_file_location('_block240_original_supervisor',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H;text=ast.get_source_segment(source.read_text(),next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase'));old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert text.count(old)==1;text=text.replace(old,'cap=1<<30');exec(compile(text,str(source)+':original_audit_cap1GiB','exec'),vars(m));m.phase('source94','audit')
if __name__=='__main__':main()
