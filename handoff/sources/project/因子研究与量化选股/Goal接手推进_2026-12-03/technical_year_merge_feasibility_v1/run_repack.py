"""Existing native supervisor, one bounded result-conversion child per case."""
from pathlib import Path
import ast,importlib.util,json,os,sys
H=Path(__file__).resolve().parent;SOURCE=H.parent/'fiscal_partial_recovery/supervise.py'
if __name__=='__main__':
 cases=json.loads((H/'PLAN.json').read_bytes())['cases'];case=next(c for c in cases if c['name']==sys.argv[1]);assert not(H/'native'/(case['name']+'_repack')).exists(),'NO_RETRY_OVERWRITE'
 for n in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[n]='2'
 sp=importlib.util.spec_from_file_location('_original_bounded_year_format_convert_phase',SOURCE);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H;n=next(n for n in ast.parse(SOURCE.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');code=ast.get_source_segment(SOURCE.read_text(),n);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1;code=code.replace(old,'cap=1<<30');old="command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]";assert code.count(old)==1;code=code.replace(old,"command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'repack.py'),task.removesuffix('_repack')]");exec(compile(code,str(SOURCE)+':format_conversion_only','exec'),vars(m));m.phase(case['name']+'_repack','repack');print(json.dumps(json.loads((H/'native'/(case['name']+'_repack')/'repack.exit.json').read_bytes())))
