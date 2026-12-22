from pathlib import Path
import sys,os,runpy
H=Path(__file__).resolve().parent
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
phase,task=sys.argv[1:];assert task=='other6.CHNR.2010'and phase in ['projection','expected'];sys.argv=[str(H/'oracle_entry.py'),phase,'2010'];runpy.run_path(str(H/'oracle_entry.py'),run_name='__main__')
