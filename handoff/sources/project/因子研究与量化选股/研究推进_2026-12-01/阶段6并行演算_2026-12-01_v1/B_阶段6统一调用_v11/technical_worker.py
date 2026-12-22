from dataclasses import asdict
import json,sys,os
for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[name]='2'
from prepared_technical import calculate_group
rows,receipt=calculate_group(json.load(sys.stdin));print(json.dumps(dict(rows=[asdict(x)for x in rows],receipt=receipt),ensure_ascii=False,default=str,allow_nan=False))
