import os
for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[key]='2'
import sys,json
from dataclasses import asdict
from api import Registry,checked
from prepared_finance import calculate_financial
q=json.load(sys.stdin);checked(q['registry_identity']);out,receipts=calculate_financial(q['calls'],q['scope'],q['input_manifest'],q['execution'],registry=Registry(q['registry']));print(json.dumps(dict(rows=[asdict(x)for x in out],receipts=receipts),default=str,ensure_ascii=False,allow_nan=False))
