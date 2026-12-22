"""Read-only imports of frozen, adopted components; no data bodies."""
import sys,importlib.util
from pathlib import Path
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;D26=BASE/'D_市场共享投影与消费runner_v26'
sys.path.insert(0,str(D26))
from spool import Spool,atomic_json
from gate import sha,load_module,GateError
from projection import Counted,Meter,chunk_overlap,check_stat
sys.path.insert(0,str(D26/'beta_v2_preparation_v1'))
import native_policy as N
from sparse_spool import SpoolReader
