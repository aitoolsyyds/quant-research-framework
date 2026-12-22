from pathlib import Path
import sys,json,hashlib,os
HERE=Path(__file__).resolve().parent
STAGE=HERE.parents[1]
V3=STAGE/'全局公共清洗多表扩展_v3'
OLD=STAGE/'全局公共清洗有界扩展_v2'
sys.path.insert(0,str(OLD))
from legacy import atomic_json,read_json,digest,canonical_hash
from key_qc import connect
sys.path.insert(0,str(HERE.parent))
from proposed_resolution import old_mismatch,zero_safe_mismatch
TABLES=('holdings','holdings_ticker','holdings_investor')
D=STAGE/'D_全局财报持仓合同/G6_pilot_independent_QA_v1/data_run_v1'
M=OLD.parents[2]/'中控/新中控接手_2026-12-01'
LABEL='SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED'
VERSION='G6-zero-safe-quality-overlay.1'
def binding(p):
    p=Path(p);return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':digest(p)}
def checked(b):
    p=Path(b['path']);assert p.stat().st_size==b['bytes'] and digest(p)==b['sha256'],str(p);return p
