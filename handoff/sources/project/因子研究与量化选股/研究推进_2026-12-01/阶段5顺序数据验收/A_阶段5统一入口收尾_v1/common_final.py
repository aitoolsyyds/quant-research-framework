from pathlib import Path
import sys,json
HERE=Path(__file__).resolve().parent
STAGE=HERE.parent
V3=STAGE/'全局公共清洗多表扩展_v3'
V2=STAGE/'全局公共清洗有界扩展_v2'
PREP=STAGE/'G6_追加衔接准备_v1'
G6=STAGE/'G6_holdings_final_generation_v1'
G1=STAGE/'全局公共清洗实现_v1'
M=V2.parents[2]/'中控/新中控接手_2026-12-01'
sys.path.insert(0,str(V3));sys.path.insert(0,str(PREP));sys.path.insert(0,str(V2))
from legacy import atomic_json,read_json,digest,canonical_hash
VERSION='stage5-unified14-use-candidate.1'
def binding(p):
 p=Path(p);return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':digest(p)}
def checked(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes'] and digest(p)==b['sha256'];return p
