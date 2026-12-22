from pathlib import Path
import sys,json,uuid,shutil
HERE=Path(__file__).resolve().parent
STAGE=HERE.parent
V3=STAGE/'全局公共清洗多表扩展_v3'
OLD=STAGE/'全局公共清洗有界扩展_v2'
REPAIR=STAGE/'持仓零值粒度质量修复_v1/real_release_v1'
sys.path.insert(0,str(V3));sys.path.insert(0,str(REPAIR));sys.path.insert(0,str(OLD))
from legacy import atomic_json,read_json,digest,canonical_hash
from common_repair import TABLES,binding,checked
from bounded_store import fixed_contract_hash
VERSION='G6-append-quality-generation-preparation.1'
