from pathlib import Path
import sys
HERE=Path(__file__).resolve().parent
OLD=HERE.parent/'全局公共清洗有界扩展_v2'
sys.path.insert(0,str(OLD))
from legacy import atomic_json,read_json,digest,canonical_hash,G1,convert,true_count,CODES,duckdb
VERSION='shared-cleaning-multitable-adapter-3.0-pilot'
TABLES=('actions','events','insiders','daily','funds','holdings','holdings_ticker','holdings_investor')
