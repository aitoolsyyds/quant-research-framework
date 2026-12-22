"""Reuse frozen G1 converters/atomic metadata, never edit or clone the framework."""
from pathlib import Path
import sys
HERE=Path(__file__).resolve().parent
G1=HERE.parent/'全局公共清洗实现_v1'
sys.path.insert(0,str(G1))
from kernel import convert,CODES,mark,true_count
from storage import atomic_json,read_json,digest,canonical_hash
# Existing same-Python native DuckDB runtime. No install, no pandas replacement.
DUCK_RUNTIME=HERE.parents[2]/'研究数据/Sharadar全历史_2026-12-01/environment/.venv/lib/python3.12/site-packages'
sys.path.append(str(DUCK_RUNTIME))
import duckdb
VERSION='shared-bounded-arrow-2.0-pilot'
