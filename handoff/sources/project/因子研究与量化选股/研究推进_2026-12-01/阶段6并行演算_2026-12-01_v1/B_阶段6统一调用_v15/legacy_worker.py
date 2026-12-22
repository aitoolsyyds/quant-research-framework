"""Exact release execution isolation; no saved expected values or raw-source reads."""
from pathlib import Path
from dataclasses import asdict
import json,sys
q=json.load(sys.stdin);release=Path(q.pop('release')).resolve();allowed={Path(__file__).resolve().parent.parent/x for x in ['B_阶段6统一调用_v3','B_阶段6统一调用_v7','B_阶段6统一调用_v8_1']}
if release not in allowed:raise ValueError('EXACT_FROZEN_BACKEND_RELEASE')
sys.path.insert(0,str(release));from api import Registry,calculate_batch
r=Registry(q.pop('registry'));kw={k:v for k,v in q.items()if v is not None};rows,receipts=calculate_batch(**kw,registry=r);print(json.dumps(dict(rows=[asdict(x)for x in rows],receipts=receipts),ensure_ascii=False,default=str,allow_nan=False))
