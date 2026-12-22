"""Reuse the existing pre-data oracle scope function; no numerical inputs opened."""
from pathlib import Path
from collections import defaultdict,Counter
import json,sys,hashlib
HERE=Path(__file__).resolve().parent;BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'month61_autonomous_v1'));import plan
inventory=json.loads((PIPE/'month61_autonomous_v1/inventory_v2.json').read_bytes());groups=defaultdict(list)
for r in inventory['rows']:
 if r['route']=='WAIT_B101_EXPECTATION_AND_ADOPTION' and r['bucket']!=14:groups[r['bucket']].append(r['year'])
records=[]
for bucket in sorted(groups):
 path=HERE/f'bucket_{bucket:02d}_scope.json'
 ref=plan.oracle_scope(bucket,groups[bucket],path)
 d=json.loads(path.read_bytes());records.append(dict(bucket=bucket,years=groups[bucket],scope=ref,full_keys=sum(v['full_keys'] for v in d['years'].values()),samples=sum(v['sample_keys'] for v in d['years'].values())))
 (HERE/'progress.json').write_text(json.dumps(dict(prepared_scopes=records,numeric_body_opens=0,effects=False),ensure_ascii=False,indent=2))
print('prepared ordinary scope metadata',len(records),sum(len(r['years']) for r in records),flush=True)
(HERE/'READY.json').write_text(json.dumps(dict(status='REMAINING_ORDINARY_ORACLE_SCOPES_METADATA_ONLY',records=records,years=sum(len(r['years']) for r in records),keys=sum(r['full_keys'] for r in records),excluded='bucket14 existing work, legacy12/13 paused scope and four unresolved overlay bucketyears remain separate',numerical_computation=False,effects=False),ensure_ascii=False,indent=2))
