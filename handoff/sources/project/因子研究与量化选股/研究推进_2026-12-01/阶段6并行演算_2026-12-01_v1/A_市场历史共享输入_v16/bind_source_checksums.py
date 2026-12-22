"""Metadata reuse only. Never read original stock bucket bodies for hashing."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;root=H.parents[2]/'研究数据/研究清洗云端归档_2026-12-01_v1/A_有效数据归档/packages';lookup={}
for p in root.glob('stocks__facts__*.json'):
 d=json.loads(p.read_text());psha=hashlib.sha256(p.read_bytes()).hexdigest()
 for m in d['members']:lookup[m['source_path']]={**m,'receipt_path':str(p),'receipt_sha256':psha}
c=json.loads((H/'contract.json').read_text());plan=json.loads(Path(c['source_plan']['path']).read_text());records=[]
for part in plan['parts']:
 old=lookup[part['path']];assert old['sha256']and(old['bytes'],old['mtime_ns'])==(part['bytes'],part['mtime_ns']);p=Path(part['path']);assert(p.stat().st_size,p.stat().st_mtime_ns)==(part['bytes'],part['mtime_ns']);records.append({'path':part['path'],'bytes':part['bytes'],'mtime_ns':part['mtime_ns'],'reused_sha256':old['sha256'],'checksum_evidence':old['receipt_path'],'checksum_evidence_sha256':old['receipt_sha256'],'this_run_hash_passes':0,'this_run_stat_after_matches_before':True})
(H/'source_bindings_reused_checksums.json').write_text(json.dumps({'files':records,'count':len(records),'new_source_hashes':0},ensure_ascii=False,indent=2)+'\n');print('REUSED_SOURCE_HASH_BINDINGS',len(records),flush=True)
