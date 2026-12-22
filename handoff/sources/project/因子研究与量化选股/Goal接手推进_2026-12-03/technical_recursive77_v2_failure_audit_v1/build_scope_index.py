"""Metadata-only exact index derived from full pinned master; not a runtime guard bypass."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;V2=G/'technical_recursive77_remaining_queue_v2'
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):n+=len(b);h.update(b)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def digest(p):return hashlib.sha256(json.dumps(p,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
def main():
 release=json.loads((V2/'RELEASE.json').read_text());ref=next(r for r in release['pins']if r['path']==str(V2/'PLAN.json'));raw=(V2/'PLAN.json').read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256'];master=json.loads(raw);rows=[]
 for p in master['blocks']:
  path=V2/'scopes'/p['id']/'PLAN.json';scope=json.loads(path.read_text());assert scope==p;rows.append(dict(id=p['id'],source_scope_plan=pin(path),full_record_canonical_sha256=digest(p),task=p['task'],days=p['days'],keys=p['keys'],samples=p['original_gold_keys']))
 result=dict(status='EXACT_METADATA_INDEX_DERIVED_FROM_FULL_MASTER_WAIT_ROOT_VERIFICATION_NOT_RUNTIME_ADOPTED',source_release=pin(V2/'RELEASE.json'),source_master=ref,scopes=rows,adopted_payloads=master['adopted_payloads'],annual_cap=master['annual_cap'],whole_block_cap=master['whole_block_cap'],source_records_exactly_equal=True,scope_count=len(rows),future_runtime_requirement='ROOT verifies each record; streaming-hash original master plus exact scope pin and canonical digest before scope; no full master JSON retained',factor_calls=0)
 (H/'SCOPE_INDEX_CANDIDATE.json').write_text(json.dumps(result,indent=2));print(json.dumps(dict(master_bytes=len(raw),index_bytes=(H/'SCOPE_INDEX_CANDIDATE.json').stat().st_size,scopes=len(rows),days=sum(len(r['days'])for r in rows),keys=sum(r['keys']for r in rows))))
if __name__=='__main__':main()
