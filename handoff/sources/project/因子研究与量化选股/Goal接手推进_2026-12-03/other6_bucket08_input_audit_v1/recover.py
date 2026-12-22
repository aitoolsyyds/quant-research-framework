from pathlib import Path
from contextlib import ExitStack
import json,hashlib,importlib.util,sys,io
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;PIPE=BASE.parent/'本地自动流水线_2026-12-03';PREP=BASE/'other6_full_history_preparation_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(r):assert pin(Path(r['path']))==r;return json.loads(Path(r['path']).read_bytes())
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
assert sys.argv[1:]==['audit','bucket08']
cat=json.loads((PREP/'CACHE64_METADATA.json').read_bytes());cache=next(x for x in cat['records'] if x['bucket']==8);index=doc(cache['native_index']);complete=doc(cache['input_complete']);plan=json.loads((PIPE/'other39_production/FIRST_BUCKET_PLAN.json').read_bytes());annual=load(PIPE/'technical_adapter/price_production_real/annual.py','_bucket08_original_frames');frame=load(Path(plan['code']['frame']['path']),'_bucket08_original_digest');assert pin(Path(plan['code']['frame']['path']))==plan['code']['frame']
absent=set(complete['natives_without_observations']);ids={int(n) for n in index['observations']};assert len(ids)==complete['candidate_natives']==354;assert {int(n) for n,v in index['observations'].items() if not v['windows']}==absent
scope=json.loads((PREP/'ALL_SCOPE_READY.json').read_bytes());job=next(x for x in scope['records'] if x['bucket']==8 and x['year']=='2010');frozen=doc(job['scope']);commit=doc(frozen['qualification_commit']);assert pin(Path(commit['array']['path']))==commit['array']
with np.load(io.BytesIO(Path(commit['array']['path']).read_bytes()),allow_pickle=False) as z:assert {int(n) for n in z['native'] if int(n)%64==8}==ids
req=dict(parts=cache['parts'],prepared_encoded_cap=sum(x['bytes'] for x in cache['parts']));count=0;frames=0;maxrows=0
with ExitStack() as stack:
 reader=annual.Frames(req,index,stack,frame,64*(1<<20))
 for native in sorted(ids):
  rows=reader.native(native,'9999-12-31');assert len(rows)==index['observations'][str(native)]['observations'];assert bool(rows)==(native not in absent);count+=len(rows);maxrows=max(maxrows,len(rows))
 assert count==complete['counts']['native_observed_rows']==complete['observations']
 expected={(p,rg) for p,(f,_) in reader.readers.items() for rg in range(f.num_row_groups)};assert reader.used==expected;frames=len(reader.used)
normalized=dict(index);normalized['observations']={n:v for n,v in index['observations'].items() if int(n) not in absent};normalized.update(natives_without_observations=sorted(absent),native_coverage_unresolved=[],duplicate_native_date_rows=[],blocking_input_issues=False,normalization_evidence=str(HERE/'AUDIT.json'),source_index=cache['native_index'])
for name,data in [('native_index.json',normalized),('census.json',dict(rows=[dict(native=n) for n in sorted(ids)],source_qualification=frozen['qualification_commit'],source_index=cache['native_index']))]:
 with (HERE/name).open('x') as f:json.dump(data,f,ensure_ascii=False,separators=(',',':'))
record=dict(status='BUCKET08_FULL_FRAME_HASH_OWNERSHIP_UNIQUE_DATE_AND_COMPLETE_CENSUS_VERIFIED',native_ids=len(ids),observed_natives=len(ids)-len(absent),absent_natives=sorted(absent),rows=count,frames=frames,max_native_rows=maxrows,source_index=cache['native_index'],source_complete=cache['input_complete'],qualification=frozen['qualification_commit'],normalized_index=pin(HERE/'native_index.json'),census=pin(HERE/'census.json'),normalization_only=True,source_modified=False,formula_calls=0,all_keys_independent_arithmetic=False,effects=False)
(HERE/'AUDIT.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n');print(json.dumps(record,ensure_ascii=False))
