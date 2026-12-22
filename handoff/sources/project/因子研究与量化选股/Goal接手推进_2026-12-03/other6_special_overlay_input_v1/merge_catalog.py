from pathlib import Path
import json,hashlib,io
import numpy as np
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'other6_full_history_preparation_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(r):assert pin(Path(r['path']))==r;return json.loads(Path(r['path']).read_bytes())
def save(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
report=json.loads((HERE/'INPUT_READY.json').read_bytes());catalog=json.loads((PREP/'CACHE64_METADATA.json').read_bytes());all_scope=json.loads((PREP/'ALL_SCOPE_READY.json').read_bytes());proof=[]
for bucket,native in [(27,641563),(30,641950)]:
 cache=next(x for x in catalog['records'] if x['bucket']==bucket);oldindex=cache['native_index'];oldcensus=cache['census'];index=doc(oldindex);census=doc(oldcensus);assert str(native) not in index['observations'] and native in index['natives_without_observations'];assert native not in {r['native'] for r in census['rows']}
 part=next(x for x in report['parts'] if x['native']==native);assert pin(Path(part['facts']['path']))==part['facts']
 window=dict(cache_row_group=0,day_end=part['day_end'],day_start=part['day_start'],hash=part['hash'],part_sha256=part['facts']['sha256'],path=part['facts']['path'],rows=part['rows'],source_group=0)
 index['observations'][str(native)]=dict(ever_nasdaq_candidate=True,observations=part['rows'],windows=[window]);index['natives_without_observations'].remove(native);assert '2:0' not in index['source_carriers'];index['source_carriers'].update(report['source_carrier_ranges']);index['provider_reference_domain']='Accepted base cache plus exact two-native fixed snapshot separated ordinary overlay; conditional clocks, actual publication unknown';index['overlay_adoption_evidence']=str(HERE/'INPUT_READY.json');index['base_index']=oldindex
 census['rows'].append(dict(native=native,counts={},supplemental_axis_evidence='C136 qualification native axis and same-native ordinary overlay'));census['rows'].sort(key=lambda r:r['native']);census['base_census']=oldcensus;census['overlay_adoption_evidence']=str(HERE/'INPUT_READY.json')
 checks=[]
 for job in [x for x in all_scope['records'] if x['bucket']==bucket]:
  frozen=doc(job['scope']);commit=doc(frozen['qualification_commit']);array=Path(commit['array']['path']);assert pin(array)==commit['array']
  with np.load(io.BytesIO(array.read_bytes()),allow_pickle=False) as z:ids={int(n) for n in z['native'] if int(n)%64==bucket}
  assert ids=={r['native'] for r in census['rows']};assert set(index['observations']).isdisjoint(map(str,index['natives_without_observations']));assert {int(n) for n in index['observations']}|set(index['natives_without_observations'])==ids
  checks.append(dict(year=job['year'],native_ids=len(ids),qualification=frozen['qualification_commit']))
 cache['native_index']=save(HERE/('bucket_'+str(bucket)+'_native_index.json'),index);cache['census']=save(HERE/('bucket_'+str(bucket)+'_census.json'),census);assert all(x['path']!=part['facts']['path'] for x in cache['parts']);cache['parts'].append(part['facts']);proof.append(dict(bucket=bucket,native=native,original_census=oldcensus,original_index=oldindex,full_year_axes=checks,new_index=cache['native_index'],new_census=cache['census']))
save(HERE/'CACHE64_SPECIAL_MERGED.json',catalog);save(HERE/'MERGE_READBACK.json',dict(status='ALL32_BUCKET_YEAR_C136_CENSUS_RECONCILED_AND_TWO_NAMESPACES_RETAINED_NOT_PRODUCTION',proof=proof,original_sources_modified=False,formula_calls=0,efficacy_authorized=False,effects=False));print(json.dumps(dict(bucket_years=32,source_namespaces=[1,2],formula_calls=0,effects=False)))
