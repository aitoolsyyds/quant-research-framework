"""Qualification/index/census metadata audit only; never open quote Parquets."""
from pathlib import Path
import json,hashlib,io,importlib.util
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;INV=GOAL/'technical_remaining_buckets_scope_v1'

def pin(path):
 path=Path(path).resolve();raw=path.read_bytes();return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def doc(path):return json.loads(Path(path).read_text())
def checked(ref):
 path=Path(ref['path']);assert path.suffix!='.parquet','NO_QUOTE_PAYLOAD';assert pin(path)==ref;return path

def save(path,d):
 with path.open('x')as f:json.dump(d,f,ensure_ascii=False,indent=2)
 return pin(path)
def main():
 sourcepins={};carriers={};indexes={};censuses={};candidate={}
 for bucket,native in [(27,641563),(30,641950)]:
  cp=INV/f'CARRIER_{bucket}.json';c=doc(cp);sourcepins[str(cp.resolve())]=pin(cp);ix=doc(checked(c['native_index']));ce=doc(checked(c['census']))
  assert native in ix['natives_without_observations']and str(native)not in ix['observations']and native not in {r['native']for r in ce['rows']}
  assert set(c['carrier_namespace'])=={'1'}and ix['base_clock_inconsistency_rows']==0 and not ix['blocking_input_issues']
  new=dict(ce);new['rows']=sorted(ce['rows']+[dict(native=native,counts={},supplemental_axis_evidence='C136 native axis; original D74 knownabsence; no observations or prices synthesized')],key=lambda r:r['native'])
  assert len(new['rows'])==len(ce['rows'])+1 and [r for r in new['rows']if r['native']!=native]==ce['rows']
  newref=save(HERE/f'CANDIDATE_CENSUS_{bucket}.json',new)
  # Mapping proposal only; original index/carrier namespaces and all prices remain exact.
  candidate[bucket]=save(HERE/f'BINDING_{bucket}.json',dict(status='ISOLATED_CENSUS_AXIS_BINDING_CANDIDATE_2010_2023_ONLY_NOT_ADOPTED',bucket=bucket,add_native=native,original_carrier=pin(cp),original_census=c['census'],candidate_census=newref,native_index_unchanged=c['native_index'],known_absence_existing=True,namespace1_price_reference_for_added_native=None,source_modified=False))
  carriers[bucket]=c;indexes[bucket]=ix;censuses[bucket]=ce
 proof=[];special=[]
 for year in range(2010,2026):
  scopes={bucket:doc(INV/f'bucket_{bucket}/{year}/SCOPE.json')for bucket in[27,30]}
  ref=scopes[27]['qualification_array'];assert ref==scopes[30]['qualification_array'];raw=checked(ref).read_bytes()
  qi=doc(checked(scopes[27]['qualification_index']));days=[r['observation_session']for r in qi['appointments']]
  with np.load(io.BytesIO(raw),allow_pickle=False)as z:natives=z['native'].copy();states=z['state'].copy();dates=z['date'].tolist()
  assert dates==[r['decision_session']for r in qi['appointments']]and states.shape==(len(days),len(natives))
  sourcepins[ref['path']]=ref;sourcepins[scopes[27]['qualification_index']['path']]=scopes[27]['qualification_index']
  for bucket,n in [(27,641563),(30,641950)]:
   s=scopes[bucket];scopepath=INV/f'bucket_{bucket}/{year}/SCOPE.json';sr=pin(scopepath);sourcepins[str(scopepath.resolve())]=sr
   axis={int(x)for x in natives if x%64==bucket};original={r['native']for r in censuses[bucket]['rows']};new=doc(Path(candidate[bucket]['path']))['candidate_census'];newset={r['native']for r in doc(checked(new))['rows']}
   assert axis==newset and axis-original=={n}and not(original-axis)
   targets={int(native):[days[i]for i in np.flatnonzero(states[:,j]==1)]for j,native in enumerate(natives)if int(native)%64==bucket and (states[:,j]==1).any()}
   jobs={j['native']:j for j in s['jobs']};assert set(jobs)==set(targets)
   for native,ds in targets.items():assert jobs[native]['observations']==len(ds)and jobs[native]['observation_dates_sha256']==hashlib.sha256(json.dumps(ds,separators=(',',':')).encode()).hexdigest()
   assert sum(map(len,targets.values()))*316==s['keys']
   row=dict(bucket=bucket,year=year,scope=sr,axis_count=len(axis),original_census_count=len(original),missing_axis=[n],added_native=n,added_native_targets=len(targets.get(n,[])),target_intersection_empty=n not in targets,original_index=carriers[bucket]['native_index'],original_knownabsence=n in indexes[bucket]['natives_without_observations'],original_frame_windows_for_added_native=[],no_namespace1_prices_synthesized=True,target_projection_verified_against_array=True,keys=s['keys'])
   if year<=2023:
    assert s['status']=='CENSUS_AXIS_ADAPTER_REQUIRED'and not s['applicable_namespace2_records']and n not in targets and s['prespecified']is not None
    checked(s['prespecified']);sourcepins[s['prespecified']['path']]=s['prespecified'];row.update(binding_candidate=candidate[bucket],samples_unchanged=s['prespecified'],disposition='CAN_REBIND_CENSUS_WITH_ORIGINAL_INDEX_AND_TARGETS_UNCHANGED_NOT_RUNTIME_ACCEPTANCE');proof.append(row)
   else:
    assert s['status']=='OVERLAY_ADAPTER_REQUIRED'and n in targets and s['prespecified']is None
    request=doc(GOAL/f'other6_native_{bucket}_{year}_v1/REQUEST.json');plan=doc(checked(request['plan']));acceptpath=GOAL/f'other6_native_{bucket}_{year}_v1/ROOT_ACCEPTANCE.json';accepted=doc(acceptpath)
    row.update(overlay_target_days=targets[n],overlay_target_days_sha256=jobs[n]['observation_dates_sha256'],overlay_target_keys=316*len(targets[n]),other6_acceptance=pin(acceptpath),other6_plan=request['plan'],other6_accepted_keys=accepted['keys'],other6_sample_count=accepted['samples'],technical_265_acceptance=False,samples_inventory=None)
    sourcepins[str(acceptpath.resolve())]=pin(acceptpath)
    for r in plan['controls']:
     if Path(r['path']).suffix!='.parquet':checked(r);sourcepins[r['path']]=r
    special.append(row)
 assert len(proof)==28 and len(special)==4
 save(HERE/'REVIEW.json',dict(status='METADATA28_REBINDABLE_AND4_NAMESPACE2_ADAPTER_REQUIRED',rebindable_scopes=proof,namespace2_scopes=special,rebindable_keys=sum(r['keys']for r in proof),namespace2_target_keys=sum(r['overlay_target_keys']for r in special),quote_payload_reads=0,formula_calls=0,formal_credit=0,runtime_started=False))
 save(HERE/'SOURCE_PINS.json',sourcepins)
 print(json.dumps(dict(rebindable=28,needs_namespace2=4,quote_payload_reads=0,formula_calls=0)))
if __name__=='__main__':main()
