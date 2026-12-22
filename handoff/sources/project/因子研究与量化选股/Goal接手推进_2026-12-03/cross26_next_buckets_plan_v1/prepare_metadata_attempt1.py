"""Prepare exact 62 new output scopes over the original immutable shared input."""
from pathlib import Path
from hashlib import sha256
import json,io,copy,os
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;OLD=GOAL/'cross26_first_production_v1';INDEPENDENT=GOAL/'cross26_independent_samples_v1';SEED=GOAL/'cross26_reference_seed_v1'
def pin(p):
 p=Path(p);h=sha256();count=0
 with p.open('rb') as f:
  for chunk in iter(lambda:f.read(2**20),b''):h.update(chunk);count+=len(chunk)
 return dict(path=str(p),bytes=count,sha256=h.hexdigest())
def checked(r):
 p=Path(r['path']);assert pin(p)==r,'PIN_DRIFT:'+str(p);return p
def save(p,value):
 with p.open('x') as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def npz(ref,names):
 with np.load(io.BytesIO(checked(ref).read_bytes()),allow_pickle=False) as z:return {n:z[n].copy() for n in names}

def freeze_samples(request,mask):
 bucket=request['scope']['bucket'];coordinates=sorted((str(d),int(n)) for d,row in zip(mask['observations'],mask['state'],strict=True) for n,s in zip(mask['native'],row,strict=True) if int(n)%64==bucket and int(s)==1)
 assert coordinates and len(set(coordinates))==len(coordinates)
 samples=[];counts={}
 for source in sorted(request['sources'],key=lambda s:s['source_id']):
  sid=source['source_id'];chosen={coordinates[0],coordinates[-1]}
  def score(c):return sha256(json.dumps([sid,*c],separators=(',',':')).encode()).hexdigest()
  for q in range(4):chosen.update(sorted([c for c in coordinates if (int(c[0][5:7])-1)//3==q],key=lambda c:(score(c),c))[:2])
  for c in sorted(coordinates,key=lambda c:(score(c),c)):
   if len(chosen)==12:break
   chosen.add(c)
  counts[sid]=len(chosen)
  for d,n in sorted(chosen):samples.append(dict(key=[d,n,sid,'raw'],source_version=source['source_version'],project_version=source['project_version'],fields=source['fields'],full_slots=source['full_slots']))
 assert len(samples)==len({tuple(x['key']) for x in samples})
 return dict(status='PRESPECIFIED_BEFORE_PRODUCTION_NOT_EXPECTED_VALUES',scope=request['scope'],full_output_keys=len(coordinates)*26,eligible_security_dates=len(coordinates),source_count=26,samples_per_source=counts,sample_count=len(samples),samples=samples,selection='Original first/last+two source-key SHA minima per calendar quarter;fill to12 same digest',output_qualification=request['input']['output_mask'],source_bindings=request['source_bindings'],input_quote_payload_opens=0,production_factor_results_opened=False,independent_expected_values_ready=False,efficacy_authorized=False,effects=False)

def adapted_scripts(bucket):
 build=(INDEPENDENT/'build_expected.py').read_text();old="HERE=Path(__file__).resolve().parent;BASE=HERE.parent;NUM=BASE.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';SCOPE=BASE/'cross26_reference_seed_v1';MARKET=BASE/'cross26_shared_input_native_v1/shared_market'"
 new=f"HERE=Path(__file__).resolve().parent;BASE=Path({str(GOAL)!r});NUM=BASE.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';SCOPE=HERE;MARKET=HERE/'shared_market'"
 assert build.count(old)==1;build=build.replace(old,new);assert build.count("SCOPE/'SHARED_REQUEST.json'")==2;build=build.replace("SCOPE/'SHARED_REQUEST.json'","SCOPE/'REQUEST.json'")
 verify=(INDEPENDENT/'verify.py').read_text();old="HERE=Path(__file__).resolve().parent;BASE=HERE.parent;SCOPE=BASE/'cross26_reference_seed_v1';STAGE=BASE/'cross26_shared_input_native_v1';MARKET=STAGE/'shared_market'";new=f"HERE=Path(__file__).resolve().parent;BASE=Path({str(GOAL)!r});SCOPE=HERE;STAGE=BASE/'cross26_shared_input_native_v1';MARKET=HERE/'shared_market'"
 assert verify.count(old)==1;verify=verify.replace(old,new);assert verify.count("SCOPE/'SHARED_REQUEST.json'")==2;verify=verify.replace("SCOPE/'SHARED_REQUEST.json'","SCOPE/'REQUEST.json'")
 # Verification still reads original successful input prepare exit; this is provenance reuse, not a new prepare.
 for name,source in [('build_expected.py',build),('verify.py',verify)]:compile(source,str(bucket/name),'exec');(bucket/name).write_text(source)
 return dict(original_builder=pin(INDEPENDENT/'build_expected.py'),original_verifier=pin(INDEPENDENT/'verify.py'),adaptations=['Only HERE/SCOPE/MARKET ownership and request filename literals; original independent AST/state math and witness checks unchanged'])

def main():
 original_ref=pin(OLD/'REQUEST.json');r=json.loads(checked(original_ref).read_bytes());cpref=pin(OLD/'shared_market/INPUT_READY.json');cp=json.loads(checked(cpref).read_bytes());assert cp['request']==original_ref and r['endpoint_block']==8 and len(r['sources'])==26 and cp['model']==r['input']
 mask=npz(r['input']['output_mask'],['native','state','observations','date']);reference=npz(r['input']['reference_mask'],['native','state','dates']);axis=mask['native'];assert np.array_equal(axis,reference['native']) and len(axis)==21052
 assert set(np.unique(mask['state']))<={0,1,2} and set(np.unique(reference['state']))<={0,1,2}
 calendar=json.loads(checked(r['input']['calendar']).read_bytes())['calendar'];dates=[x['period_id'] for x in calendar];assert cp['shape']==[2757,len(dates),5] and len(dates)==503 and len(mask['observations'])==252
 assert reference['dates'].tolist()==dates[dates.index(str(mask['observations'][0]))-9:dates.index(str(mask['observations'][-1]))+1]
 assert all(str(d)==dates[dates.index(str(ob))+1] for ob,d in zip(mask['observations'],mask['date'],strict=True))
 carrier={int(axis[i]) for i in cp['native_columns']};all_outputs={int(n) for n in axis[(mask['state']==1).any(axis=0)]};reference_union={int(n) for n in axis[(reference['state']==1).any(axis=0)]}
 assert len(carrier)==2757 and len(all_outputs)==2743 and all_outputs-carrier=={188005} and reference_union<=carrier
 files={Path(x['path']).name:x for x in cp['files']};assert set(files)=={'values.npy','states.npy','source_ordinals.npy'}
 for ref in files.values():checked(ref)
 jobs=[];basepin=pin(SEED/'EXACT_SHARED_READSET.json')
 for bucket in range(64):
  if bucket in (37,44):continue
  selected={int(n) for n in axis[((mask['state']==1)&(axis%64==bucket)).any(axis=0)]};assert selected<=carrier
  own=HERE/f'bucket_{bucket:02d}';own.mkdir();shared=own/'shared_market';shared.mkdir()
  request=copy.deepcopy(r);request['scope']['bucket']=bucket;request['scope']['output_candidate_bucket_count']=int((axis%64==bucket).sum())
  projected=copy.deepcopy(request);projected['scope']['bucket']=44;projected['scope']['output_candidate_bucket_count']=r['scope']['output_candidate_bucket_count'];assert projected==r
  requestref=save(own/'REQUEST.json',request);links=[]
  for name,ref in files.items():
   src=Path(ref['path']);target=shared/name;os.link(src,target);assert target.stat().st_ino==src.stat().st_ino and target.stat().st_dev==src.stat().st_dev
   links.append(dict(original=ref,bound=dict(path=str(target),bytes=ref['bytes'],sha256=ref['sha256']),same_inode=True,device=target.stat().st_dev,inode=target.stat().st_ino))
  capsule=copy.deepcopy(cp);capsule['request']=requestref;capsule['files']=[x['bound'] for x in links];bound=save(shared/'INPUT_READY.json',capsule)
  samples=freeze_samples(request,mask);sampleref=save(own/'PRESPECIFIED_SAMPLES.json',samples);os.link(Path(basepin['path']),own/'EXACT_SHARED_READSET.json')
  adaptation=adapted_scripts(own)
  binding=save(own/'INPUT_REUSE.json',dict(status='CURRENT_GOAL_SCOPE_INPUT_REUSE_NOT_OLD_BUCKET44_ADOPTION',original_request=original_ref,request=requestref,original_capsule=cpref,bound_capsule=bound,npy_links=links,reference_and_calendar_and_input_model_unchanged=True,source26_specs_unchanged=True,endpoint_block=8,output_natives=len(selected),all_output_natives_in_carrier=True,new_prepare_executed=False,input_body_reused_without_materialization=True,independent_scripts=adaptation,authority_basis='Current user Goal full2010–2025 factor calculation/correctness; this subtask prepares only',efficacy_authorized=False,effects=False))
  jobs.append(dict(bucket=bucket,scope=request['scope'],request=requestref,capsule=bound,sample_plan=sampleref,scope_binding=binding,keys=samples['full_output_keys'],sample_count=samples['sample_count'],production_output=str(own/'production_output'),lane_suggestion=len(jobs)%8))
 evidence=dict(status='62_SCOPES_REFERENCE_AND_OUTPUT_COVERAGE_PREPARATION_ONLY',carrier_natives=len(carrier),all_year_output_natives=len(all_outputs),reference_union_natives=len(reference_union),missing_output_natives=[188005],missing_bucket=37,already_accepted_bucket=44,shared_shape=cp['shape'],npy_total_bytes=sum(x['bytes'] for x in cp['files']),original_npy_pins=cp['files'],output_mask=r['input']['output_mask'],reference_mask=r['input']['reference_mask'],calendar=r['input']['calendar'],nodes=r['input']['node_proofs'],output_native_axis_sha256=sha256(axis.tobytes()).hexdigest(),original_capsule_native_columns_sha256=sha256(json.dumps(cp['native_columns'],separators=(',',':')).encode()).hexdigest(),production_factor_results_opened=False,formula_execution=False,effects=False)
 save(HERE/'COVERAGE.json',evidence);save(HERE/'JOBS.json',dict(status='PREPARED_ONLY_NOT_REGISTERED_NOT_COMPUTED',jobs=jobs,proposed_lanes=8,lane_allocation_only=True,resource_parallelism_not_validated=True,excluded_scopes=[dict(bucket=44,reason='already accepted; no rerun'),dict(bucket=37,reason='missing188005 in reused carrier; not zero/known absence')],formal_increment=0,effects=False));assert len(jobs)==62
 print(json.dumps(dict(prepared_buckets=len(jobs),target_keys=sum(x['keys'] for x in jobs),sample_counts=sorted({x['sample_count'] for x in jobs}),missing_native=188005,npy_total_bytes=evidence['npy_total_bytes'],production_started=False)))
if __name__=='__main__':main()
