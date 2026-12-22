"""Prepare one already-frozen ordinary bucket-year using existing cache and qualification."""
from pathlib import Path
import json,hashlib,sys,io
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03';ORACLE=GOAL/'other6_preparation'
sys.path.insert(0,str(ORACLE));from oracle_adapter import frozen_module

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def doc(ref):
 p=Path(ref['path']);assert pin(p)==ref;return json.loads(p.read_bytes())
def save(p,d):
 with p.open('x') as f:json.dump(d,f,ensure_ascii=False,separators=(',',':'));f.write('\n')
 return pin(p)
def main(task):
 all_scope=json.loads((HERE/'ALL_SCOPE_READY.json').read_bytes());job,=(r for r in all_scope['records'] if r['task']==task);frozen=doc(job['scope']);bucket,year=job['bucket'],job['year']
 assert bucket in {27,30} and job['status']!='ALREADY_FORMALLY_ACCEPTED_DO_NOT_RECOMPUTE','SPECIAL_CACHE_CONTRACT_REMAINS_SEPARATE'
 catalog=json.loads((GOAL/'other6_special_overlay_input_v1/CACHE64_SPECIAL_MERGED.json').read_bytes());cache,=(r for r in catalog['records'] if r['bucket']==bucket);index=doc(cache['native_index']);census=doc(cache['census']);commit=doc(frozen['qualification_commit']);qindex=doc(commit['index'])
 raw=Path(commit['array']['path']).read_bytes();assert pin(Path(commit['array']['path']))==commit['array']
 with np.load(io.BytesIO(raw),allow_pickle=False) as z:native,date,state=(z[k] for k in ['native','date','state'])
 apps=qindex['appointments'];days=[a['observation_session'] for a in apps];assert date.tolist()==[a['decision_session'] for a in apps] and state.shape==(len(days),len(native)) and {int(n) for n in native if n%64==bucket}=={r['native'] for r in census['rows']}
 targets={str(int(n)):[day for day,flag in zip(days,state[:,j],strict=True) if flag==1] for j,n in enumerate(native) if n%64==bucket and (state[:,j]==1).any()};coordinates=sorted((d,int(n)) for n,ds in targets.items() for d in ds)
 assert len(coordinates)*6==frozen['keys'] and hashlib.sha256(b''.join((json.dumps(c,separators=(',',':'))+'\n').encode() for c in coordinates)).hexdigest()==frozen['target_coordinate_sha256']
 own=HERE/task/'execution_v1';own.mkdir();template=json.loads((PIPE/'other39_production/FIRST_BUCKET_PLAN.json').read_bytes());old_ready=json.loads((ORACLE/'READY.json').read_bytes())
 calendar=frozen_module(template['code']['calendar'],'_full6_calendar').as_sessions(Path(cache['calendar']['path']).read_bytes());dates=[r['date'] for r in calendar];first,last=days[0],days[-1];start=dates[dates.index(first)-32]
 frames=[w for info in index['observations'].values() for w in info['windows'] if w['day_end']>=start and w['day_start']<=last];wanted={w['path'] for w in frames};parts=[r for r in cache['parts'] if r['path'] in wanted];assert {r['path'] for r in parts}==wanted
 plan=template|dict(status='EXACT_FROZEN_COMPOSITE_BUCKET_YEAR_READSET_NOT_EXECUTED',scope=template['scope']|dict(bucket=bucket,year=year,observations=len(days),candidates=len(census['rows']),calendar_start=start,first_session=first,last_session=last),controls=[pin(GOAL/'other6_special_overlay_input_v1/INPUT_READY.json'),pin(GOAL/'other6_special_overlay_input_v1/MERGE_READBACK.json'),cache['input_complete'],cache['native_index'],cache['census'],commit['index'],frozen['qualification_commit']],qual_index=commit['index'],qual_npz=commit['array'],qual_commit=frozen['qualification_commit'],calendar=cache['calendar'],native_index=cache['native_index'],census=cache['census'],parts=parts,exact_candidate_frame_count=len(frames),prepared_encoded_cap=sum(r['bytes'] for r in parts),mask_encoded_cap=commit['array']['bytes'],logical_encoded_bytes=commit['array']['bytes']+cache['calendar']['bytes']+sum(r['bytes'] for r in parts),output_keys=frozen['keys'])
 assert plan['logical_encoded_bytes']<=plan['caps']['logical_input_bytes']
 plan_ref=save(own/'PLAN.json',plan);target_ref=save(own/'TARGETS.json',dict(targets=targets,keys=frozen['keys'],qualification_array=commit['array']));sample_ref=save(own/'SAMPLES.json',dict(sample_count=frozen['sample_count'],samples=frozen['samples'],source_scope=job['scope'],tolerance=frozen['tolerance']))
 ready=dict(status='EXACT_DAILY6_JOB_SCOPE_NOT_NUMERICAL_ACCEPTANCE',scope=plan['scope'],full_keys=frozen['keys'],eligible_security_days=len(coordinates),eligible_natives=len(targets),targets=target_ref,first_bucket_plan=plan_ref,sample_plan=sample_ref,controls=plan['controls']+[plan_ref,target_ref,sample_ref],code=old_ready['code'],sources=old_ready['sources'],source_specs=old_ready['source_specs'])
 save(own/'READY.json',ready)
 projection=dict(status='RELEASED_OTHER6_72_SAMPLE_PROJECTION',stage='calculation_correctness_only',efficacy_authorized=False,plan=plan_ref,samples=sample_ref,code={name:pin(ORACLE/name) for name in ['materialize_samples.py','oracle_adapter.py']},scope=job['scope'],effects=False);save(own/'PROJECTION_SCOPE.json',projection)
 print(json.dumps(dict(task=task,keys=frozen['keys'],samples=frozen['sample_count'],logical_input_bytes=plan['logical_encoded_bytes'],frames=len(frames),quote_payload_opens=0),ensure_ascii=False))
if __name__=='__main__':main(sys.argv[1])
