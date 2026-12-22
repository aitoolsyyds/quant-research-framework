"""Reuse adopted C136 decision masks; no qualification engine or quote payload."""
from pathlib import Path
from datetime import datetime
import json,hashlib,io,gzip,csv,copy,importlib.util
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03'
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(Path(p)),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):
 p=Path(ref['path']);assert pin(p)=={k:ref[k] for k in ['path','bytes','sha256']},'PIN_DRIFT';return p.read_bytes()
def save(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def module(path,name):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);return m

def annual_projection(year,full,calendar):
 payloads=[]
 for y in [str(int(year)-1),year]:
  row=next(x for x in full['years'] if x['year']==y);payload=json.loads(checked(row['scope']));idx=json.loads(checked(payload['qualification_index']))
  with np.load(io.BytesIO(checked(payload['qualification_array'])),allow_pickle=False) as z:axis=z['native'].copy();state=z['state'].copy();dates=z['date'].tolist()
  assert dates==[a['decision_session'] for a in idx['appointments']] and state.shape==(len(dates),21052) and set(np.unique(state))<={0,1,2};payloads.append((payload,idx,axis,state,dates))
 prior,now=payloads;assert np.array_equal(prior[2],now[2]);obs=[a['observation_session'] for a in now[1]['appointments']];all_dates=[x['period_id'] for x in calendar];start=all_dates.index(obs[0]);end=all_dates.index(obs[-1]);assert start>=250 and all_dates[end+1]==now[1]['appointments'][-1]['decision_session'];cal=calendar[start-250:end+2];needed=all_dates[start-9:end+1];lookup={}
 for payload,idx,axis,state,dates in payloads:
  for j,day in enumerate(dates):
   app=idx['appointments'][j];assert app['qualification_asof_at']==next(x['close_at'] for x in calendar if x['period_id']==day)
   lookup[day]=(state[j],dict(period=day,asof_at=app['qualification_asof_at'],known_at=app['qualification_asof_at'],complete=True,locator=f'C136_DECISION_ROW:{payload["qualification_array"]["sha256"]}:{j}',source_array=payload['qualification_array'],source_index=payload['qualification_index'],row=j))
 assert all(d in lookup for d in needed),'EXISTING_PREVIOUS_YEAR_DECISIONS_REQUIRED_NO_NEW_QUALIFICATION'
 ref=dict(native=now[2],dates=np.asarray(needed),state=np.stack([lookup[d][0] for d in needed]));out=dict(native=now[2],state=now[3],date=np.asarray(now[4]),observations=np.asarray(obs));proofs=[lookup[d][1] for d in needed];wanted=((ref['state']==1).any(axis=0)|(out['state']==1).any(axis=0));return cal,ref,out,proofs,np.flatnonzero(wanted),[dict(year=str(int(year)-1+i),qualification_array=x[0]['qualification_array'],qualification_index=x[0]['qualification_index']) for i,x in enumerate(payloads)]

def main():
 assert not (HERE/'RELEASE.json').exists(),'FROZEN_NO_REGENERATION';oldref=pin(GOAL/'cross26_first_production_v1/REQUEST.json');template=json.loads(checked(oldref));fullref=pin(GOAL/'technical_full_history_scope_v1/SCOPE_READY.json');full=json.loads(checked(fullref));auditref=pin(GOAL/'cross26_full_history_scope_audit_v1/SCOPE_AUDIT.json');audit=json.loads(checked(auditref));assert audit['future_year_scopes']==960 and audit['future_year_keys']==250139890
 sourceplan=json.loads((PIPE/'other39_cross26/FIRST_REFERENCE_AND_READSET.json').read_bytes());calref=sourceplan['bootstrap_reference_only']['physical_inputs']['calendar'];rows=list(csv.DictReader(io.StringIO(gzip.decompress(checked(calref)).decode('utf-8-sig'))));calendar=[dict(period_id=a['session_date'],close_at=datetime.fromisoformat(a['close'].replace('Z','+00:00')).isoformat(),input_ready_at=datetime.fromisoformat(b['close'].replace('Z','+00:00')).isoformat()) for a,b in zip(rows,rows[1:])]
 future=[];years=[]
 for year in map(str,range(2011,2026)):
  cal,ref,out,proofs,columns,inputs=annual_projection(year,full,calendar);wanted=set(map(int,ref['native'][columns]));ns2=sorted(wanted&{641563,641950});shape=[len(columns),len(cal),5];derived=len(columns)*len(cal)*53+2*21052*len(cal)+64*(1<<20);gaps=[]
  if ns2:gaps.append('NAMESPACE2_PREPARE_LEAF_GUARD_ADAPTATION_REQUIRED')
  if cal[-1]['period_id']>'2025-12-31':gaps.append('FULL_LAST_CALENDAR_QUOTE_SLOT_AFTER_D74_CACHE_END_REQUIRES_SOURCE_BINDING')
  if derived>template['caps']['derived_bytes']:gaps.append('ORIGINAL_DERIVED_CAP_EXCEEDED_DO_NOT_RAISE_AUTOMATICALLY')
  years.append(dict(year=year,output_first=str(out['observations'][0]),output_last=str(out['observations'][-1]),input_first=cal[0]['period_id'],input_last=cal[-1]['period_id'],last_input_ready_at=cal[-1]['input_ready_at'],calendar_sessions=len(cal),reference_nodes=len(ref['dates']),candidate_axis=21052,carrier_union_natives=len(columns),shape=shape,derived_budget_formula_bytes=derived,namespace2_natives=ns2,gaps=gaps,qualification_inputs=inputs,status='METADATA_YEAR_GEOMETRY_ONLY_NOT_PREPARED'))
  for row in audit['rows']:
   if row['year']==year:future.append(row|dict(new_owner=str(HERE/year/f'bucket_{row["bucket"]:02d}'),reference_input_binding_ready=False,independent_samples_ready=False,global_reference_namespace2_natives=ns2,global_input_gaps=gaps,output_scope_requires_namespace2=row['requires_namespace2_overlay']))
  if year!='2011':continue
  own=HERE/year/'bucket_00';own.mkdir(parents=True);seed=own/'reference';seed.mkdir();np.savez_compressed(seed/'reference.npz',**ref);np.savez_compressed(seed/'output.npz',**out);calendarpin=save(seed/'calendar.json',dict(calendar=cal));proofpin=save(seed/'proofs.json',dict(origin='REAL',nodes=proofs,actual_published_at=None,actual_available_at=None,reused_qualification_arrays_only=True));request=copy.deepcopy(template);request['scope']=dict(year=year,bucket=0,candidates=21052,first=str(out['observations'][0]),last=str(out['observations'][-1]),output_sessions=len(out['observations']),output_candidate_bucket_count=int((out['native']%64==0).sum()));request['input']=dict(calendar=calendarpin,reference_mask=pin(seed/'reference.npz'),output_mask=pin(seed/'output.npz'),node_proofs=proofpin,quote_buckets=[])
  # Bind one complete year carrier union, including every output bucket (avoids188005-style omission).
  catalog=json.loads((GOAL/'other6_bucket08_input_audit_v1/CACHE64_WITH_VERIFIED_BUCKET08.json').read_bytes());readset=[]
  for bucket in range(64):
   cache=next(x for x in catalog['records'] if x['bucket']==bucket);idxref=cache['native_index']
   if bucket==8:idxref=json.loads((GOAL/'technical_bucket08_clock_audit_v1/ROOT_ACCEPTANCE.json').read_bytes())['normalized_copy']
   idx=json.loads(checked(idxref));ids={n for n in wanted if n%64==bucket};assert not idx['blocking_input_issues'] and not idx['native_coverage_unresolved'] and not idx['duplicate_native_date_rows'];assert all((str(n) in idx['observations'])!=(n in idx['natives_without_observations']) for n in ids)
   windows=[w for n in ids for w in idx['observations'].get(str(n),{}).get('windows',[]) if w['day_end']>=cal[0]['period_id'] and w['day_start']<=cal[-1]['period_id']];names={w['path'] for w in windows};parts=[x for x in cache['parts'] if x['path'] in names];assert names=={x['path'] for x in parts} and sum(x['bytes'] for x in parts)<=request['caps']['bucket_buffer_bytes'];assert len({(w['path'],w['cache_row_group']) for w in windows})==len(windows)
   for p in parts:assert Path(p['path']).is_file() and Path(p['path']).stat().st_size==p['bytes']
   request['input']['quote_buckets'].append(dict(bucket=bucket,native_index=idxref,parts=parts));readset.append(dict(bucket=bucket,selected_natives=len(ids),frames=len(windows),parts=parts,encoded_bytes=sum(x['bytes'] for x in parts)))
  # Reuse the already bounded256MiB output policy used by2010 resume; never claim old128 passed.
  request['caps']['output_bytes']=256*(1<<20);request['status']='YEAR2011_METADATA_ONLY_BEFORE_QUOTE_PREPARE';req=save(own/'REQUEST.json',request);sampler=module(GOAL/'cross26_next_buckets_plan_v1/prepare_metadata.py','_original_cross26_metadata_samples');samples=sampler.freeze_samples(request,out);samplepin=save(own/'PRESPECIFIED_SAMPLES.json',samples)
  save(own/'INPUT_BINDING.json',dict(status='2011_FULL21052_REFERENCE_METADATA_BOUND_NOT_INPUT_QA',request=req,prespecified=samplepin,reference_candidate_axis=21052,reference_union_natives=int((ref['state']==1).any(axis=0).sum()),all_output_union_natives=int((out['state']==1).any(axis=0).sum()),carrier_union_natives=len(columns),native_columns=columns.tolist(),shape=shape,derived_budget_formula_bytes=derived,readset=readset,reference_qualification_inputs=inputs,all64_outputs_in_carrier=True,quote_read_last=cal[-1]['period_id'],original_formula_target_last=str(out['observations'][-1]),source_calendar_original=calref,all_unknown_states_preserved=True,namespace2_required=False,prepared=False,expected_ready=False,oracle_finite_requires_original_raw_value_QA=True,quote_payload_reads=0,factor_calls=0,effects=False))
 save(HERE/'YEAR_GEOMETRY.json',dict(years=years,original_calendar=calref,raw_source_cache_last='2025-12-31',complete_calendar_includes_next_year_session=True,reused_existing_qualification=True,quote_payload_reads=0,effects=False));assert len(future)==960 and sum(x['keys'] for x in future)==250139890
 save(HERE/'FUTURE_PLAN.json',dict(status='960_EXACT_FUTURE_TARGETS_ONLY_NOT_PREPARED',scope_audit=auditref,scopes=future,scope_count=960,keys=250139890,representative=dict(year='2011',bucket=0,path=str(HERE/'2011/bucket_00')),old2010_and37_outputs_untouched=True,quote_payload_reads=0,oracle_calls=0,production_calls=0,formal_increment=0,effects=False));print(json.dumps(dict(future_scopes=960,future_keys=250139890,representative_samples=samples['sample_count'],representative_keys=samples['full_output_keys'],calendar2011=[calendarpin['path'],json.loads((HERE/'2011/bucket_00/INPUT_BINDING.json').read_bytes())['shape'][1]],representative_shape=json.loads((HERE/'2011/bucket_00/INPUT_BINDING.json').read_bytes())['shape'],quote_payload_reads=0)))
if __name__=='__main__':main()
