"""Only64-bucket qualification/namespace-origin metadata; no factor inputs executed."""
from pathlib import Path
import json,csv,io,hashlib
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent

def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):
 p=Path(ref['path']);b=p.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'];return b
def save(name,x):
 p=HERE/name
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def main():
 assert not (HERE/'RELEASE.json').exists(),'FROZEN_NO_REGENERATION'
 oldcontract=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_完整总体与市场余项_v9/MomVol_full_decision_population_v1/contract.json';contract=json.loads(oldcontract.read_bytes());idxref=contract['source_index'];baseidx={int(r['permaticker']):r for r in csv.DictReader(io.StringIO(checked(idxref).decode()))};assert contract['version']=='PROJECT_JAN4_DECISION_NASDAQ_MOMVOL_FIXED_INDEX_SPLIT_VOLUME_QCUT_v1' and contract['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5'
 scoperef=pin(GOAL/'other4_monthly_preparation_v1/SCOPE_READY.json');scope=json.loads(checked(scoperef));qref=pin(GOAL/'other4_monthly_preparation_v1/MONTHLY_QUALIFICATION.npz');fullinputref=pin(GOAL/'other4_monthly_full_input_collection_v1/FINAL_INPUT_ACCEPTANCE.json');fullinput=json.loads(checked(fullinputref));factrootref=pin(GOAL/'firmage_real_context_v2/ROOT_ACCEPTANCE.json');factroot=json.loads(checked(factrootref));inputplanref=pin(GOAL/'fam_pre_rank_state_v2/INPUT_ADAPTATION_PLAN.json');inputplan=json.loads(checked(inputplanref));records={x['bucket']:x for x in inputplan['records']};assert set(records)==set(range(64)) and factroot['keys']==489677
 commonref=pin(GOAL/'other4_monthly_special2_input_v1/ENDPOINT_NAMESPACE_CONTRACT.json');common_evidence=pin(BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_C125六日资格与覆盖层独立审查_v113/coverage_evidence.json');checked(commonref);checked(common_evidence)
 specialref=pin(GOAL/'other6_special_overlay_input_v1/CACHE64_SPECIAL_MERGED.json');special=json.loads(checked(specialref));overlay={};overlay_controls=[]
 for native,bucket in [(641563,27),(641950,30)]:
  record=next(x for x in special['records'] if x['bucket']==bucket);ref=record['native_index'];ix=json.loads(checked(ref));assert ix['accepted_range']==['1997-12-31','2025-12-31'] and not ix['blocking_input_issues'] and not ix['native_coverage_unresolved']
  windows=ix['observations'][str(native)]['windows'];first=min(x['day_start'] for x in windows);assert first==('2024-05-13' if native==641563 else '2024-07-17') and baseidx[native]['source_rows']=='0' and not baseidx[native]['source_min_date'];overlay[native]=(first,ref);overlay_controls.append(ref)
 with np.load(io.BytesIO(checked(qref)),allow_pickle=False) as q:native=q['native'].copy();months=q['months'].tolist();states=q['state'].copy()
 assert states.shape==(192,21052) and int((states==1).sum())==489677
 nodes={x['month'][:4]+'-'+x['month'][4:]:x['qualification_node']['asof_at'] for x in scope['monthly']};natives=set(map(int,native[(states==1).any(axis=0)]));assert len(natives)==6075
 origins={}
 for n in sorted(natives):
  row=baseidx[n];first=row['source_min_date'] or None;ns=[1];pins=[idxref]
  if n in overlay:
   extra,ref=overlay[n];first=min(x for x in [first,extra] if x is not None);ns=[1,2];pins.extend([ref,commonref,common_evidence])
  origins[str(n)]=dict(native=n,first_project_source_date=first,namespaces=ns,source_pins=pins,base_source_rows=int(row['source_rows']),empty_base_min_is_unknown_not_zero=row['source_min_date']=='',coverage_start='1997-12-31',coverage_end='2025-12-31',project_provider_panel_not_issuer_age=True)
 originref=save('UPPER_ORIGINS.json',dict(status='PINNED_NAMESPACE_UNION_ORIGIN_METADATA_NOT_REAL_GATE_PASS',origins=origins,source_index=idxref,special_merged_index=specialref,overlay_index_refs=overlay_controls,namespace2_common_class_role_contract=commonref,namespace2_closed_common_catalog_evidence=common_evidence,full_monthly_input_acceptance=fullinputref,project_version=contract['version'],source_version=contract['source_version'],source_index_aliases_not_ticker_join=True,native_rows=len(origins),namespace2_natives=sorted(overlay),proof_clock_policy='Use same admitted monthly coverage model clock;never filesystem mtime or actual publication claim',actual_available_at=None,quote_payload_reads=0,factor_calls=0,effects=False))
 dispatch=[];allfactpins={r['path']:r for r in factroot['partitions']}
 for bucket in range(64):
  record=records[bucket];assert record['firmage_fact_partition']['path'] in allfactpins and allfactpins[record['firmage_fact_partition']['path']]==record['firmage_fact_partition'];accepted=next(x for x in fullinput['records'] if x['bucket']==bucket);assert record['monthly_input_ready']==accepted['ready'];checked(record['monthly_input_ready'])
  cols=np.flatnonzero(native%64==bucket);targets={str(int(native[j])):[str(months[i])[:4]+'-'+str(months[i])[4:] for i in np.flatnonzero(states[:,j]==1)] for j in cols if (states[:,j]==1).any()};coordinates=sorted((m,int(n)) for n,ds in targets.items() for m in ds);assert len(coordinates)==record['target_keys'];pool_nodes=[dict(month=x['month'],unknown_reference_candidates=x['unknown_reference_candidates']) for x in scope['monthly']]
  # Freeze first/last plus metadata-only upper23/24 boundaries, then deterministic SHA fill.
  chosen=set(coordinates[:1]+coordinates[-1:])
  for c in coordinates:
   first=origins[str(c[1])]['first_project_source_date']
   if first:
    y,m=map(int,c[0].split('-'));a,b=map(int,first[:7].split('-'));upper=(y-a)*12+m-b+1
    if upper in [23,24] and len(chosen)<8:chosen.add(c)
  for c in sorted(coordinates,key=lambda c:hashlib.sha256(json.dumps(c,separators=(',',':')).encode()).hexdigest()):
   if len(chosen)>=12:break
   chosen.add(c)
  payload=dict(status='MOMVOL_OWN_BOUND_SCOPE_METADATA_BEFORE_REAL_GATE',bucket=bucket,target_keys=len(coordinates),targets=targets,clocks=nodes,target_sha256=hashlib.sha256(json.dumps(targets,sort_keys=True,separators=(',',':')).encode()).hexdigest(),qualification=qref,source_inputs=dict(firmage_fact_partition=record['firmage_fact_partition'],monthly_input_ready=record['monthly_input_ready'],monthly_inputs=record['monthly_inputs'],input_plan=inputplanref,fact_root_acceptance=factrootref),upper_origins=originref,reference_membership_unchanged=True,reference_unknowns_preserved=pool_nodes,obs24_after_qcut_source_order=True,age_not_reference_membership_filter=True,actual_gate_cases_evaluated=0,formal_credit=0,effects=False)
  ref=save(f'SCOPE_{bucket:02d}.json',payload);samples=save(f'PRESPECIFIED_{bucket:02d}.json',dict(status='COORDINATES_BEFORE_REAL_BOUND_ORACLE_OR_GATE_NOT_EXPECTED_VALUES',bucket=bucket,coordinates=[dict(month=m,native=n) for m,n in sorted(chosen)],selection='First/last;source-min calendar23/24 boundaries;SHA fill to12;no quote values or factor outputs opened',expected_values_ready=False,reference_membership_unchanged=True,real_gate_evaluations=0,effects=False));dispatch.append(dict(bucket=bucket,scope=ref,prespecified=samples,targets=len(coordinates),sample_cases=len(chosen),future_output=str(HERE/'runs'/f'bucket_{bucket:02d}'),registered=False))
 assert sum(x['targets'] for x in dispatch)==489677
 save('INPUT_PLAN.json',dict(status='64_BUCKETS_BOUND_INTERFACE_ONLY_NOT_REAL_FACTOR_RUN',records=dispatch,buckets=64,keys=489677,natives=6075,source_contract=pin(oldcontract),source_index=idxref,source_project_version=contract['version'],source_version=contract['source_version'],old_202012_adoption_not_fullhistory_numeric_pass=True,old_candidate_unchanged=True,old_issue_retained=True,source_obs24_after_qcut_output_only=True,reference_members_never_filtered_by_age=True,real_targets_evaluated=0,quote_payload_reads=0,factor_calls=0,qcut_calls=0,formal_credit=0,effects=False));print(json.dumps(dict(buckets=64,keys=489677,natives=6075,namespace2=sorted(overlay),prespecified_cases=sum(x['sample_cases'] for x in dispatch),quote_payload_reads=0,gate_calls=0)))
if __name__=='__main__':main()
